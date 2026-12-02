"""r202 optact (Dec 1 2026): REALTIME_V3_P8_STATE_AT_ACTIVATION (OFF | ON) on the Options market-state and flow roles.

OFF (unset): nothing differs - MARKET_STATE / FLOW wait in `_wait_v3_binding` for the first released window and every
consumer without a checkpoint late-starts two minutes back. ON: they bind at the session's first attached downstream
binding, as INGRESS does (a window already released is used exactly as before), and the flow consumer with no checkpoint
starts at the journal's first frame when the journal is at most ten minutes old. Market-state keeps the late start.
The real `_v3_role_binding`, `run_p8_role` gate, `_snapshot_v3_resident_windows`, `options_journal_start_point`,
flow stage `_start_session` and V3 market-state loop run on fakes (and a real SQLite journal where the journal's start
is the subject)."""

import logging
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_production as production
import realtime.advanced_options_p8_roles as roles_module
import realtime.advanced_options_p8_runtime as runtime_module
import realtime.options_late_start as late_start_module
import realtime.stage_runners_options as runners
import test_consumer_start_first_frame_r67b as r67b
from realtime.advanced_options_resident_barrier import ResidentCompletionMember
from realtime.advanced_options_service import AdvancedOptionsProcessKind
from realtime.options_late_start import (
    JOURNAL_START,
    OPTIONS_JOURNAL_START_MAX_AGE,
    P8_STATE_AT_ACTIVATION_ENVIRONMENT,
    WARMING_LATE_START,
    options_journal_start_point,
    p8_state_at_activation_mode,
)
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5

UTC = timezone.utc
KNOB = P8_STATE_AT_ACTIVATION_ENVIRONMENT
INGRESS = AdvancedOptionsProcessKind.INGRESS
MARKET_STATE = AdvancedOptionsProcessKind.MARKET_STATE
FLOW = AdvancedOptionsProcessKind.FLOW
WINDOW = AdvancedOptionsProcessKind.WINDOW
FIRST_WINDOW = UUID("11111111-0000-0000-0000-000000000001")
RELEASED_WINDOW = UUID("11111111-0000-0000-0000-000000000002")
SESSION_AUTHORIZATION = UUID("22222222-0000-0000-0000-000000000001")
COHORT = UUID("33333333-0000-0000-0000-000000000001")
GENERATION = UUID("44444444-0000-0000-0000-000000000001")


def _set(monkeypatch, name, value):
    if value is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, value)


def _binding(window_id):
    return SimpleNamespace(
        window_id=window_id,
        enrollment=SimpleNamespace(
            enrollment_sha256="e" * 64,
            control_plane=SimpleNamespace(cohort_id=COHORT),
        ),
    )


# --- the knob ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", (None, "", "OFF", "off", " Off "))
def test_unset_or_off_is_off(value):
    environment = {} if value is None else {KNOB: value}
    assert p8_state_at_activation_mode(environment) == "OFF"


@pytest.mark.parametrize(("value", "mode"), (("ON", "ON"), ("on", "ON"), (" On ", "ON"), ("BIND", "BIND"),
                                             (" bind ", "BIND")))
def test_bind_and_on(value, mode):
    assert p8_state_at_activation_mode({KNOB: value}) == mode


@pytest.mark.parametrize("value", ("RECORD", "YES", "1", "true"))
def test_any_other_value_raises(value):
    with pytest.raises(ValueError, match=KNOB):
        p8_state_at_activation_mode({KNOB: value})


def test_the_process_environment_is_the_default(monkeypatch):
    _set(monkeypatch, KNOB, "ON")
    assert p8_state_at_activation_mode() == "ON"
    _set(monkeypatch, KNOB, None)
    assert p8_state_at_activation_mode() == "OFF"


# --- _v3_role_binding ------------------------------------------------------------------------------------------------

def _binding_fakes(monkeypatch, *, released):
    waits, looks = [], []

    def wait(provider, binding, bundle, stop_event):
        waits.append(binding.window_id)
        return _binding(RELEASED_WINDOW)

    def pending(**kwargs):
        looks.append(kwargs)
        return released

    monkeypatch.setattr(roles_module, "_wait_v3_binding", wait)
    monkeypatch.setattr(production, "load_v3_pending_window_bindings", pending)
    return waits, looks


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_off_market_state_and_flow_wait_for_a_released_window(monkeypatch, kind):
    waits, looks = _binding_fakes(monkeypatch, released=())
    template = _binding(FIRST_WINDOW)
    for arguments in ({}, {"state_at_activation": "OFF"}):
        chosen = roles_module._v3_role_binding(object(), template, {}, threading.Event(), kind, **arguments)
        assert chosen.window_id == RELEASED_WINDOW
    assert waits == [FIRST_WINDOW, FIRST_WINDOW] and looks == []


@pytest.mark.parametrize("state", ("BIND", "ON"))
@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_on_binds_the_attached_template_when_nothing_is_released(monkeypatch, caplog, kind, state):
    waits, looks = _binding_fakes(monkeypatch, released=())
    template = _binding(FIRST_WINDOW)
    bundle = {"v3_authorities": {}}
    provider = object()
    before = datetime.now(UTC)
    with caplog.at_level(logging.WARNING):
        chosen = roles_module._v3_role_binding(
            provider, template, bundle, threading.Event(), kind, state_at_activation=state)
    assert chosen is template and waits == []
    assert len(looks) == 1 and looks[0]["binding"] is template and looks[0]["bundle"] is bundle
    assert looks[0]["provider"] is provider and before <= looks[0]["available_at"] <= datetime.now(UTC)
    assert (f"P8_STATE_AT_ACTIVATION mode={state} kind={kind.value} bound=ATTACHED_TEMPLATE "
            f"window_id={FIRST_WINDOW}") in caplog.text


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_on_uses_a_released_window_exactly_as_before(monkeypatch, caplog, kind):
    released = _binding(RELEASED_WINDOW)
    waits, looks = _binding_fakes(monkeypatch, released=(released, _binding(FIRST_WINDOW)))
    with caplog.at_level(logging.WARNING):
        chosen = roles_module._v3_role_binding(
            object(), _binding(FIRST_WINDOW), {}, threading.Event(), kind, state_at_activation="ON")
    assert chosen is released and waits == [] and len(looks) == 1
    assert "bound=RELEASED_WINDOW" in caplog.text


@pytest.mark.parametrize("state", ("OFF", "ON"))
def test_ingress_takes_the_template_either_way(monkeypatch, state):
    waits, looks = _binding_fakes(monkeypatch, released=())
    template = _binding(FIRST_WINDOW)
    assert roles_module._v3_role_binding(
        object(), template, {}, threading.Event(), INGRESS, state_at_activation=state) is template
    assert waits == [] and looks == []


def test_on_never_changes_another_kind(monkeypatch):
    waits, looks = _binding_fakes(monkeypatch, released=())
    roles_module._v3_role_binding(object(), _binding(FIRST_WINDOW), {}, threading.Event(), WINDOW,
                                  state_at_activation="ON")
    assert waits == [FIRST_WINDOW] and looks == []


# --- run_p8_role: the continuous gate, the bind, the observer and the failure row --------------------------------------

class _State:
    """The PostgreSQL session state as run_p8_role uses it: the session's first downstream binding is attached."""

    def __init__(self, attached):
        self.calls = []
        self._attached = attached

    def load_preopen_session_binding(self, bundle):
        self.calls.append("load_preopen_session_binding")
        return "session-binding"

    def load_latest_downstream_binding(self, session_binding):
        assert session_binding == "session-binding"
        self.calls.append("load_latest_downstream_binding")
        return self._attached


def _run_role(monkeypatch, kind, environment, *, released=(), role_error=None):
    template = _binding(FIRST_WINDOW)
    attached = SimpleNamespace(production_binding={"window_id": str(FIRST_WINDOW)})
    state = _State(attached)
    bundle = {
        "orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5},
        "production_binding": None,
        "window_id": None,
        "enrollment": None,
    }
    observed, ran, failures, waits, looks, closed = [], [], [], [], [], []

    class Pool:
        def closeall(self):
            closed.append(True)

    def wait(provider, binding, bundle, stop_event):
        waits.append(binding.window_id)
        return _binding(RELEASED_WINDOW)

    def pending(**kwargs):
        looks.append(kwargs["available_at"])
        return released

    def role(**kwargs):
        ran.append((kwargs["binding"], kwargs["session_state"]))
        if role_error is not None:
            raise role_error
        return {"status": "COMPLETE", "kind": kind.value}

    monkeypatch.setattr(runtime_module, "p8_downstream_binding_payload", lambda value: {"attached": True})
    monkeypatch.setattr(roles_module, "p8_production_binding_from_payload", lambda payload: template)
    monkeypatch.setattr(roles_module, "_provider", lambda _environment: ("provider", Pool()))
    monkeypatch.setattr(roles_module, "validate_advanced_options_v3_runtime_identity", lambda *_a: None)
    monkeypatch.setattr(roles_module, "_downstream_binding_evidence",
                        lambda _provider, binding, _bundle: {"target_window_id": str(binding.window_id)})
    monkeypatch.setattr(roles_module, "_wait_v3_binding", wait)
    monkeypatch.setattr(production, "load_v3_pending_window_bindings", pending)
    monkeypatch.setattr(roles_module, "_record_v3_resident_failure",
                        lambda _provider, binding, **kwargs: failures.append((binding.window_id, kwargs["kind"])))
    for name in ("_run_ingress", "_run_market_state", "_run_flow"):
        monkeypatch.setattr(roles_module, name, role)
    result = None
    error = None
    try:
        result = roles_module.run_p8_role(
            kind=kind, package={}, bundle=bundle, environment=environment, stop_event=threading.Event(),
            state_observer=lambda name, evidence: observed.append((name, evidence)), session_state=state)
    except BaseException as caught:  # noqa: BLE001 - the test reads it
        error = caught
    return SimpleNamespace(result=result, error=error, observed=observed, ran=ran, failures=failures, waits=waits,
                           looks=looks, state=state, closed=closed, template=template)


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
@pytest.mark.parametrize("environment", ({}, {KNOB: "OFF"}))
def test_role_off_runs_at_the_released_window_as_before(monkeypatch, kind, environment):
    run = _run_role(monkeypatch, kind, environment)
    assert run.error is None and run.result["status"] == "COMPLETE"
    assert run.waits == [FIRST_WINDOW] and run.looks == []
    assert [binding.window_id for binding, _state in run.ran] == [RELEASED_WINDOW]
    assert [name for name, _evidence in run.observed] == ["BOUND_TO_E", "BOUND_TO_E"]
    assert run.observed[1][1] == {"target_window_id": str(RELEASED_WINDOW)}


@pytest.mark.parametrize("state", ("BIND", "ON"))
@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_role_on_runs_at_the_first_attach_with_the_attached_template(monkeypatch, kind, state):
    run = _run_role(monkeypatch, kind, {KNOB: state})
    assert run.error is None and run.result["status"] == "COMPLETE"
    assert run.waits == [] and len(run.looks) == 1
    (binding, session_state), = run.ran
    assert binding is run.template and binding.window_id == FIRST_WINDOW and session_state is run.state
    # observed twice: at the attach (gate) and bound (the evidence names the attached window, not a released one)
    assert [name for name, _evidence in run.observed] == ["BOUND_TO_E", "BOUND_TO_E"]
    assert run.observed[1][1] == {"target_window_id": str(FIRST_WINDOW)}
    assert run.closed == [True]


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_role_on_restart_with_a_released_window_binds_it_as_before(monkeypatch, kind):
    run = _run_role(monkeypatch, kind, {KNOB: "ON"}, released=(_binding(RELEASED_WINDOW),))
    assert run.error is None and run.waits == []
    assert [binding.window_id for binding, _state in run.ran] == [RELEASED_WINDOW]


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_role_on_failure_row_names_the_bound_window(monkeypatch, kind):
    # Running, bound to the attached window before its release: a role error writes (or skips, per
    # REALTIME_V3_RESIDENT_FAILURE_ROW) the FAILED member row of that window, as a crash just after the release does
    # today for the same first window.
    run = _run_role(monkeypatch, kind, {KNOB: "ON"}, role_error=RuntimeError("boom"))
    assert isinstance(run.error, RuntimeError) and str(run.error) == "boom"
    assert run.failures == [(FIRST_WINDOW, kind)] and run.closed == [True]


@pytest.mark.parametrize("state", ("OFF", "ON"))
def test_ingress_role_is_unchanged(monkeypatch, state):
    run = _run_role(monkeypatch, INGRESS, {KNOB: state})
    assert run.error is None and run.waits == [] and run.looks == []
    assert [binding.window_id for binding, _state in run.ran] == [FIRST_WINDOW]


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_role_refuses_an_invalid_value_before_any_wait(monkeypatch, kind):
    run = _run_role(monkeypatch, kind, {KNOB: "MAYBE"})
    assert isinstance(run.error, ValueError) and KNOB in str(run.error)
    assert run.state.calls == [] and run.ran == [] and run.failures == [] and run.observed == []


@pytest.mark.parametrize("kind", (INGRESS, WINDOW))
def test_other_roles_never_read_the_knob(monkeypatch, kind):
    if kind is WINDOW:
        monkeypatch.setattr(roles_module, "_run_window", lambda **kwargs: {"status": "COMPLETE", "kind": "WINDOW"})
    run = _run_role(monkeypatch, kind, {KNOB: "MAYBE"})
    assert run.error is None


# --- the loop is session-scoped: an early bind cannot complete another window or session -------------------------------

def test_resident_snapshot_targets_come_from_the_session_not_the_bound_window(monkeypatch):
    targets = (
        SimpleNamespace(target_window_id=RELEASED_WINDOW, journal_generation=GENERATION,
                        options_cutoff=datetime(2026, 12, 1, 14, 40, tzinfo=UTC)),
        SimpleNamespace(target_window_id=UUID("11111111-0000-0000-0000-000000000003"), journal_generation=GENERATION,
                        options_cutoff=datetime(2026, 12, 1, 14, 45, tzinfo=UTC)),
    )
    lookups, recorded = [], []

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Reader:
        def offsets_at(self, cutoff):
            return (10, 20) if cutoff.minute == 40 else (30, 60)

    monkeypatch.setattr(roles_module, "session_acquisition_authorization_from_payload",
                        lambda _payload: SimpleNamespace(authorization_id=SESSION_AUTHORIZATION))
    monkeypatch.setattr(roles_module, "load_ready_resident_window_targets_cursor",
                        lambda _cursor, **kwargs: lookups.append(kwargs) or targets)
    monkeypatch.setattr(roles_module, "record_resident_completion_cursor",
                        lambda _cursor, completion: recorded.append(completion))
    count = roles_module._snapshot_v3_resident_windows(
        Provider(), _binding(FIRST_WINDOW),
        bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}, "v3_authorities": {}},
        member=ResidentCompletionMember.MARKET_STATE, owner_epoch=1, reader=Reader(), raw_offset=0,
        normalized_offset=40, shard_map_sha256_value="a" * 64, shard_ids_value=(0, 1, 2))
    assert [lookup["session_authorization_id"] for lookup in lookups] == [SESSION_AUTHORIZATION]
    # only the window the state has reached (cutoff 14:40 -> event 20 <= 40; 14:45 -> 60 > 40), never the bound one
    assert count == 1 and [row.target_window_id for row in recorded] == [RELEASED_WINDOW]
    assert recorded[0].target_cohort_id == COHORT and recorded[0].journal_generation == GENERATION


# --- options_journal_start_point (a real SQLite journal) ------------------------------------------------------------

def test_off_and_bind_never_read_the_journal(monkeypatch):
    _set(monkeypatch, KNOB, None)
    assert options_journal_start_point(object()) is None
    for state in ("OFF", "BIND"):
        assert options_journal_start_point(object(), environment={KNOB: state}) is None


def test_on_a_young_journal_starts_at_its_first_frame(monkeypatch, tmp_path, caplog):
    _set(monkeypatch, KNOB, "ON")
    path = r67b._journal(tmp_path / "young.sqlite", timedelta(minutes=6), frame_age=timedelta(minutes=6))
    with caplog.at_level(logging.WARNING):
        point = options_journal_start_point(path)
    started, raw, event = point
    assert (raw, event) == (0, 0)
    assert timedelta(minutes=6) <= datetime.now(UTC) - started < timedelta(minutes=7)
    assert f"P8_STATE_AT_ACTIVATION start={JOURNAL_START}" in caplog.text


def test_on_the_age_bound_is_inclusive_and_an_older_journal_late_starts(tmp_path, caplog):
    path = r67b._journal(tmp_path / "bound.sqlite", timedelta(minutes=3), frame_age=timedelta(minutes=3))
    from realtime.journal import RawJournalReader

    started = RawJournalReader(path).started_at()
    on = {KNOB: "ON"}
    assert options_journal_start_point(path, environment=on, now=started + OPTIONS_JOURNAL_START_MAX_AGE)[1:] == (0, 0)
    with caplog.at_level(logging.WARNING):
        assert options_journal_start_point(
            path, environment=on, now=started + OPTIONS_JOURNAL_START_MAX_AGE + timedelta(seconds=1)) is None
    assert "start=LATE_POINT reason=JOURNAL_OLDER_THAN_MAX" in caplog.text


def test_on_an_unreadable_journal_falls_back_to_the_late_start(tmp_path, caplog):
    bad = tmp_path / "not-a-journal.sqlite"
    bad.write_bytes(b"not sqlite at all" * 64)
    with caplog.at_level(logging.WARNING):
        assert options_journal_start_point(bad, environment={KNOB: "ON"}) is None
    assert "reason=JOURNAL_START_UNREADABLE" in caplog.text


def test_journal_start_refuses_an_invalid_value(tmp_path):
    with pytest.raises(ValueError, match=KNOB):
        options_journal_start_point(tmp_path / "any.sqlite", environment={KNOB: "LATER"})


# --- flow: the real stage start ---------------------------------------------------------------------------------------

def _flow(monkeypatch, tmp_path, knob, journal_age, **kwargs):
    _set(monkeypatch, KNOB, knob)
    return r67b._flow(monkeypatch, tmp_path, first_frame=None, late_start=True, journal_age=journal_age, **kwargs)


def test_flow_off_and_bind_late_start_as_before(monkeypatch, tmp_path):
    for knob in (None, "OFF", "BIND"):
        _world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, knob, r67b.YOUNG)
        assert session.start.offset == 5 and session.start.reason == WARMING_LATE_START
        assert session.late_cutoff == r67b.LATE_CUTOFF and len(late_reads) == 1


def test_flow_on_starts_a_young_journal_at_its_first_frame(monkeypatch, tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        _world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, "ON", r67b.YOUNG)
    assert session.start.offset == 0 and session.start.reason == runners.WARMING_NO_CHECKPOINT
    assert session.late_cutoff is None and late_reads == []  # the late point is never read
    assert outcome.state == "COMPLETE" and f"OPTIONS_FLOW_WARMING:{runners.WARMING_NO_CHECKPOINT}" in (
        outcome.reason_codes)
    assert "P8_STATE_AT_ACTIVATION start=JOURNAL_START" in caplog.text
    assert "options flow late start" not in caplog.text


def test_flow_on_an_old_journal_late_starts(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(late_start_module, "OPTIONS_JOURNAL_START_MAX_AGE", timedelta(minutes=5))
    with caplog.at_level(logging.WARNING):
        _world, _outcome, session, late_reads = _flow(monkeypatch, tmp_path, "ON", r67b.OLD)
    assert session.start.offset == 5 and session.start.reason == WARMING_LATE_START
    assert session.late_cutoff == r67b.LATE_CUTOFF and len(late_reads) == 1
    assert "reason=JOURNAL_OLDER_THAN_MAX" in caplog.text


def test_flow_on_a_stored_checkpoint_resumes_without_the_journal_start(monkeypatch, tmp_path):
    from option_flow_runner_support import FakeOptionsDatabase

    database = FakeOptionsDatabase()
    first, _outcome, first_session, _reads = _flow(monkeypatch, tmp_path, None, r67b.YOUNG, database=database)
    covered = first_session.consumer.checkpointed_offset
    assert covered > 0
    starts = []
    monkeypatch.setattr(runners, "options_journal_start_point", lambda path: starts.append(path))
    _world, outcome, session, late_reads = _flow(monkeypatch, tmp_path, "ON", r67b.YOUNG, database=database,
                                                 cohort_id=first.plan.cohort_id)
    assert "start=RESTORED" in outcome.evidence_ref and session.start.offset == covered
    assert session.late_cutoff is None and late_reads == [] and starts == []


# --- market-state keeps the R67 late start under ON ---------------------------------------------------------------------

@pytest.mark.parametrize("router", (False, True))
def test_market_state_late_starts_with_the_knob_on(monkeypatch, tmp_path, router):
    off = r67b._run_market_state(monkeypatch, tmp_path, first_frame=None, late_start="ON", journal_age=r67b.YOUNG,
                                 router=router)
    _set(monkeypatch, KNOB, "ON")
    on = r67b._run_market_state(monkeypatch, tmp_path, first_frame=None, late_start="ON", journal_age=r67b.YOUNG,
                                router=router)
    assert on == off
    _report, _effects, starts, router_start, late_reads = on
    assert starts == {0: (r67b.LATE_EVENT,), 1: (r67b.LATE_EVENT,)} and len(late_reads) == 1
    assert router_start == ([r67b.LATE_EVENT] if router else [])


# --- source guards ---------------------------------------------------------------------------------------------------

def test_the_knob_is_defined_once_and_read_by_the_role_gate():
    import inspect

    for module in (roles_module, runners):  # the key is read through options_late_start only (no literal elsewhere)
        assert f'"{KNOB}"' not in inspect.getsource(module) and f"'{KNOB}'" not in inspect.getsource(module)
    assert f'"{KNOB}"' in inspect.getsource(late_start_module)
    assert "p8_state_at_activation_mode(environment)" in inspect.getsource(roles_module.run_p8_role)
    assert "state_at_activation=state_at_activation" in inspect.getsource(roles_module.run_p8_role)


def test_r201_session_end_drain_and_seal_are_kept():
    import inspect

    assert runtime_module.P8_ROLE_DRAIN_STOP_SECONDS == 600
    for kind in (INGRESS, MARKET_STATE, FLOW):
        assert runtime_module._role_stop_seconds(kind, {}, window_ended=True) == 600
        assert runtime_module._role_stop_seconds(kind, {}) == runtime_module.P8_ROLE_STOP_SECONDS
    source = inspect.getsource(roles_module._run_v3_acquisition_observer)
    assert source.index("sealed_files_sha256 = _journal_file_sha256(path)") < source.index(
        "seal_advanced_journal_cursor(")
