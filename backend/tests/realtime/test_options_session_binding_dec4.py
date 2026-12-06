"""r207 bind (Dec 4 2026), accepted for ON by r209 item 7: the Options session-level binding at activation, phase A
of rollout/r206/SESSION_BINDING_DESIGN.md. REALTIME_V3_OPTIONS_SESSION_BINDING = OFF (unset) / RECORD / ON on
p8-ingress, p8-market-state, p8-flow and the Options scheduler.

Covers: the switch (and the refusal at start), the template builder on fakes (and every refusal), the parts / compare,
the RECORD hooks of `run_p8_role` (no behaviour change; OFF runs nothing new), the ON drills (R4: refused -> today's
path, already attached -> today's path, failure limit -> today's path, mismatch -> FAULT + restart of market-state /
flow, ingress keeps running, a template-bound failure -> ledger + FAULT + the earliest open window's row), the flow
journal start, the flow context cutoff, the BOUND_TO_SESSION status / health, and the design's Risk 1: a grep (AST)
test that every `binding.` attribute read on the role paths exists on the template type."""

import ast
import inspect
import json
import logging
import threading
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

import realtime.advanced_options_p8_production as production
import realtime.advanced_options_p8_roles as roles_module
import realtime.advanced_options_p8_runtime as runtime_module
import realtime.options_session_binding as binding_module
import realtime.stage_runners_options as runners
import test_consumer_start_first_frame_r67b as r67b
from realtime.advanced_options_service import AdvancedOptionsProcessKind
from realtime.contracts import MarketChannel, UniverseManifest, canonical_sha256
from realtime.option_slot_set import SlotSetKind, SlotSetMember, SlotSetPurpose, SlotSetVersion
from realtime.options_session_binding import (
    OPTIONS_SESSION_BINDING_ENVIRONMENT as KEY,
    P8SessionTemplate,
    SessionActivitySelection,
    SessionContract,
    SessionControlPlane,
    SessionEnrollment,
    SessionTemplateRefused,
    TEMPLATE_SCHEMA,
    announce_options_session_binding,
    build_p8_session_template,
    compare_session_template,
    load_session_binding_ledger,
    options_session_binding_mode,
    options_session_journal_start_point,
    session_binding_ledger_path,
    session_template_evidence,
    session_template_fallback_reason,
    session_template_parts,
    session_template_window_id,
    validate_session_template_evidence,
    write_session_binding_ledger,
)
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5

UTC = timezone.utc
INGRESS = AdvancedOptionsProcessKind.INGRESS
MARKET_STATE = AdvancedOptionsProcessKind.MARKET_STATE
FLOW = AdvancedOptionsProcessKind.FLOW
WINDOW = AdvancedOptionsProcessKind.WINDOW
SESSION_DATE = date(2026, 12, 4)
SESSION_ID = UUID("10000000-0000-0000-0000-000000000001")
COHORT = UUID("20000000-0000-0000-0000-000000000001")
PLAN = UUID("30000000-0000-0000-0000-000000000001")
MANIFEST = UUID("40000000-0000-0000-0000-000000000001")
GENERATION = UUID("50000000-0000-0000-0000-000000000001")
STREAM = UUID("60000000-0000-0000-0000-000000000001")
FIRST_WINDOW = UUID("70000000-0000-0000-0000-000000000001")
START = datetime(2026, 12, 4, 14, 30, tzinfo=UTC)
TICKERS = ("O:QQQ261204C00600000", "O:SPY261204C00690000", "O:SPY261204P00680000")
UNDERLYING = {TICKERS[0]: "QQQ", TICKERS[1]: "SPY", TICKERS[2]: "SPY"}


def _set(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(KEY, raising=False)
    else:
        monkeypatch.setenv(KEY, value)


# --- the switch --------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", (None, "", "  ", "OFF", "off", " Off "))
def test_unset_blank_or_off_is_off(value):
    assert options_session_binding_mode({} if value is None else {KEY: value}) == "OFF"


@pytest.mark.parametrize("value", ("RECORD", " record "))
def test_record(value):
    assert options_session_binding_mode({KEY: value}, service="SCHEDULER") == "RECORD"


@pytest.mark.parametrize("service", ("INGRESS", "MARKET_STATE", "FLOW", "SCHEDULER", None))
def test_on_is_accepted_on_the_built_services(service):
    assert options_session_binding_mode({KEY: "on"}, service=service) == "ON"


def test_on_has_no_phase_a_service_allowlist_refusal(monkeypatch):
    monkeypatch.setattr(binding_module, "SESSION_BINDING_ON_SERVICES", frozenset({"INGRESS"}))
    assert options_session_binding_mode({KEY: "ON"}, service="FLOW") == "ON"
    assert options_session_binding_mode({KEY: "RECORD"}, service="FLOW") == "RECORD"


@pytest.mark.parametrize("value", ("BIND", "YES", "1", "true", "RECORDING"))
def test_any_other_value_raises(value):
    with pytest.raises(ValueError, match=KEY):
        options_session_binding_mode({KEY: value})


def test_the_process_environment_is_the_default(monkeypatch):
    _set(monkeypatch, "RECORD")
    assert options_session_binding_mode() == "RECORD"
    _set(monkeypatch, None)
    assert options_session_binding_mode() == "OFF"


def test_announce_prints_one_line_only_when_set(capsys):
    assert announce_options_session_binding("FLOW", {}) == "OFF"
    assert capsys.readouterr().out == ""
    assert announce_options_session_binding("FLOW", {KEY: "RECORD"}) == "RECORD"
    line = json.loads(capsys.readouterr().out)
    assert line["event"] == "OPTIONS_SESSION_BINDING_SETTING" and line["mode"] == "RECORD" and line["service"] == "FLOW"
    with pytest.raises(ValueError):
        announce_options_session_binding("FLOW", {KEY: "MAYBE"})


def test_the_key_is_defined_once():
    for module in (roles_module, runners, runtime_module):
        assert f'"{KEY}"' not in inspect.getsource(module)
    assert f'"{KEY}"' in inspect.getsource(binding_module)


# --- the template builder (fakes) ---------------------------------------------------------------------------------------

def _members():
    return tuple(
        SimpleNamespace(
            contract_ticker=ticker, contract_id=1000 + index, underlying=UNDERLYING[ticker],
            expiration=SESSION_DATE, catalog_version_id=2000 + index,
        )
        for index, ticker in enumerate(TICKERS)
    )


def _instrument(contract_id):
    return 5000 + contract_id


class _BuildCursor:
    def __init__(self, *, identity=True, instruments=None, slots=None):
        self.statements = []
        self._identity = identity
        self._instruments = instruments
        self._slots = slots
        self._last = None

    def execute(self, sql, params=()):
        self.statements.append((sql, params))
        self._last = sql

    def fetchone(self):
        if "FROM rt.cohorts" in self._last:
            if not self._identity:
                return None
            return (
                str(uuid4()), "a" * 64, str(MANIFEST), "b" * 64, str(COHORT), "c" * 64, "d" * 64, "e" * 64, "LIVE",
                "f" * 64, "1" * 64, START + timedelta(minutes=2), "2" * 64, "3" * 64, "4" * 64,
            )
        raise AssertionError(self._last)

    def fetchall(self):
        if "FROM rt.slot_set_members" in self._last:
            if self._slots is not None:
                return self._slots
            return [
                (_instrument(member.contract_id), channel, "PRIMARY", 100, member.catalog_version_id)
                for member in _members() for channel in ("T", "Q")
            ]
        if "FROM rt.instruments" in self._last:
            if self._instruments is not None:
                return self._instruments
            return [(member.contract_id, _instrument(member.contract_id)) for member in _members()]
        raise AssertionError(self._last)


class _BuildProvider:
    def __init__(self, cursor):
        self.cursor = cursor
        self.read_only = []

    @contextmanager
    def transaction(self, _role, *, read_only=False, **_kwargs):
        self.read_only.append(read_only)
        yield SimpleNamespace(cursor=self.cursor)


def _state(*, members=None, tickers=None, selection=True):
    members = _members() if members is None else members
    acquisition = SimpleNamespace(
        authority=SimpleNamespace(
            cohort_id=COHORT, journal_generation=GENERATION, session_date=SESSION_DATE,
            acquisition_start=START, authorization_id=uuid4(),
        ),
        stream_session_id=STREAM,
        contract_tickers=tuple(sorted(TICKERS)) if tickers is None else tickers,
    )
    return SimpleNamespace(
        load_package=lambda: {"orchestration": {"plan_id": str(PLAN)}, "cohort": {"underlyings": ["SPY", "QQQ"]}},
        load_acquisition_binding=lambda: acquisition,
        load_preopen_session_binding=lambda bundle: SimpleNamespace(binding_id=SESSION_ID),
        load_c6_selection_plan=lambda: (SimpleNamespace(members=members) if selection else None),
    )


def _build(**kwargs):
    cursor_kwargs = {key: kwargs.pop(key) for key in ("identity", "instruments", "slots") if key in kwargs}
    provider = _BuildProvider(_BuildCursor(**cursor_kwargs))
    template = build_p8_session_template(provider=provider, session_state=_state(**kwargs), bundle={})
    return template, provider


def test_the_template_is_the_activation_identity_read_only():
    from realtime.advanced_options_control_plane import _NIL_UUID, _slot_set_identity
    from realtime.option_source_flow import OptionSourceFlowIdentity

    template, provider = _build()
    assert set(provider.read_only) == {True}
    control = template.enrollment.control_plane
    assert (control.session_date, control.cohort_id, control.plan_id, control.manifest_id) == (
        SESSION_DATE, COHORT, PLAN, MANIFEST)
    assert (control.manifest_sha256, control.profile_sha256, control.universe_sha256) == ("b" * 64, "a" * 64, "d" * 64)
    assert control.option_underlyings == ("QQQ", "SPY")
    assert isinstance(control.source_flow, OptionSourceFlowIdentity)
    assert control.source_flow.journal_generation == GENERATION and control.source_flow.stream_session_ids == (STREAM,)
    slots = tuple(
        SlotSetMember(_instrument(member.contract_id), MarketChannel(channel), SlotSetPurpose.PRIMARY, 100,
                      member.catalog_version_id)
        for member in _members() for channel in ("T", "Q")
    )
    expected_slot_sha = canonical_sha256(_slot_set_identity(SlotSetVersion(
        cohort_id=_NIL_UUID, version=1, kind=SlotSetKind.PRE_SESSION, effective_at=START + timedelta(minutes=2),
        policy_sha256="2" * 64, members=slots)))
    assert control.slot_set_sha256 == expected_slot_sha
    contracts = template.enrollment.activity_selection.contracts
    # the per-E OptionActivitySelectionRecord order: (underlyer, ticker)
    assert [row.contract_ticker for row in contracts] == [TICKERS[0], TICKERS[1], TICKERS[2]]
    assert [row.instrument_id for row in contracts] == [_instrument(1000), _instrument(1001), _instrument(1002)]
    assert template.window_id == session_template_window_id(SESSION_ID) and template.sequence == 0
    assert template.flow_context_cutoff == START and template.session_binding_id == SESSION_ID
    assert len(template.template_sha256) == 64 and template.template_sha256 == _build()[0].template_sha256


@pytest.mark.parametrize(("kwargs", "reason"), (
    ({"selection": False}, "C6_SELECTION_UNAVAILABLE"),
    ({"tickers": tuple(sorted(TICKERS))[:2]}, "CONTRACTS_NOT_ACQUISITION"),
    ({"identity": False}, "CONTROL_IDENTITY_UNAVAILABLE"),
    ({"instruments": [(1000, 6000), (1001, 6001)]}, "INSTRUMENT_ID_MISSING"),
    ({"slots": [(1, "T", "PRIMARY", 100, 2000)]}, "SLOT_SET_NOT_CONTRACTS"),
))
def test_the_template_is_refused_on_any_odd_input(kwargs, reason):
    with pytest.raises(SessionTemplateRefused) as caught:
        _build(**kwargs)
    assert caught.value.reason == reason


def test_the_builder_bounds_its_statements_and_honours_a_stop():
    _template, provider = _build()
    statements = [sql for sql, _params in provider.cursor.statements]
    assert statements[:2] == ["SET LOCAL statement_timeout = '5s'", "SET LOCAL lock_timeout = '2s'"]
    stop = threading.Event()
    stop.set()
    with pytest.raises(SessionTemplateRefused, match="STOPPED"):
        build_p8_session_template(provider=_BuildProvider(_BuildCursor()), session_state=_state(), bundle={},
                                  stop_event=stop)


def test_a_slow_template_is_refused():
    ticks = iter((0.0, 31.0))
    with pytest.raises(SessionTemplateRefused, match="TEMPLATE_TOO_SLOW"):
        build_p8_session_template(
            provider=_BuildProvider(_BuildCursor()), session_state=_state(), bundle={},
            monotonic=lambda: next(ticks),
        )


def test_an_unreadable_session_state_is_a_refusal():
    state = _state()
    state.load_package = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
    with pytest.raises(SessionTemplateRefused, match="SESSION_STATE_UNAVAILABLE"):
        build_p8_session_template(provider=_BuildProvider(_BuildCursor()), session_state=state, bundle={})


# --- parts and compare ----------------------------------------------------------------------------------------------

def _per_e_like(template, **changes):
    """A per-E binding as the roles see it: the production control plane type's attribute names (universe as a
    UniverseManifest, receipts), the activity contracts with their extra attributes."""
    control = template.enrollment.control_plane
    universe = UniverseManifest(
        version="market-options-2-2-v1", equity_tickers=control.option_underlyings,
        option_underlyings=control.option_underlyings,
    )
    per_e_control = SimpleNamespace(
        session_date=control.session_date, cohort_id=control.cohort_id, plan_id=control.plan_id,
        manifest_id=control.manifest_id, manifest_sha256=control.manifest_sha256,
        profile_sha256=control.profile_sha256, slot_set_sha256=control.slot_set_sha256, universe=universe,
        source_flow=control.source_flow,
        receipts=SimpleNamespace(options_input_ready=SimpleNamespace(spec=SimpleNamespace(cutoff=START))),
    )
    contracts = tuple(
        SimpleNamespace(**{name: getattr(row, name) for name in SessionContract.__slots__}, strike=1, call_put="C")
        for row in template.enrollment.activity_selection.contracts
    )
    for name, value in changes.items():
        if name == "contracts":
            contracts = value
        else:
            setattr(per_e_control, name, value)
    return SimpleNamespace(
        window_id=FIRST_WINDOW,
        enrollment=SimpleNamespace(control_plane=per_e_control,
                                   activity_selection=SimpleNamespace(contracts=contracts)),
    ), universe


def test_parts_of_a_template_and_an_equal_per_e_binding_are_equal():
    template, _provider = _build()
    per_e, universe = _per_e_like(template)
    template = replace(template, enrollment=replace(
        template.enrollment, control_plane=replace(template.enrollment.control_plane,
                                                   universe_sha256=universe.sha256)))
    assert compare_session_template(session_template_parts(template), session_template_parts(per_e)) == []


def test_compare_names_each_difference():
    template, _provider = _build()
    per_e, universe = _per_e_like(template, plan_id=uuid4())
    contracts = list(per_e.enrollment.activity_selection.contracts)
    contracts[1] = SimpleNamespace(**{**vars(contracts[1]), "instrument_id": 1})
    per_e.enrollment.activity_selection.contracts = tuple(contracts)
    diffs = compare_session_template(session_template_parts(template), session_template_parts(per_e))
    assert any(line.startswith("control.plan_id:") for line in diffs)
    assert any(line.startswith("control.universe_sha256:") for line in diffs)
    assert any(line.startswith("contracts[1]:") for line in diffs)
    per_e.enrollment.activity_selection.contracts = tuple(contracts[:2])
    assert "contracts: count 3 != 2" in compare_session_template(
        session_template_parts(template), session_template_parts(per_e))
    assert compare_session_template({"a": 1}, {"b": 1}) == ["a: present != absent", "b: absent != present"]


def test_the_derived_parts_are_the_same_for_a_template_and_its_per_e_twin():
    template, _provider = _build()
    per_e, _universe = _per_e_like(template)
    acquisition = _state().load_acquisition_binding()
    assert roles_module._session_template_derived_parts(template, None, acquisition) == (
        roles_module._session_template_derived_parts(per_e, None, acquisition))
    derived = roles_module._session_template_derived_parts(template, None, acquisition)
    assert derived["acquisition_identity"] == {"cohort": True, "journal_generation": True, "contract_tickers": True}
    assert derived["registration"]["stream_session_id"] == str(STREAM)


# --- the ledger ----------------------------------------------------------------------------------------------------

def test_the_ledger_is_per_session(tmp_path):
    path = session_binding_ledger_path({"REALTIME_V2_P8_STATUS_DIR": str(tmp_path)}, "MARKET_STATE")
    assert path == tmp_path / "session-binding-market-state.json"
    fresh = load_session_binding_ledger(path, SESSION_ID)
    assert fresh == {"session_binding_id": str(SESSION_ID), "template_failures": 0, "diverged": False}
    write_session_binding_ledger(path, {**fresh, "template_failures": 2})
    assert load_session_binding_ledger(path, SESSION_ID)["template_failures"] == 2
    assert load_session_binding_ledger(path, uuid4())["template_failures"] == 0  # another session: fresh
    assert session_template_fallback_reason({"template_failures": 1}) is None
    assert session_template_fallback_reason({"template_failures": 2}) == "TEMPLATE_FAILURE_LIMIT"
    assert session_template_fallback_reason({"diverged": True}) == "DIVERGED_EARLIER_IN_SESSION"
    path.write_text("{not json", encoding="utf-8")
    assert load_session_binding_ledger(path, SESSION_ID)["template_failures"] == 0


# --- run_p8_role: OFF / RECORD / ON on fakes --------------------------------------------------------------------------

class _State:
    def __init__(self, attached, *, attached_at_start=False):
        self.calls = []
        self._attached = attached
        self._attached_at_start = attached_at_start
        self._looks = 0

    def load_preopen_session_binding(self, bundle):
        self.calls.append("load_preopen_session_binding")
        return SimpleNamespace(binding_id=SESSION_ID)

    def load_latest_downstream_binding(self, session_binding):
        self.calls.append("load_latest_downstream_binding")
        self._looks += 1
        if self._looks == 1 and not self._attached_at_start:
            return None
        return self._attached

    def load_acquisition_binding(self):
        return _state().load_acquisition_binding()


def _run_role(monkeypatch, tmp_path, kind, environment, *, attached_at_start=False, build=None, role_error=None,
              diffs=(), build_blocks=None):
    template = SimpleNamespace(window_id=FIRST_WINDOW, enrollment=SimpleNamespace(
        enrollment_sha256="e" * 64, control_plane=SimpleNamespace(cohort_id=COHORT)))
    session_template, _provider = _build()
    attached = SimpleNamespace(production_binding={"window_id": str(FIRST_WINDOW)}, sequence=1)
    state = _State(attached, attached_at_start=attached_at_start)
    bundle = {"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}, "production_binding": None,
              "window_id": None, "enrollment": None}
    seen = SimpleNamespace(observed=[], ran=[], failures=[], providers=0, builds=0, compares=[], watchers=[],
                           template_failures=[], faults=[], first_frame_waits=[])

    class Pool:
        def closeall(self):
            pass

    def provider(_environment):
        seen.providers += 1
        return "provider", Pool()

    def build_template(**_kwargs):
        seen.builds += 1
        if build_blocks is not None:
            build_blocks.wait(10)
        if build is not None:
            raise build
        return session_template

    def role(**kwargs):
        seen.ran.append((kwargs["binding"], kwargs["session_state"]))
        if role_error is not None:
            raise role_error
        return {"status": "COMPLETE", "kind": kind.value}

    class Watcher:
        def __init__(self, *, check, environment, stop_event):
            self.restart_requested = False
            seen.watchers.append(check)

        def start(self):
            pass

        def close(self):
            pass

    original_compare = roles_module._SessionTemplateCheck.compare

    def compare(self, binding, *, sequence):
        seen.compares.append((binding, sequence))
        return original_compare(self, binding, sequence=sequence)

    monkeypatch.setattr(runtime_module, "p8_downstream_binding_payload", lambda value: {"attached": True})
    monkeypatch.setattr(roles_module, "p8_production_binding_from_payload", lambda payload: template)
    monkeypatch.setattr(roles_module, "_provider", provider)
    monkeypatch.setattr(roles_module, "build_p8_session_template", build_template)
    monkeypatch.setattr(roles_module, "_session_row_age_seconds", lambda *_a: 2.5)
    monkeypatch.setattr(roles_module, "session_template_parts",
                        lambda binding: {"which": "same" if not diffs or binding is session_template else "other"})
    monkeypatch.setattr(roles_module, "_session_template_derived_parts",
                        lambda *_a: {"shard_map_sha256": "s" * 64, "flow_contract_scope_sha256": "f" * 64})
    monkeypatch.setattr(roles_module._SessionTemplateCheck, "compare", compare)
    monkeypatch.setattr(roles_module, "_SessionTemplateAttachWatcher", Watcher)
    monkeypatch.setattr(roles_module, "validate_advanced_options_v3_runtime_identity", lambda *_a: None)
    monkeypatch.setattr(roles_module, "_wait_first_acquisition_frame",
                        lambda _environment, template, _stop: seen.first_frame_waits.append(template))
    monkeypatch.setattr(roles_module, "_downstream_binding_evidence",
                        lambda _provider, binding, _bundle: {"target_window_id": str(binding.window_id)})
    monkeypatch.setattr(production, "load_v3_pending_window_bindings", lambda **_k: ())
    monkeypatch.setattr(roles_module, "_record_v3_resident_failure",
                        lambda _provider, binding, **kwargs: seen.failures.append((binding.window_id, kwargs["kind"])))
    monkeypatch.setattr(roles_module, "_record_session_template_failure",
                        lambda _provider, binding, **kwargs: seen.template_failures.append(kwargs["kind"]))
    monkeypatch.setattr(roles_module, "emit_fault", lambda **kwargs: seen.faults.append(kwargs))
    for name in ("_run_ingress", "_run_market_state", "_run_flow"):
        monkeypatch.setattr(roles_module, name, role)
    environment = {"REALTIME_V2_P8_STATUS_DIR": str(tmp_path), **environment}
    seen.result = seen.error = None
    try:
        seen.result = roles_module.run_p8_role(
            kind=kind, package={}, bundle=bundle, environment=environment, stop_event=threading.Event(),
            state_observer=lambda name, evidence: seen.observed.append((name, evidence)), session_state=state)
    except BaseException as caught:  # noqa: BLE001 - the test reads it
        seen.error = caught
    seen.state = state
    seen.template = template
    seen.session_template = session_template
    return seen


@pytest.mark.parametrize("kind", (INGRESS, MARKET_STATE, FLOW))
def test_off_runs_nothing_new(monkeypatch, tmp_path, caplog, kind):
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, kind, {})
    assert run.error is None and run.builds == 0 and run.providers == 1 and run.compares == []
    assert [binding for binding, _state in run.ran] == [run.template]
    assert [name for name, _evidence in run.observed] == ["BOUND_TO_E", "BOUND_TO_E"]
    assert "P8_SESSION_TEMPLATE" not in caplog.text and run.faults == []


@pytest.mark.parametrize("kind", (INGRESS, MARKET_STATE, FLOW))
def test_record_derives_at_the_session_row_and_compares_at_the_attach_without_any_other_change(
        monkeypatch, tmp_path, caplog, kind):
    off = _run_role(monkeypatch, tmp_path, kind, {})
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, kind, {KEY: "RECORD"})
    assert run.error is None and run.builds == 1 and run.providers == 2  # the derive's own short-lived pool
    assert [binding for binding, _state in run.ran] == [run.template]  # the role runs on the per-E binding, as OFF
    assert [name for name, _e in run.observed] == [name for name, _e in off.observed]
    assert run.compares == [(run.template, 1)]
    assert f"P8_SESSION_TEMPLATE event=DERIVED mode=RECORD kind={kind.value}" in caplog.text
    assert "session_row_age_seconds=2.5" in caplog.text and "contracts=3" in caplog.text
    assert f"P8_SESSION_TEMPLATE event=COMPARED mode=RECORD kind={kind.value} match=true diff_count=0" in caplog.text
    assert run.faults == [] and run.watchers == []
    # the derive happened before the attach wait ended
    assert run.state.calls[:2] == ["load_preopen_session_binding", "load_latest_downstream_binding"]


def test_record_logs_a_mismatch_and_changes_nothing(monkeypatch, tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "RECORD"}, diffs=("x",))
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert "match=false diff_count=1" in caplog.text and run.faults == []


@pytest.mark.parametrize("error", (SessionTemplateRefused("INSTRUMENT_ID_MISSING", "O:X"), RuntimeError("db")))
def test_record_refusal_is_a_line_and_the_role_runs_as_off(monkeypatch, tmp_path, caplog, error):
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: "RECORD"}, build=error)
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert "P8_SESSION_TEMPLATE event=REFUSED mode=RECORD kind=MARKET_STATE" in caplog.text
    assert "match=NA reason=NO_TEMPLATE" in caplog.text and run.faults == []  # RECORD: no FAULT


@pytest.mark.parametrize("kind", (INGRESS, MARKET_STATE, FLOW))
def test_on_binds_the_template_at_the_session_row(monkeypatch, tmp_path, caplog, kind):
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, kind, {KEY: "ON"})
    assert run.error is None and run.result["status"] == "COMPLETE"
    (binding, _state), = run.ran
    assert binding is run.session_template
    # one look for an attach (none yet): no wait for the first attach
    assert run.state.calls == ["load_preopen_session_binding", "load_latest_downstream_binding"]
    (name, evidence), = run.observed
    assert name == "BOUND_TO_SESSION"
    validate_session_template_evidence(evidence)
    assert evidence["template_sha256"] == run.session_template.template_sha256
    assert len(run.watchers) == 1 and run.compares == []
    assert f"P8_SESSION_TEMPLATE event=BOUND mode=ON kind={kind.value}" in caplog.text
    # ingress waits for the acquisition journal's first frame (the stream session row starts at it, as today)
    assert run.first_frame_waits == ([run.session_template] if kind is INGRESS else [])


def test_the_ingress_first_frame_wait(tmp_path, caplog):
    template, _provider = _build()
    environment = {"REALTIME_V2_ADVANCED_JOURNAL_DIR": str(tmp_path)}
    stop = threading.Event()
    with caplog.at_level(logging.WARNING):
        assert roles_module._wait_first_acquisition_frame(environment, template, stop, timeout=0.3) is False
    assert "event=FIRST_FRAME_NOT_SEEN" in caplog.text
    directory = tmp_path / "options-acquisition" / str(GENERATION)
    directory.mkdir(parents=True)
    r67b._journal(directory / "options.sqlite", timedelta(seconds=5), frame_age=timedelta(seconds=5))
    assert roles_module._wait_first_acquisition_frame(environment, template, stop, timeout=5) is True
    stop.set()
    assert roles_module._wait_first_acquisition_frame(environment, template, stop, timeout=5) is False


def test_on_refused_template_takes_todays_path_with_a_fault(monkeypatch, tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "ON"},
                        build=SessionTemplateRefused("SLOT_SET_NOT_CONTRACTS"))
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert [name for name, _e in run.observed] == ["BOUND_TO_E", "BOUND_TO_E"]
    (fault,) = run.faults
    assert fault["kind"] == "P8_SESSION_TEMPLATE_REFUSED" and fault["severity"] == "DEGRADED"
    assert fault["action"] == "TODAYS_PATH"


@pytest.mark.parametrize("mode", ("RECORD", "ON"))
def test_a_restart_after_the_first_attach_skips_the_derive_and_the_compare(monkeypatch, tmp_path, caplog, mode):
    """v2 (review Dec 3): a mid-session restart rebinds at once - no derive (no new pool, no reads), no compare."""
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: mode}, attached_at_start=True)
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert f"P8_SESSION_TEMPLATE event=SKIPPED mode={mode} kind=MARKET_STATE reason=ALREADY_ATTACHED" in caplog.text
    assert run.builds == 0 and run.compares == [] and run.watchers == [] and run.providers == 1
    assert "event=DERIVED" not in caplog.text and "event=COMPARED" not in caplog.text


def test_on_fallback_skips_the_derive(monkeypatch, tmp_path):
    path = session_binding_ledger_path({"REALTIME_V2_P8_STATUS_DIR": str(tmp_path)}, "FLOW")
    write_session_binding_ledger(path, {"session_binding_id": str(SESSION_ID), "template_failures": 0,
                                        "diverged": True})
    run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "ON"})
    assert run.error is None and run.builds == 0 and run.compares == []
    assert [binding for binding, _s in run.ran] == [run.template]


def test_a_slow_derive_is_refused_within_its_budget_and_the_role_runs_as_off(monkeypatch, tmp_path, caplog):
    import time as time_module

    release = threading.Event()
    monkeypatch.setattr(binding_module, "TEMPLATE_DERIVE_BUDGET_SECONDS", 0.3)
    started = time_module.monotonic()
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "RECORD"}, build_blocks=release)
    elapsed = time_module.monotonic() - started
    release.set()
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert "P8_SESSION_TEMPLATE event=REFUSED mode=RECORD kind=FLOW reason=TEMPLATE_DERIVE_TIMEOUT" in caplog.text
    assert "match=NA reason=NO_TEMPLATE" in caplog.text and elapsed < 3.0 and run.faults == []


def test_on_a_slow_derive_is_a_refusal_with_a_fault_and_todays_path(monkeypatch, tmp_path):
    release = threading.Event()
    monkeypatch.setattr(binding_module, "TEMPLATE_DERIVE_BUDGET_SECONDS", 0.3)
    run = _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: "ON"}, build_blocks=release)
    release.set()
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert [fault["kind"] for fault in run.faults] == ["P8_SESSION_TEMPLATE_REFUSED"]
    assert run.faults[0]["context"]["reason"] == "TEMPLATE_DERIVE_TIMEOUT"


def test_the_derive_wait_ends_at_once_on_a_stop(monkeypatch, caplog):
    import time as time_module

    release = threading.Event()
    stop = threading.Event()

    class Pool:
        def closeall(self):
            pass

    monkeypatch.setattr(roles_module, "_provider", lambda _environment: ("provider", Pool()))
    monkeypatch.setattr(roles_module, "build_p8_session_template", lambda **_k: release.wait(5) or None)
    check = roles_module._SessionTemplateCheck(
        kind=FLOW, mode="RECORD", state=SimpleNamespace(), bundle={}, environment={},
        session_binding=SimpleNamespace(binding_id=SESSION_ID), stop_event=stop)
    threading.Timer(0.1, stop.set).start()
    started = time_module.monotonic()
    with caplog.at_level(logging.WARNING):
        assert check.derive() is None
    release.set()
    assert time_module.monotonic() - started < 1.5
    assert "reason=STOPPED" in caplog.text and check.refused == "STOPPED"


def test_on_after_the_failure_limit_takes_todays_path(monkeypatch, tmp_path, caplog):
    path = session_binding_ledger_path({"REALTIME_V2_P8_STATUS_DIR": str(tmp_path)}, "FLOW")
    write_session_binding_ledger(path, {"session_binding_id": str(SESSION_ID), "template_failures": 2,
                                        "diverged": False})
    with caplog.at_level(logging.WARNING):
        run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "ON"})
    assert run.error is None and [binding for binding, _s in run.ran] == [run.template]
    assert "event=FALLBACK mode=ON kind=FLOW reason=TEMPLATE_FAILURE_LIMIT" in caplog.text


def test_on_a_template_bound_failure_counts_writes_the_window_row_and_raises(monkeypatch, tmp_path):
    run = _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: "ON"}, role_error=RuntimeError("boom"))
    assert isinstance(run.error, RuntimeError) and str(run.error) == "boom"
    assert run.template_failures == [MARKET_STATE] and run.failures == []
    path = session_binding_ledger_path({"REALTIME_V2_P8_STATUS_DIR": str(tmp_path)}, "MARKET_STATE")
    assert load_session_binding_ledger(path, SESSION_ID)["template_failures"] == 1
    assert [fault["kind"] for fault in run.faults] == ["P8_SESSION_TEMPLATE_ROLE_FAILED"]
    # a second failure, then the limit: the next start takes today's path
    _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: "ON"}, role_error=RuntimeError("boom"))
    assert load_session_binding_ledger(path, SESSION_ID)["template_failures"] == 2
    third = _run_role(monkeypatch, tmp_path, MARKET_STATE, {KEY: "ON"})
    assert [binding for binding, _s in third.ran] == [third.template]


@pytest.mark.parametrize("kind", (INGRESS, MARKET_STATE, FLOW))
def test_an_invalid_value_refuses_the_role_before_any_wait(monkeypatch, tmp_path, kind):
    run = _run_role(monkeypatch, tmp_path, kind, {KEY: "MAYBE"})
    assert isinstance(run.error, ValueError) and KEY in str(run.error)
    assert run.state.calls == [] and run.ran == [] and run.builds == 0


def test_the_window_role_never_reads_the_key(monkeypatch, tmp_path):
    monkeypatch.setattr(roles_module, "_run_window", lambda **kwargs: {"status": "COMPLETE", "kind": "WINDOW"})
    run = _run_role(monkeypatch, tmp_path, WINDOW, {KEY: "MAYBE"})
    assert run.error is None and run.builds == 0


# --- the ON attach watcher (R4 drills) --------------------------------------------------------------------------------

def _watcher(monkeypatch, tmp_path, kind, *, outcomes):
    template, _provider = _build()
    check = roles_module._SessionTemplateCheck(
        kind=kind, mode="ON", state=None, bundle={}, environment={}, session_binding=SimpleNamespace(
            binding_id=SESSION_ID))
    check.template = template
    check.ledger_path = tmp_path / "ledger.json"
    check.ledger = {"session_binding_id": str(SESSION_ID), "template_failures": 0, "diverged": False}
    results = iter(outcomes)
    faults = []

    class Pool:
        def closeall(self):
            pass

    def first(_provider, session_binding_id):
        assert session_binding_id == SESSION_ID
        value = next(results)
        if isinstance(value, Exception):
            raise value
        return value

    def compare(binding, *, sequence):
        return binding

    monkeypatch.setattr(roles_module, "_provider", lambda _environment: ("provider", Pool()))
    monkeypatch.setattr(roles_module, "_first_attached_production_binding", first)
    monkeypatch.setattr(roles_module, "emit_fault", lambda **kwargs: faults.append(kwargs))
    monkeypatch.setattr(roles_module._SessionTemplateAttachWatcher, "POLL_SECONDS", 0.001)
    check.compare = compare
    stop = threading.Event()
    watcher = roles_module._SessionTemplateAttachWatcher(check=check, environment={}, stop_event=stop)
    watcher._run()
    return watcher, stop, faults, check


@pytest.mark.parametrize("kind", (INGRESS, MARKET_STATE, FLOW))
def test_watcher_match_after_waiting_for_the_attach(monkeypatch, tmp_path, kind):
    watcher, stop, faults, check = _watcher(monkeypatch, tmp_path, kind, outcomes=(None, None, []))
    assert watcher.result == "MATCH" and not stop.is_set() and faults == [] and not check.ledger["diverged"]


@pytest.mark.parametrize("kind", (MARKET_STATE, FLOW))
def test_watcher_mismatch_restarts_market_state_and_flow_on_the_per_e_binding(monkeypatch, tmp_path, kind):
    watcher, stop, faults, check = _watcher(monkeypatch, tmp_path, kind, outcomes=(["contracts[0]: a != b"],))
    assert watcher.result == "TEMPLATE_DIVERGED" and stop.is_set() and watcher.restart_requested
    (fault,) = faults
    assert fault["kind"] == "P8_SESSION_TEMPLATE_DIVERGED" and fault["action"] == "RESTART_ON_PER_E_BINDING"
    assert load_session_binding_ledger(check.ledger_path, SESSION_ID)["diverged"] is True


def test_watcher_mismatch_keeps_ingress_running(monkeypatch, tmp_path):
    watcher, stop, faults, _check = _watcher(monkeypatch, tmp_path, INGRESS, outcomes=(["x"],))
    assert watcher.result == "TEMPLATE_DIVERGED" and not stop.is_set() and not watcher.restart_requested
    assert faults[0]["action"] == "KEEP_RUNNING"


def test_watcher_three_failed_comparisons_count_as_a_mismatch(monkeypatch, tmp_path):
    watcher, stop, faults, _check = _watcher(
        monkeypatch, tmp_path, FLOW, outcomes=(RuntimeError("a"), RuntimeError("b"), RuntimeError("c")))
    assert watcher.result == "COMPARE_UNAVAILABLE" and stop.is_set() and faults[0]["kind"] == (
        "P8_SESSION_TEMPLATE_DIVERGED")


def test_a_restart_requested_by_the_watcher_is_not_a_template_failure(monkeypatch, tmp_path):
    template, _provider = _build()
    check = SimpleNamespace(template=template, ledger={"template_failures": 0}, failures=[])
    check.record_failure = lambda error: check.failures.append(error)

    class Pool:
        def closeall(self):
            pass

    class Watcher:
        def __init__(self, **_kwargs):
            self.restart_requested = True

        def start(self):
            pass

        def close(self):
            pass

    rows = []
    monkeypatch.setattr(roles_module, "_provider", lambda _environment: ("provider", Pool()))
    monkeypatch.setattr(roles_module, "validate_advanced_options_v3_runtime_identity", lambda *_a: None)
    monkeypatch.setattr(roles_module, "_SessionTemplateAttachWatcher", Watcher)
    monkeypatch.setattr(roles_module, "_record_session_template_failure", lambda *a, **k: rows.append(1))
    monkeypatch.setattr(roles_module, "_run_flow", lambda **_k: (_ for _ in ()).throw(RuntimeError("stopped")))
    with pytest.raises(RuntimeError, match="stopped"):
        roles_module._run_p8_role_on_session_template(
            kind=FLOW, package={}, bundle={}, environment={}, stop_event=threading.Event(), state_observer=None,
            session_state=None, check=check)
    assert check.failures == [] and rows == []


# --- the failure row of a template-bound role --------------------------------------------------------------------------

class _FailureProvider:
    def __init__(self, row):
        self.row = row
        self.sql = []

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        provider = self

        class Cursor:
            def execute(self, sql, params=()):
                provider.sql.append((sql, params))

            def fetchone(self):
                return provider.row

        yield SimpleNamespace(cursor=Cursor())


def _failure(monkeypatch, row):
    template, _provider = _build()
    written = []
    monkeypatch.setattr(roles_module, "session_acquisition_authorization_from_payload",
                        lambda _payload: SimpleNamespace(authorization_id=uuid4()))
    monkeypatch.setattr(roles_module, "_record_v3_resident_failure",
                        lambda _provider, binding, **kwargs: written.append((binding, kwargs)))
    provider = _FailureProvider(row)
    roles_module._record_session_template_failure(
        provider, template, bundle={"v3_authorities": {"session_acquisition": {}}}, kind=FLOW,
        error=RuntimeError("x"))
    return template, written, provider


def test_a_failure_before_any_window_writes_no_row(monkeypatch):
    _template, written, provider = _failure(monkeypatch, None)
    assert written == [] and "window_run.state IN ('PENDING','RUNNING')" in provider.sql[0][0]


def test_a_failure_after_the_first_window_targets_the_earliest_open_window(monkeypatch):
    template, written, _provider = _failure(monkeypatch, (str(FIRST_WINDOW),))
    ((binding, kwargs),) = written
    assert binding.window_id == FIRST_WINDOW and binding.enrollment is template.enrollment
    assert kwargs["kind"] is FLOW


# --- flow: the session journal start and the context cutoff -------------------------------------------------------------

def test_off_and_record_never_read_the_journal():
    assert options_session_journal_start_point(object(), environment={}) is None
    assert options_session_journal_start_point(object(), environment={KEY: "RECORD"}) is None


def test_on_a_young_journal_starts_at_its_first_frame(tmp_path, caplog):
    path = r67b._journal(tmp_path / "young.sqlite", timedelta(minutes=3), frame_age=timedelta(minutes=3))
    with caplog.at_level(logging.WARNING):
        started, raw, event = options_session_journal_start_point(path, environment={KEY: "ON"})
    assert (raw, event) == (0, 0) and "P8_SESSION_TEMPLATE start=SESSION_JOURNAL_START" in caplog.text


def test_on_an_old_or_unreadable_journal_uses_the_r206_rule(tmp_path, caplog):
    from realtime.journal import RawJournalReader

    path = r67b._journal(tmp_path / "old.sqlite", timedelta(minutes=3), frame_age=timedelta(minutes=3))
    started = RawJournalReader(path).started_at()
    on = {KEY: "ON"}
    assert options_session_journal_start_point(path, environment=on, now=started + timedelta(minutes=10)) is not None
    with caplog.at_level(logging.WARNING):
        assert options_session_journal_start_point(
            path, environment=on, now=started + timedelta(minutes=10, seconds=1)) is None
        bad = tmp_path / "bad.sqlite"
        bad.write_bytes(b"not sqlite" * 64)
        assert options_session_journal_start_point(bad, environment=on) is None
    assert "reason=JOURNAL_OLDER_THAN_MAX" in caplog.text and "reason=JOURNAL_START_UNREADABLE" in caplog.text


def test_flow_off_and_record_late_start_as_before(monkeypatch, tmp_path):
    for value in (None, "RECORD"):
        _set(monkeypatch, value)
        _world, _outcome, session, late_reads = r67b._flow(
            monkeypatch, tmp_path, first_frame=None, late_start=True, journal_age=r67b.YOUNG)
        assert session.start.offset == 5 and session.start.reason == runners.WARMING_LATE_START
        assert len(late_reads) == 1


def test_flow_on_starts_a_young_journal_at_its_first_frame(monkeypatch, tmp_path, caplog):
    _set(monkeypatch, "ON")
    with caplog.at_level(logging.WARNING):
        _world, outcome, session, late_reads = r67b._flow(
            monkeypatch, tmp_path, first_frame=None, late_start=True, journal_age=r67b.YOUNG)
    assert session.start.offset == 0 and session.late_cutoff is None and late_reads == []
    assert outcome.state == "COMPLETE" and "P8_SESSION_TEMPLATE start=SESSION_JOURNAL_START" in caplog.text


def test_flow_context_cutoff():
    template, _provider = _build()
    assert roles_module._flow_context_cutoff(template) == START
    per_e, _universe = _per_e_like(template)
    assert roles_module._flow_context_cutoff(per_e) == START  # the receipts cutoff of the fake


# --- r209 item 7 acceptance --------------------------------------------------------------------------------------------

def test_r209_on_binds_flow_at_activation_and_replays_from_the_first_frame(
        monkeypatch, tmp_path):
    run = _run_role(monkeypatch, tmp_path, FLOW, {KEY: "ON"})
    assert run.error is None
    assert run.ran[0][0] is run.session_template
    assert run.state.calls == [
        "load_preopen_session_binding",
        "load_latest_downstream_binding",
    ]
    assert run.observed[0][0] == "BOUND_TO_SESSION"

    path = r67b._journal(
        tmp_path / "r209-first-frame.sqlite",
        timedelta(minutes=3),
        frame_age=timedelta(minutes=3),
    )
    started, raw_offset, event_offset = options_session_journal_start_point(
        path, environment={KEY: "ON"},
    )
    assert started is not None
    assert (raw_offset, event_offset) == (0, 0)


@pytest.mark.parametrize(("mode", "builds"), ((None, 0), ("RECORD", 1)))
def test_r209_off_and_record_keep_the_per_e_binding_and_do_not_enable_replay(
        monkeypatch, tmp_path, mode, builds):
    environment = {} if mode is None else {KEY: mode}
    run = _run_role(monkeypatch, tmp_path, FLOW, environment)
    assert run.error is None
    assert run.ran[0][0] is run.template
    assert run.builds == builds
    assert run.faults == []
    assert options_session_journal_start_point(
        object(), environment=environment,
    ) is None


def test_r209_on_refusal_and_old_journal_guards_keep_the_r208_fallback(
        monkeypatch, tmp_path):
    from realtime.journal import RawJournalReader

    run = _run_role(
        monkeypatch,
        tmp_path,
        FLOW,
        {KEY: "ON"},
        build=SessionTemplateRefused("SLOT_SET_NOT_CONTRACTS"),
    )
    assert run.error is None
    assert run.ran[0][0] is run.template
    assert run.faults[0]["action"] == "TODAYS_PATH"

    path = r67b._journal(
        tmp_path / "r209-old.sqlite",
        timedelta(minutes=3),
        frame_age=timedelta(minutes=3),
    )
    started = RawJournalReader(path).started_at()
    assert options_session_journal_start_point(
        path,
        environment={KEY: "ON"},
        now=started + timedelta(minutes=10, seconds=1),
    ) is None


# --- the role status / health --------------------------------------------------------------------------------------

def test_template_evidence_validates_and_rejects_changes():
    template, _provider = _build()
    evidence = session_template_evidence(template, template_failures=1)
    assert evidence["schema"] == TEMPLATE_SCHEMA and evidence["contracts"] == 3 and evidence["template_failures"] == 1
    validate_session_template_evidence(evidence)
    for broken in ({**evidence, "contracts": 4}, {**evidence, "schema": "x"}, None):
        with pytest.raises(RuntimeError):
            validate_session_template_evidence(broken)


def test_health_accepts_bound_to_session(tmp_path):
    import test_advanced_options_p8_docker_runtime as dockerrt
    from realtime.advanced_options_p8_docker import P8_SERVICE_NAMES

    package_path, bundle_path, bundle = dockerrt._write_bundle(tmp_path)
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    checked = dockerrt.START + timedelta(minutes=2)
    template, _provider = _build()
    evidence = session_template_evidence(template)
    status = {
        "schema": runtime_module.P8_STATUS_SCHEMA, "kind": "FLOW", "service_name": P8_SERVICE_NAMES[FLOW],
        "package_sha256": bundle["package_sha256"], "package_nonce": bundle["package_nonce"],
        "bundle_sha256": bundle["bundle_sha256"], "window_id": bundle["window_id"],
        "observed_at_utc": checked.isoformat(), "state": runtime_module.P8_BOUND_TO_SESSION, "owner_epoch": 1,
        "lease_until_utc": (checked + timedelta(seconds=30)).isoformat(), "role_evidence": None,
        "downstream_binding": evidence, "effects": dict(runtime_module.P8_EFFECT_DENIALS),
    }
    (status_dir / "flow.json").write_text(json.dumps(status), encoding="utf-8")
    environment = {"REALTIME_V2_P8_STATUS_DIR": str(status_dir)}
    result = runtime_module.check_p8_docker_service_health(
        FLOW, package_path, bundle_path, environment=environment, checked_at=checked)
    assert result["status"] == "READY" and result["state"] == "BOUND_TO_SESSION"
    assert result["downstream_binding"] == evidence
    status["downstream_binding"] = {**evidence, "template_sha256": "0"}
    (status_dir / "flow.json").write_text(json.dumps(status), encoding="utf-8")
    with pytest.raises(RuntimeError, match="session template evidence"):
        runtime_module.check_p8_docker_service_health(
            FLOW, package_path, bundle_path, environment=environment, checked_at=checked)


def test_the_service_accepts_the_bound_to_session_state():
    source = inspect.getsource(runtime_module.run_p8_docker_service)
    assert "P8_BOUND_TO_SESSION" in source  # observe_binding admits it; the loop moves it to BOUND_TO_E at the attach
    assert runtime_module.P8_BOUND_TO_SESSION == "BOUND_TO_SESSION"


# --- Risk 1: every attribute the role paths read exists on the template (AST, grep-driven) ------------------------------

# The functions a template-bound role runs (ON), and functions with a `binding` parameter that never see a template.
_TEMPLATE_PATH_FUNCTIONS = (
    "_run_ingress", "_run_v3_acquisition_observer", "_shard_layout", "_admissions", "_shard_map",
    "_snapshot_v3_resident_windows", "_record_v3_resident_completion", "_record_v3_resident_failure",
    "_run_market_state", "_market_state_shard_child_payload", "_run_market_state_shard_parent",
    "_run_flow", "_flow_environment", "_contract_scope_resolution", "_contract_scope", "_flow_context_cutoff",
    "_session_template_derived_parts", "_record_session_template_failure",
)
_NOT_TEMPLATE_PATHS = {
    "_v3_resident_dependencies": "window role only",
    "_wait_v3_binding": "per-E wait (today's path)",
    "_v3_role_binding": "today's path only (ON binds the template before it)",
    "_downstream_binding_evidence": "per-E evidence (today's path / window role)",
    "_manifest": "legacy non-V3 ingress only",
    "_run_window": "window role only",
    "_run_p8_role_on_session_template": "passes the template through",
    "_first_attached_production_binding": "reads the per-E binding",
}
# Reads on a branch a template never takes (the legacy non-V3 ingress after the V3 return; the receipts branch of
# _flow_context_cutoff after the template check).
_ALLOWED = {
    ("_run_ingress", "control.receipts.options_input_ready.spec.cutoff"),
    ("_flow_context_cutoff", "binding.enrollment.control_plane.receipts.options_input_ready.spec.cutoff"),
}


def _chain(node):
    names = []
    while isinstance(node, ast.Attribute):
        names.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return ".".join([node.id, *reversed(names)])
    return None


def _reads(function):
    """Attribute chains rooted at `binding`, at `control` (= binding.enrollment.control_plane) and at loop variables
    over `...activity_selection.contracts`, as written in the source (longest chain per expression)."""
    chains = set()
    contract_names = set()
    for node in ast.walk(function):
        iterator = None
        target = None
        if isinstance(node, ast.For):
            iterator, target = node.iter, node.target
        elif isinstance(node, ast.comprehension):
            iterator, target = node.iter, node.target
        if iterator is not None and isinstance(target, ast.Name):
            text = _chain(iterator) or ""
            if text.endswith("activity_selection.contracts"):
                contract_names.add(target.id)
    parents = {}
    for node in ast.walk(function):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    for node in ast.walk(function):
        if not isinstance(node, ast.Attribute) or isinstance(parents.get(node), ast.Attribute):
            continue
        text = _chain(node)
        if text is None:
            continue
        root = text.split(".", 1)[0]
        if root in ("binding", "control") or root in contract_names:
            chains.add(("contract." + text.split(".", 1)[1]) if root in contract_names else text)
    return chains


def _resolve(template, chain):
    value = {
        "binding": template,
        "control": template.enrollment.control_plane,
        "contract": template.enrollment.activity_selection.contracts[0],
    }[chain.split(".", 1)[0]]
    for name in chain.split(".")[1:]:
        value = getattr(value, name)
    return value


def test_every_attribute_the_role_paths_read_exists_on_the_template():
    template, _provider = _build()
    tree = ast.parse(inspect.getsource(roles_module))
    functions = {
        node.name: node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    missing = []
    checked = 0
    for name in _TEMPLATE_PATH_FUNCTIONS:
        for chain in sorted(_reads(functions[name])):
            if (name, chain) in _ALLOWED:
                continue
            checked += 1
            try:
                _resolve(template, chain)
            except AttributeError:
                missing.append(f"{name}: {chain}")
    assert missing == [] and checked > 40


def test_every_function_that_takes_a_binding_is_classified():
    """A new function with a `binding` parameter forces a decision: on the template path (then the test above checks
    its reads) or not."""
    tree = ast.parse(inspect.getsource(roles_module))
    unclassified = sorted(
        node.name for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(argument.arg == "binding" for argument in (*node.args.args, *node.args.kwonlyargs))
        and node.name not in _TEMPLATE_PATH_FUNCTIONS and node.name not in _NOT_TEMPLATE_PATHS
        and node.name not in ("observe_binding", "compare")
    )
    assert unclassified == []


def test_the_real_role_helpers_run_with_a_real_template():
    """The shard layout, admissions, flow scope and the market-state child payload (a pickle round trip) on the real
    template type."""
    template, _provider = _build()
    layout = roles_module._shard_layout(template)
    assert layout.shard_map.shard_count == 1 and len(layout.shard_map.assignments) == 3
    assert set(roles_module._admissions(template)) == set(TICKERS)
    resolution = roles_module._contract_scope_resolution(
        template, roles_module.load_advanced_options_flow_policy())
    assert resolution.scope is not None or resolution.unavailable
    payload = roles_module._market_state_shard_child_payload(
        bundle={}, binding=template, environment={}, selection_plan=None, layout=layout, owner_id=uuid4(),
        journal_generation=GENERATION, late_point=None)
    assert payload is not None and payload["source_flow"] is template.enrollment.control_plane.source_flow


def test_the_template_types_carry_only_what_the_roles_read():
    assert SessionControlPlane.__slots__ == (
        "session_date", "cohort_id", "plan_id", "manifest_id", "manifest_sha256", "profile_sha256",
        "slot_set_sha256", "universe_sha256", "option_underlyings", "source_flow")
    assert not hasattr(SessionControlPlane, "receipts")
    assert SessionEnrollment.__slots__ == ("control_plane", "activity_selection")
    assert SessionActivitySelection.__slots__ == ("contracts",)
    assert P8SessionTemplate.__slots__ == ("session_binding_id", "enrollment", "window_id", "flow_context_cutoff",
                                           "sequence")
