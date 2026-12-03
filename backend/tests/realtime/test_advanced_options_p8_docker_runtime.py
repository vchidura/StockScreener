from __future__ import annotations

import copy
import json
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime.advanced_options_p8_canary_authorization import (
    canonical_sha256,
)
from realtime.advanced_options_p8_docker import (
    DOCKER_HOST,
    P8_COMPOSE_PROFILE,
    P8_COMPOSE_PROJECT,
    P8_COMPONENT_NAMES,
    P8_SERVICE_NAMES,
    AdvancedOptionsDockerServicePort,
    P8DockerServiceHandle,
    isolated_p8_compose_environment,
    p8_container_command,
    p8_health_command,
    validate_p8_service_membership,
)
from realtime.advanced_options_p8_runtime import (
    P8_EFFECT_DENIALS,
    P8_EXECUTION_BUNDLE_SCHEMA,
    P8_STATUS_SCHEMA,
    P8HeartbeatResidentLauncher,
    P8RuntimeComponents,
    build_advanced_options_p8_runtime,
    check_p8_docker_service_health,
    run_p8_docker_service,
    validate_p8_docker_service_environment,
    validate_p8_execution_bundle,
)
from realtime.advanced_options_v3_deployment import (
    ADVANCED_OPTIONS_V3_COMPOSE_PROFILE,
    ADVANCED_OPTIONS_V3_PROFILE_SHA256,
    ADVANCED_OPTIONS_V3_QUALIFICATION_STATE,
    advanced_options_v3_profile_payload,
)
import realtime.advanced_options_p8_runtime as runtime_module
import realtime.advanced_options_p8_roles as roles_module
from realtime.advanced_options_flow_policy import (
    load_advanced_options_flow_policy,
)
from realtime.advanced_options_service import (
    AdvancedOptionsProcessKind,
    AdvancedOptionsProcessSpec,
)
from realtime.advanced_gateway import AdvancedGateway, GatewayConfiguration
from realtime.buffer import BufferLimits, RawMessageBuffer
from realtime.portal_publisher import PortalPublicationConfig
from realtime.preflight import ProviderTier
from realtime.contracts import EQUITY_VALIDATION_UNIVERSE
from realtime.materialization import MaterializerShardMap
from realtime.orchestration_repository import WindowSpec
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5
from realtime.advanced_options_service import OPTIONS_V3_STAGE_ORDER
from realtime.retention_lifecycle_docker import CommandResult


UTC = timezone.utc
START = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=1)
STOP = START + timedelta(minutes=10)
CONTAINER_ID = "a" * 64
ROOT = Path(__file__).resolve().parents[3]


def test_flow_scope_keeps_eligible_subset_and_marks_unavailable():
    session_date = START.date()
    binding = SimpleNamespace(
        enrollment=SimpleNamespace(
            control_plane=SimpleNamespace(
                session_date=session_date,
                manifest_sha256="1" * 64,
                slot_set_sha256="2" * 64,
            ),
            activity_selection=SimpleNamespace(
                contracts=(
                    SimpleNamespace(
                        contract_ticker=(
                            f"O:SPY{session_date + timedelta(days=5):%y%m%d}"
                            "C00100000"
                        ),
                        underlyer="SPY",
                        expiration_date=(
                            session_date + timedelta(days=5)
                        ),
                    ),
                    SimpleNamespace(
                        contract_ticker=(
                            f"O:SPY{session_date + timedelta(days=3):%y%m%d}"
                            "C00101000"
                        ),
                        underlyer="SPY",
                        expiration_date=(
                            session_date + timedelta(days=3)
                        ),
                    ),
                    SimpleNamespace(
                        contract_ticker=(
                            f"O:XYZ{session_date + timedelta(days=5):%y%m%d}"
                            "P00100000"
                        ),
                        underlyer="XYZ",
                        expiration_date=(
                            session_date + timedelta(days=5)
                        ),
                    ),
                ),
            ),
        ),
    )

    resolved = roles_module._contract_scope_resolution(
        binding,
        load_advanced_options_flow_policy(),
    )

    assert resolved.scope is not None
    # G102 universe sizing O-3 (Nov 15): an underlying the flow policy does not list (XYZ) gets the default tier,
    # so only the contract outside the DTE lanes is unavailable.
    assert tuple(
        row.contract_ticker for row in resolved.scope.contracts
    ) == (
        binding.enrollment.activity_selection.contracts[
            0
        ].contract_ticker,
        binding.enrollment.activity_selection.contracts[
            2
        ].contract_ticker,
    )
    assert {
        row.reason_code for row in resolved.unavailable
    } == {
        "FLOW_V1_DTE_UNAVAILABLE",
    }


def test_persisted_logical_shards_drive_materializer_assignments():
    contracts = (
        SimpleNamespace(
            instrument_id=101,
            contract_ticker="O:QQQ261106C00100000",
        ),
        SimpleNamespace(
            instrument_id=102,
            contract_ticker="O:QQQ261106P00100000",
        ),
        SimpleNamespace(
            instrument_id=201,
            contract_ticker="O:SPY261106C00100000",
        ),
    )
    binding = SimpleNamespace(
        enrollment=SimpleNamespace(
            activity_selection=SimpleNamespace(
                contracts=contracts,
            ),
        ),
    )
    plan = SimpleNamespace(
        members=tuple(
            SimpleNamespace(contract_ticker=row.contract_ticker)
            for row in contracts
        ),
        shards=(
            SimpleNamespace(
                shard_slot=1,
                contract_tickers=(
                    contracts[0].contract_ticker,
                    contracts[1].contract_ticker,
                ),
            ),
            SimpleNamespace(
                shard_slot=2,
                contract_tickers=(
                    contracts[2].contract_ticker,
                ),
            ),
        ),
    )

    layout = roles_module._shard_layout(binding, plan)

    assert layout.shard_map.shard_count == 2
    assert layout.shard_map.assignments == (
        (101, 0),
        (102, 0),
        (201, 1),
    )


def test_flow_unavailable_window_persists_terminal_stage_evidence(
    monkeypatch,
):
    from realtime import advanced_options_p8_production as production

    binding = SimpleNamespace(
        window_id=UUID("11111111-2222-3333-4444-555555555555"),
    )
    resolution = SimpleNamespace(
        unavailable=(
            SimpleNamespace(
                contract_ticker="O:AMD261106C00100000",
                underlyer="AMD",
                reason_code="FLOW_V1_UNDERLYING_UNAVAILABLE",
            ),
        ),
    )
    persisted = []

    class Repository:
        def finish_unavailable_window(
            self,
            window_id,
            stage_results,
            *,
            now,
        ):
            persisted.append((window_id, stage_results, now))
            return True

    monkeypatch.setattr(
        production,
        "PostgresOrchestrationRepository",
        lambda _provider: Repository(),
    )

    result = production._unavailable_serial_window(
        provider=object(),
        binding=binding,
        stage_order=("OPTIONS_FLOW", "OPTIONS_INPUT_GATE"),
        flow_resolution=resolution,
        dependency_evidence={
            "FLOW": {"flow_state": "UNAVAILABLE"},
        },
    )

    assert result["status"] == "FINISHED"
    assert result["window_state"] == "UNAVAILABLE"
    assert result["flow_state"] == "UNAVAILABLE"
    assert result["persisted"] is True
    assert result["stage_results"]["OPTIONS_FLOW"]["state"] == (
        "UNAVAILABLE"
    )
    assert result["stage_results"]["OPTIONS_FLOW"][
        "reason_codes"
    ][1].startswith("UNAVAILABLE_EVIDENCE:")
    assert len(persisted) == 1


def test_flow_resident_targets_raw_and_normalized_offsets_independently(
    monkeypatch,
):
    target = SimpleNamespace(
        target_window_id=UUID(
            "11111111-2222-3333-4444-555555555555"
        ),
        journal_generation=UUID(
            "22222222-3333-4444-5555-666666666666"
        ),
        options_cutoff=START,
    )

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    monkeypatch.setattr(
        roles_module,
        "session_acquisition_authorization_from_payload",
        lambda _value: SimpleNamespace(authorization_id=UUID(int=1)),
    )
    monkeypatch.setattr(
        roles_module,
        "load_ready_resident_window_targets_cursor",
        lambda *_args, **_kwargs: (target,),
    )
    recorded = []
    monkeypatch.setattr(
        roles_module,
        "_record_v3_resident_completion",
        lambda *_args, **kwargs: recorded.append(kwargs),
    )
    kwargs = {
        "bundle": {
            "orchestration": {"catalog_version": "stages_v5"},
            "v3_authorities": {"session_acquisition": {}},
        },
        "member": roles_module.ResidentCompletionMember.FLOW,
        "owner_epoch": 7,
        "reader": SimpleNamespace(
            offsets_at=lambda _cutoff: (100, 90)
        ),
        "shard_map_sha256_value": "a" * 64,
        "shard_ids_value": (0,),
        "evidence_ref": "flow-checkpoint",
    }

    assert roles_module._snapshot_v3_resident_windows(
        Provider(),
        object(),
        raw_offset=100,
        normalized_offset=90,
        flow_checkpoint_offset=100,
        **kwargs,
    ) == 1
    evidence = recorded[-1]["evidence"]
    assert evidence["raw_end_offset"] == 100
    assert evidence["normalized_end_offset"] == 90
    assert evidence["checkpoint_end_offset"] == 100
    assert recorded[-1]["ending_offset"] == 100

    recorded.clear()
    assert roles_module._snapshot_v3_resident_windows(
        Provider(),
        object(),
        raw_offset=99,
        normalized_offset=90,
        flow_checkpoint_offset=100,
        **kwargs,
    ) == 0
    assert roles_module._snapshot_v3_resident_windows(
        Provider(),
        object(),
        raw_offset=100,
        normalized_offset=89,
        flow_checkpoint_offset=100,
        **kwargs,
    ) == 0
    assert roles_module._snapshot_v3_resident_windows(
        Provider(),
        object(),
        raw_offset=100,
        normalized_offset=90,
        flow_checkpoint_offset=99,
        **kwargs,
    ) == 0
    assert not recorded


def test_window_separates_market_and_flow_shard_expectations():
    from realtime.advanced_options_p8_window import (
        _journal_owner_epoch,
        _resident_owner_epoch,
        _resident_shard_expectations,
    )

    market = {
        "shard_ids": [0, 1],
        "shard_map_sha256": "a" * 64,
    }
    flow = {
        "owner_epoch": 4,
        "shard_ids": [0],
        "shard_map_sha256": "b" * 64,
    }

    assert _resident_owner_epoch(flow) == 4
    with pytest.raises(
        RuntimeError,
        match="flow resident owner epoch changed",
    ):
        _resident_owner_epoch({})
    journal_environment = SimpleNamespace(
        options_flow_source=SimpleNamespace(
            registration=SimpleNamespace(owner_epoch=3),
        ),
    )
    assert _journal_owner_epoch(journal_environment) == 3
    with pytest.raises(
        RuntimeError,
        match="journal owner epoch changed",
    ):
        _journal_owner_epoch(SimpleNamespace())
    assert _resident_shard_expectations(
        market,
        flow,
        flow_shard_count=1,
    ) == ((0, 1), (0,), "a" * 64, "b" * 64)
    with pytest.raises(
        RuntimeError,
        match="market-state resident shard evidence changed",
    ):
        _resident_shard_expectations(
            {},
            flow,
            flow_shard_count=1,
        )
    with pytest.raises(
        RuntimeError,
        match="flow resident shard evidence changed",
    ):
        _resident_shard_expectations(
            market,
            {},
            flow_shard_count=1,
        )


def test_acquisition_terminal_clock_accepts_stopped_socket():
    ended_at = datetime(2026, 11, 3, 15, 53, 1, tzinfo=timezone.utc)
    status = {
        "state": "COMPLETE",
        "socket_state": "STOPPED",
        "last_market_event_at_utc": ended_at.isoformat(),
    }

    assert roles_module._acquisition_terminal_ended_at(status) == ended_at
    assert roles_module._acquisition_terminal_ended_at({
        **status,
        "state": "LIVE",
    }) is None


def test_window_accepts_complete_zero_flow_events():
    from realtime.advanced_options_p8_window import (
        _evidence_builder,
        _flow_evidence,
    )

    class Cursor:
        def execute(self, _statement, _parameters):
            return None

        def fetchall(self):
            return ()

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=Cursor())

    provider = Provider()
    events, observations = _flow_evidence(
        provider,
        UUID(int=1),
        SimpleNamespace(committed_offset=0),
        SimpleNamespace(committed_offset=0),
    )

    assert events == {}
    assert observations == ()
    assert callable(_evidence_builder(
        provider,
        object(),
        SimpleNamespace(contract_volumes=(), committed_offset=0),
        {},
        object(),
        START,
        SimpleNamespace(cohort_id=UUID(int=1)),
    ))


def test_flow_volume_reconciler_uses_latest_authorized_snapshot(
    monkeypatch,
):
    downstream = SimpleNamespace(
        sequence=1,
        production_binding={
            "volume_baselines": [
                {
                    "contract_ticker": "O:SPY261120C00450000",
                    "snapshot_volume": 123,
                    "snapshot_at": START.isoformat(),
                    "source_sha256": "a" * 64,
                },
            ],
        },
    )

    class State:
        def load_preopen_session_binding(self, _bundle):
            return object()

        def load_downstream_bindings(self, _session_binding):
            return (downstream,)

    monkeypatch.setattr(
        roles_module,
        "RawJournalReader",
        lambda _path: SimpleNamespace(
            offsets_at=lambda _cutoff: (5, 4)
        ),
    )
    flushes = []
    consumer = SimpleNamespace(
        fed_offset=5,
        routes_contract=lambda _contract: True,
        volume_reconcile_required=lambda: True,
        reconcile_snapshot=lambda *args: SimpleNamespace(
            contract_ticker=args[0],
            session_date=START.date(),
            accepted=True,
            reason=None,
            cumulative_volume=args[1],
            baseline_kind="SNAPSHOT_RECONCILED",
        ),
        mark_reconciled=lambda: True,
        flush=lambda **kwargs: flushes.append(kwargs),
    )
    reconciler = roles_module._FlowVolumeBaselineReconciler(
        session_state=State(),
        bundle={},
        source=SimpleNamespace(path=object()),
        refresh_seconds=0,
    )

    results = reconciler.apply(consumer)

    assert len(results) == 1
    assert results[0].cumulative_volume == 123
    assert flushes == [{
        "reason": "SNAPSHOT_RECONCILE",
        "full": True,
    }]


def test_flow_volume_reconciler_keeps_each_pending_contract_snapshot(
    monkeypatch,
):
    def binding(sequence, ticker, snapshot_at):
        return SimpleNamespace(
            sequence=sequence,
            production_binding={
                "volume_baselines": [{
                    "contract_ticker": ticker,
                    "snapshot_volume": sequence * 100,
                    "snapshot_at": snapshot_at.isoformat(),
                    "source_sha256": f"{sequence:x}" * 64,
                }],
            },
        )

    first = binding(1, "O:SPY261120C00450000", START)
    second = binding(
        2,
        "O:QQQ261120C00400000",
        START + timedelta(minutes=5),
    )

    class State:
        calls = 0

        def load_preopen_session_binding(self, _bundle):
            return object()

        def load_downstream_bindings(self, _session_binding):
            self.calls += 1
            return (first,) if self.calls == 1 else (first, second)

    monkeypatch.setattr(
        roles_module,
        "RawJournalReader",
        lambda _path: SimpleNamespace(
            offsets_at=lambda _cutoff: (5, 4)
        ),
    )
    reconciled = []
    flushes = []
    consumer = SimpleNamespace(
        fed_offset=0,
        routes_contract=lambda _contract: True,
        reconcile_snapshot=lambda *args: (
            reconciled.append(args)
            or SimpleNamespace(accepted=True)
        ),
        mark_reconciled=lambda: True,
        flush=lambda **kwargs: flushes.append(kwargs),
    )
    reconciler = roles_module._FlowVolumeBaselineReconciler(
        session_state=State(),
        bundle={},
        source=SimpleNamespace(path=object()),
        refresh_seconds=0,
    )

    assert reconciler.apply(consumer) == ()
    consumer.fed_offset = 5
    results = reconciler.apply(consumer)

    assert len(results) == 2
    assert [row[0] for row in reconciled] == [
        "O:SPY261120C00450000",
        "O:QQQ261120C00400000",
    ]
    assert flushes == [{
        "reason": "SNAPSHOT_RECONCILE",
        "full": True,
    }]


def test_flow_volume_reconciler_ignores_contracts_outside_the_scope(monkeypatch):
    monkeypatch.setattr(
        roles_module,
        "RawJournalReader",
        lambda _path: SimpleNamespace(
            offsets_at=lambda _cutoff: (5, 4)
        ),
    )
    outside = "O:NFLX261113C00064000"
    inside = "O:SPY261120C00450000"
    reconciled = []
    consumer = SimpleNamespace(
        fed_offset=5,
        routes_contract=lambda contract: contract != outside,
        reconcile_snapshot=lambda *args: (
            reconciled.append(args)
            or SimpleNamespace(accepted=True)
        ),
        mark_reconciled=lambda: True,
        flush=lambda **_kwargs: None,
    )
    reconciler = roles_module._FlowVolumeBaselineReconciler(
        session_state=SimpleNamespace(
            load_preopen_session_binding=lambda _bundle: None,
        ),
        bundle={},
        source=SimpleNamespace(path=object()),
        refresh_seconds=0,
    )
    for ticker in (outside, inside):
        reconciler._pending[(ticker, START)] = {
            "contract_ticker": ticker,
            "snapshot_volume": 7,
            "snapshot_at": START,
        }

    results = reconciler.apply(consumer)

    assert len(results) == 1
    assert [row[0] for row in reconciled] == [inside]
    assert not reconciler._pending


def test_ingress_reconciles_session_without_pending_window(monkeypatch):
    binding = SimpleNamespace(window_id="W-TEMPLATE")
    waited = []
    monkeypatch.setattr(
        roles_module,
        "_wait_v3_binding",
        lambda *_args: waited.append(True),
    )
    # r205: MARKET_STATE / FLOW bind at activation (REALTIME_V3_P8_STATE_AT_ACTIVATION=BIND is permanent): with no
    # window released yet they take the attached template, as INGRESS does, instead of waiting for a release.
    monkeypatch.setattr(
        "realtime.advanced_options_p8_production.load_v3_pending_window_bindings",
        lambda **_kwargs: [],
    )

    assert roles_module._v3_role_binding(
        object(),
        binding,
        {},
        threading.Event(),
        AdvancedOptionsProcessKind.INGRESS,
    ) is binding
    assert not waited

    assert roles_module._v3_role_binding(
        object(),
        binding,
        {},
        threading.Event(),
        AdvancedOptionsProcessKind.FLOW,
    ) is binding
    assert not waited


def test_terminal_journal_reconciliation_is_exact_and_write_free():
    registration = SimpleNamespace(
        status="DRAINED",
        raw_committed_offset=100,
        normalized_committed_offset=90,
        sealed_files_sha256="a" * 64,
    )

    assert roles_module._terminal_journal_is_exact(
        registration,
        raw_offset=100,
        event_offset=90,
    )
    with pytest.raises(
        RuntimeError,
        match="terminal journal offsets changed",
    ):
        roles_module._terminal_journal_is_exact(
            registration,
            raw_offset=101,
            event_offset=90,
        )
    assert not roles_module._terminal_journal_is_exact(
        SimpleNamespace(status="WRITING"),
        raw_offset=100,
        event_offset=90,
    )


def test_unavailable_flow_discovers_quiet_period_target_on_cadence(
    monkeypatch,
):
    generation = UUID("22222222-3333-4444-5555-666666666666")
    registration = SimpleNamespace(
        journal_generation=generation,
        raw_committed_offset=100,
        normalized_committed_offset=90,
        status="WRITING",
    )
    control = SimpleNamespace(
        cohort_id=UUID("33333333-4444-5555-6666-777777777777"),
        source_flow=SimpleNamespace(journal_generation=generation),
    )
    binding = SimpleNamespace(
        enrollment=SimpleNamespace(control_plane=control),
    )
    resolution = SimpleNamespace(
        scope=None,
        unavailable=(
            SimpleNamespace(
                contract_ticker="O:AMD261019C00100000",
                underlyer="AMD",
                reason_code="FLOW_V1_UNDERLYING_UNAVAILABLE",
            ),
        ),
    )
    policy = SimpleNamespace(sha256="a" * 64)
    writes = []

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            writes.append("progress")
            yield SimpleNamespace(cursor=object())

    monkeypatch.setattr(
        roles_module,
        "_lease",
        lambda *_args, **_kwargs: (UUID(int=1), 3),
    )
    monkeypatch.setattr(
        roles_module,
        "_wait_registration",
        lambda *_args, **_kwargs: registration,
    )
    monkeypatch.setattr(
        roles_module,
        "AdvancedOptionsJournalSource",
        lambda **_kwargs: SimpleNamespace(
            path=Path("quiet.sqlite"),
            registration=registration,
        ),
    )
    monkeypatch.setattr(
        roles_module,
        "_journal_root",
        lambda _environment: Path("."),
    )
    monkeypatch.setattr(
        roles_module,
        "_selection_plan",
        lambda _session_state: None,
    )
    monkeypatch.setattr(
        roles_module,
        "_shard_layout",
        lambda *_args, **_kwargs: SimpleNamespace(
            persistent_shards=()
        ),
    )
    monkeypatch.setattr(
        roles_module,
        "_flow_environment",
        lambda *_args, **_kwargs: (None, resolution, policy),
    )
    monkeypatch.setattr(
        roles_module,
        "_registration",
        lambda *_args, **_kwargs: registration,
    )
    monkeypatch.setattr(
        roles_module,
        "RawJournalReader",
        lambda _path: object(),
    )
    snapshots = []
    stop = threading.Event()

    def snapshot(*_args, **_kwargs):
        snapshots.append(True)
        if len(snapshots) == 2:
            stop.set()
        return int(len(snapshots) == 2)

    monkeypatch.setattr(
        roles_module,
        "_snapshot_v3_resident_windows",
        snapshot,
    )
    monotonic = iter((0.0, 0.25, 0.5))
    monkeypatch.setattr(
        roles_module.time,
        "monotonic",
        lambda: next(monotonic),
    )

    result = roles_module._run_flow(
        package={},
        bundle={
            "orchestration": {"catalog_version": "stages_v5"},
            "services": [
                {
                    "kind": "FLOW",
                    "owner_id": str(UUID(int=1)),
                    "lease_resource_key": "flow",
                },
            ],
        },
        binding=binding,
        provider=Provider(),
        environment={},
        stop_event=stop,
    )

    assert result["flow_state"] == "UNAVAILABLE"
    assert len(snapshots) == 2
    assert writes == ["progress"]


def test_target_window_id_binds_session_cohort_key_and_cutoff():
    cohort_id = UUID("8bce9685-d379-5bdd-8aa5-b4990844380d")
    first = WindowSpec(
        cohort_id,
        "MASSIVE_ADVANCED",
        "OPENING-1",
        START,
        START,
        STOP,
    )

    assert first.window_id == WindowSpec(
        cohort_id,
        "MASSIVE_ADVANCED",
        "OPENING-1",
        START,
        START,
        STOP,
    ).window_id
    assert first.window_id != WindowSpec(
        cohort_id,
        "MASSIVE_ADVANCED",
        "OPENING-2",
        START,
        START,
        STOP,
    ).window_id
    assert first.window_id != WindowSpec(
        cohort_id,
        "MASSIVE_ADVANCED",
        "OPENING-1",
        START + timedelta(seconds=1),
        START + timedelta(seconds=1),
        STOP,
    ).window_id


def _package():
    cohort_id = "8bce9685-d379-5bdd-8aa5-b4990844380d"
    session_date = START.date().isoformat()
    prefix = f"advanced-options:{cohort_id}:{session_date}"
    return {
        "package_sha256": "1" * 64,
        "package_nonce": "9c05aeab-e50d-4504-b7dc-ae55e85f8813",
        "window": {
            "session_date": session_date,
            "start_utc": START.isoformat(),
            "stop_utc": STOP.isoformat(),
        },
        "cohort": {"cohort_id": cohort_id},
        "orchestration": {
            "plan_id": "2fef884f-18a1-5567-a319-fc4d5c558ec6",
        },
        "owners": {
            "processes": [
                {
                    "kind": "INGRESS",
                    "owner_name": "advanced-options-ingress-v1",
                    "lease_resource_key": "massive:options:websocket",
                },
                {
                    "kind": "MARKET_STATE",
                    "owner_name": "market-state-materializer-v1",
                    "lease_resource_key": f"{prefix}:market-state",
                },
                {
                    "kind": "FLOW",
                    "owner_name": "option_flow_stream_v1",
                    "lease_resource_key": f"{prefix}:flow",
                },
                {
                    "kind": "WINDOW",
                    "owner_name": "advanced-options-window-v1",
                    "lease_resource_key": f"{prefix}:window",
                },
            ],
        },
    }


def _write_bundle(tmp_path, package=None):
    package = package or _package()
    package_path = tmp_path / "package.json"
    bundle_path = tmp_path / "bundle.json"
    package_path.write_text(
        json.dumps(package, sort_keys=True),
        encoding="utf-8",
    )
    body = {
        "schema": P8_EXECUTION_BUNDLE_SCHEMA,
        "package_sha256": package["package_sha256"],
        "package_nonce": package["package_nonce"],
        "package_path": str(package_path),
        "window": package["window"],
        "cohort_id": package["cohort"]["cohort_id"],
        "plan_id": package["orchestration"]["plan_id"],
        "window_id": "11111111-2222-3333-4444-555555555555",
        "orchestration": dict(package["orchestration"]),
        "v3_authorities": package.get("v3_authorities"),
        "written_at_utc": START.isoformat(),
        "services": [
            {
                **row,
                "owner_id": str(uuid5(
                    NAMESPACE_URL,
                    (
                        "stockscreener:advanced-options-p8-owner:"
                        f"{package['package_nonce']}:{row['kind']}"
                    ),
                )),
                "service_name": P8_SERVICE_NAMES[
                    AdvancedOptionsProcessKind(row["kind"])
                ],
            }
            for row in package["owners"]["processes"]
        ],
        "enrollment": {},
        "history_binding": {},
        "live_observation_sha256": "2" * 64,
        "effect_authorizations": dict(P8_EFFECT_DENIALS),
    }
    body["bundle_sha256"] = canonical_sha256(body)
    bundle_path.write_text(
        json.dumps(body, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return package_path, bundle_path, body


def _service_block(text, service):
    marker = f"  {service}:\n"
    start = text.index(marker)
    lines = text[start:].splitlines(keepends=True)
    block = [lines[0]]
    for line in lines[1:]:
        if (
            line.startswith("  ")
            and not line.startswith("    ")
            and line.strip().endswith(":")
        ):
            break
        block.append(line)
    return "".join(block)


def test_compose_has_exact_four_p8_services_commands_and_isolated_secrets():
    text = (ROOT / "docker-compose.realtime-v2.yml").read_text(
        encoding="utf-8"
    )
    assert set(P8_SERVICE_NAMES) == set(AdvancedOptionsProcessKind)
    assert len(set(P8_SERVICE_NAMES.values())) == 4
    for kind in AdvancedOptionsProcessKind:
        diagnostic = _service_block(text, P8_SERVICE_NAMES[kind])
        normal_name = (
            "realtime-v3-options-p8-"
            + kind.value.casefold().replace("_", "-")
        )
        normal = _service_block(text, normal_name)
        assert f'profiles: !override ["{P8_COMPOSE_PROFILE}"]' in diagnostic
        assert f"service: {normal_name}" in diagnostic
        assert "- legacy-diagnostic" in diagnostic
        assert (
            "REALTIME_V3_OPTIONS_DOWNSTREAM_BINDING_DIR: "
            "/run/advanced-options-downstream"
        ) in diagnostic
        assert (
            "REALTIME_V3_OPTIONS_DOWNSTREAM_BINDING_PATH"
            ":-/diagnostic-only-unset"
        ) in diagnostic
        assert "- /run/advanced-options-p8/package.json" in diagnostic
        assert "- /run/advanced-options-p8/execution-bundle.json" in diagnostic

        assert ADVANCED_OPTIONS_V3_COMPOSE_PROFILE in normal
        assert "advanced-realtime-v3" in normal
        assert "restart: unless-stopped" in normal
        assert "- --docker-service-kind" in normal
        assert f"- {kind.value}" in normal
        assert "- --continuous" in normal
        assert "- --docker-health-kind" in normal
        assert "- postgres" in normal
        assert (
            "- scripts/run_advanced_options_v3_production.py"
            in normal
        )
        assert "- scripts/run_advanced_options_p8_canary.py" not in normal
        assert "/run/advanced-options-p8/package.json" not in normal
        assert "/run/advanced-options-p8/execution-bundle.json" not in normal
        assert "REALTIME_V2_OPTIONS_PIPELINE: MASSIVE_ADVANCED" in normal
        assert "REALTIME_V2_EQUITY_PIPELINE: DISABLED" in normal
        assert "- realtime_v2_app_dsn" in normal
        assert "- realtime_v2_provider_key" not in normal
        if kind is AdvancedOptionsProcessKind.INGRESS:
            assert "REALTIME_V3_ACQUISITION_SPLIT: ENABLED" in normal
            assert (
                "/run/advanced-options-acquisition/binding.json:ro"
                in diagnostic
            )
        assert tuple(P8_COMPONENT_NAMES) == tuple(
            AdvancedOptionsProcessKind
        )
        assert p8_container_command(kind)[0:3] == (
            "python",
            "-B",
            "scripts/run_realtime_v2_container.py",
        )
        assert p8_health_command(kind)[0:3] == (
            "python",
            "-B",
            "scripts/run_advanced_options_p8_canary.py",
        )


def test_package_membership_and_compose_environment_are_exact(tmp_path):
    package = _package()
    validate_p8_service_membership(package)
    package_path, bundle_path, _ = _write_bundle(tmp_path, package)
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )
    environment = isolated_p8_compose_environment(
        {
            "PATH": "retained",
            "POLYGON_API_KEY": "must-not-leak",
            "REALTIME_V2_APP_DSN": "must-not-leak",
            "BROKER_API_KEY": "must-not-leak",
        },
        backend_image="backend@sha256:" + "a" * 64,
        secret_directory=secrets,
        package_path=package_path,
        bundle_path=bundle_path,
    )
    assert environment == {
        "PATH": "retained",
        "DOCKER_HOST": DOCKER_HOST,
        "REALTIME_V2_BACKEND_IMAGE": "backend@sha256:" + "a" * 64,
        "REALTIME_V2_DOCKER_SECRET_DIR": str(secrets.resolve()),
        "REALTIME_V2_P8_PACKAGE_PATH": str(package_path.resolve()),
        "REALTIME_V2_P8_BUNDLE_PATH": str(bundle_path.resolve()),
    }
    changed = copy.deepcopy(package)
    changed["owners"]["processes"].pop()
    with pytest.raises(ValueError, match="exactly four"):
        validate_p8_service_membership(changed)


def test_compose_environment_accepts_local_immutable_image_id(tmp_path):
    package = _package()
    package_path, bundle_path, _ = _write_bundle(tmp_path, package)
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )

    environment = isolated_p8_compose_environment(
        {},
        backend_image="sha256:" + "d" * 64,
        secret_directory=secrets,
        package_path=package_path,
        bundle_path=bundle_path,
    )

    assert environment["REALTIME_V2_BACKEND_IMAGE"] == (
        "sha256:" + "d" * 64
    )


@pytest.mark.parametrize(
    "mutation, match",
    (
        (
            lambda package, bundle: bundle.update(package_sha256="3" * 64),
            "identity",
        ),
        (
            lambda package, bundle: bundle["window"].update(
                stop_utc=(STOP + timedelta(minutes=1)).isoformat()
            ),
            "identity",
        ),
        (
            lambda package, bundle: bundle["services"].pop(),
            "identity",
        ),
    ),
)
def test_bundle_refuses_wrong_package_window_or_membership(
    tmp_path,
    mutation,
    match,
):
    package_path, bundle_path, bundle = _write_bundle(tmp_path)
    mutation(_package(), bundle)
    unsigned = dict(bundle)
    unsigned.pop("bundle_sha256", None)
    bundle["bundle_sha256"] = canonical_sha256(unsigned)
    bundle_path.write_text(json.dumps(bundle), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        validate_p8_execution_bundle(
            package_path,
            bundle_path,
            checked_at=START + timedelta(minutes=2),
        )


def test_bundle_refuses_wrong_kind_and_outside_window(tmp_path):
    package_path, bundle_path, _ = _write_bundle(tmp_path)
    with pytest.raises((TypeError, ValueError)):
        validate_p8_execution_bundle(
            package_path,
            bundle_path,
            expected_kind="INGRESS",
            checked_at=START + timedelta(minutes=2),
        )
    with pytest.raises(ValueError, match="outside"):
        validate_p8_execution_bundle(
            package_path,
            bundle_path,
            expected_kind=AdvancedOptionsProcessKind.INGRESS,
            checked_at=STOP,
        )


def test_service_environment_denies_provider_leak_and_execution_authority():
    validate_p8_docker_service_environment(
        AdvancedOptionsProcessKind.INGRESS,
        {
            "REALTIME_V2_APP_DSN": "fixture",
            "POLYGON_API_KEY": "fixture",
        },
    )
    with pytest.raises(RuntimeError, match="provider credential"):
        validate_p8_docker_service_environment(
            AdvancedOptionsProcessKind.INGRESS,
            {
                "REALTIME_V2_APP_DSN": "fixture",
                "POLYGON_API_KEY": "leaked",
                "REALTIME_V3_ACQUISITION_SPLIT": "ENABLED",
            },
        )
    validate_p8_docker_service_environment(
        AdvancedOptionsProcessKind.INGRESS,
        {
            "REALTIME_V2_APP_DSN": "fixture",
            "REALTIME_V3_ACQUISITION_SPLIT": "ENABLED",
        },
    )
    with pytest.raises(RuntimeError, match="provider credential"):
        validate_p8_docker_service_environment(
            AdvancedOptionsProcessKind.FLOW,
            {
                "REALTIME_V2_APP_DSN": "fixture",
                "POLYGON_API_KEY": "leaked",
            },
        )
    with pytest.raises(RuntimeError, match="forbidden authority"):
        validate_p8_docker_service_environment(
            AdvancedOptionsProcessKind.WINDOW,
            {
                "REALTIME_V2_APP_DSN": "fixture",
                "BROKER_EXECUTION_ENABLED": "1",
            },
        )


def test_health_requires_fresh_lease_identity_and_zero_effects(tmp_path):
    package_path, bundle_path, bundle = _write_bundle(tmp_path)
    status_dir = tmp_path / "status"
    status_dir.mkdir()
    kind = AdvancedOptionsProcessKind.FLOW
    checked = START + timedelta(minutes=2)
    status_path = status_dir / "flow.json"
    status = {
        "schema": P8_STATUS_SCHEMA,
        "kind": kind.value,
        "service_name": P8_SERVICE_NAMES[kind],
        "package_sha256": bundle["package_sha256"],
        "package_nonce": bundle["package_nonce"],
        "bundle_sha256": bundle["bundle_sha256"],
        "window_id": bundle["window_id"],
        "observed_at_utc": checked.isoformat(),
        "state": "ROLE_RUNNING",
        "owner_epoch": 1,
        "lease_until_utc": (
            checked + timedelta(seconds=30)
        ).isoformat(),
        "role_evidence": None,
        "downstream_binding": None,
        "effects": dict(P8_EFFECT_DENIALS),
    }
    status_path.write_text(json.dumps(status), encoding="utf-8")
    environment = {"REALTIME_V2_P8_STATUS_DIR": str(status_dir)}

    result = check_p8_docker_service_health(
        kind,
        package_path,
        bundle_path,
        environment=environment,
        checked_at=checked,
    )

    assert result["status"] == "READY"
    assert result["effects"] == P8_EFFECT_DENIALS
    status["state"] = "READY_WAITING_FOR_E"
    status_path.write_text(json.dumps(status), encoding="utf-8")
    waiting = check_p8_docker_service_health(
        kind,
        package_path,
        bundle_path,
        environment=environment,
        checked_at=checked,
    )
    assert waiting["status"] == "READY_WAITING_FOR_E"
    downstream_binding = {
        "schema": "advanced-options-p8-downstream-binding-v1",
        "session_authorization_id": (
            "11111111-2222-3333-4444-555555555555"
        ),
        "target_window_id": bundle["window_id"],
        "equity_receipt_id": (
            "22222222-3333-4444-5555-666666666666"
        ),
        "equity_input_sha256": "1" * 64,
        "finalized_cutoff_utc": checked.isoformat(),
        "options_cutoff_utc": (
            checked + timedelta(seconds=300)
        ).isoformat(),
        "e_o_seconds": 300.0,
        "equity_binding_sha256": "2" * 64,
        "window_cycle_authorization_sha256": "3" * 64,
    }
    downstream_binding["binding_sha256"] = canonical_sha256(
        downstream_binding
    )
    status["state"] = "BOUND_TO_E"
    status["downstream_binding"] = downstream_binding
    status_path.write_text(json.dumps(status), encoding="utf-8")
    bound = check_p8_docker_service_health(
        kind,
        package_path,
        bundle_path,
        environment=environment,
        checked_at=checked,
    )
    assert bound["status"] == "READY"
    assert bound["downstream_binding"] == downstream_binding
    status["state"] = "ROLE_RUNNING"
    status["effects"]["broker"] = True
    status_path.write_text(json.dumps(status), encoding="utf-8")
    with pytest.raises(RuntimeError, match="health identity"):
        check_p8_docker_service_health(
            kind,
            package_path,
            bundle_path,
            environment=environment,
            checked_at=checked,
        )


class _LeaseCursor:
    def __init__(self):
        self._row = None

    def execute(self, statement, _parameters=()):
        if statement.startswith(
            "SELECT owner_id::text,owner_epoch,lease_until"
        ):
            self._row = (
                str(uuid5(
                    NAMESPACE_URL,
                    (
                        "stockscreener:advanced-options-p8-owner:"
                        f"{_package()['package_nonce']}:FLOW"
                    ),
                )),
                1,
                STOP,
            )
            return
        assert statement.startswith(
            "UPDATE rt.worker_leases SET lease_until="
        )
        self._row = (_parameters[0],)

    def fetchone(self):
        return self._row


class _LeaseConnection:
    closed = False

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    @staticmethod
    def cursor():
        class Manager:
            def __enter__(self):
                return _LeaseCursor()

            def __exit__(self, *_args):
                return False

        return Manager()

    def close(self):
        self.closed = True


def test_docker_service_stops_cleanly_on_a_paused_role(tmp_path, monkeypatch):
    package_path, bundle_path, _bundle = _write_bundle(tmp_path)
    status = tmp_path / "status"
    status.mkdir()

    def role_runner(**kwargs):
        time.sleep(0.05)
        kwargs["stop_event"].set()
        return {
            "status": "PAUSED",
            "kind": kwargs["kind"].value,
            "effects": dict(P8_EFFECT_DENIALS),
        }

    monkeypatch.setattr(
        runtime_module.psycopg2,
        "connect",
        lambda *_args, **_kwargs: _LeaseConnection(),
    )

    assert run_p8_docker_service(
        AdvancedOptionsProcessKind.FLOW,
        package_path,
        bundle_path,
        environment={
            "REALTIME_V2_APP_DSN": "fixture",
            "REALTIME_V2_P8_STATUS_DIR": str(status),
        },
        clock=lambda: START + timedelta(minutes=2),
        role_runner=role_runner,
    ) == 0
    stored = json.loads((status / "flow.json").read_text(encoding="utf-8"))
    assert stored["state"] == "STOPPED"
    assert stored["role_evidence"]["status"] == "PAUSED"


def test_docker_service_invokes_real_role_boundary(tmp_path, monkeypatch):
    package_path, bundle_path, _bundle = _write_bundle(tmp_path)
    status = tmp_path / "status"
    status.mkdir()
    invoked = []

    def role_runner(**kwargs):
        invoked.append(kwargs["kind"])
        time.sleep(0.05)
        kwargs["stop_event"].set()
        return {
            "status": "COMPLETE",
            "kind": kwargs["kind"].value,
            "effects": dict(P8_EFFECT_DENIALS),
        }

    monkeypatch.setattr(
        runtime_module.psycopg2,
        "connect",
        lambda *_args, **_kwargs: _LeaseConnection(),
    )

    assert run_p8_docker_service(
        AdvancedOptionsProcessKind.FLOW,
        package_path,
        bundle_path,
        environment={
            "REALTIME_V2_APP_DSN": "fixture",
            "REALTIME_V2_P8_STATUS_DIR": str(status),
        },
        clock=lambda: START + timedelta(minutes=2),
        role_runner=role_runner,
    ) == 0
    assert invoked == [AdvancedOptionsProcessKind.FLOW]
    stored = json.loads((status / "flow.json").read_text(encoding="utf-8"))
    assert stored["state"] == "STOPPED"
    assert stored["role_evidence"]["status"] == "COMPLETE"


def test_docker_service_uses_injected_state_without_artifact_paths(
    tmp_path,
    monkeypatch,
):
    _package_path, _bundle_path, bundle = _write_bundle(tmp_path)
    package = _package()
    session_binding = SimpleNamespace(binding_sha256="8" * 64)

    class State:
        def __init__(self):
            self.calls = []

        def load_package(self):
            self.calls.append("load_package")
            return package

        def load_execution_bundle(self, **arguments):
            self.calls.append(("load_execution_bundle", arguments))
            return bundle

        def load_preopen_session_binding(self, value):
            assert value is bundle
            self.calls.append("load_preopen_session_binding")
            return session_binding

        def load_latest_downstream_binding(self, value):
            assert value is session_binding
            self.calls.append("load_latest_downstream_binding")
            return None

    state = State()
    missing = tmp_path / "missing"
    status = tmp_path / "in-memory-status"
    status.mkdir()

    def role_runner(**kwargs):
        kwargs["stop_event"].set()
        return {
            "status": "COMPLETE",
            "kind": kwargs["kind"].value,
            "effects": dict(P8_EFFECT_DENIALS),
        }

    monkeypatch.setattr(
        runtime_module.psycopg2,
        "connect",
        lambda *_args, **_kwargs: _LeaseConnection(),
    )

    assert run_p8_docker_service(
        AdvancedOptionsProcessKind.FLOW,
        missing / "package.json",
        missing / "bundle.json",
        environment={
            "REALTIME_V2_APP_DSN": "fixture",
            "REALTIME_V2_P8_STATUS_DIR": str(status),
        },
        clock=lambda: START + timedelta(minutes=2),
        role_runner=role_runner,
        session_state=state,
    ) == 0

    assert state.calls[:3] == [
        (
            "load_execution_bundle",
            {
                "expected_kind": AdvancedOptionsProcessKind.FLOW,
                "checked_at": START + timedelta(minutes=2),
            },
        ),
        "load_package",
        "load_preopen_session_binding",
    ]
    assert "load_latest_downstream_binding" in state.calls
    assert not missing.exists()


def test_production_role_refuses_missing_binding():
    with pytest.raises(RuntimeError, match="binding is unavailable"):
        roles_module.run_p8_role(
            kind=AdvancedOptionsProcessKind.INGRESS,
            package=_package(),
            bundle={"production_binding": None},
            environment={},
            stop_event=threading.Event(),
        )


def test_window_role_requires_dependencies_and_exact_serial_result(
    tmp_path,
    monkeypatch,
):
    status = tmp_path / "status"
    status.mkdir()
    for kind in (
        AdvancedOptionsProcessKind.INGRESS,
        AdvancedOptionsProcessKind.MARKET_STATE,
        AdvancedOptionsProcessKind.FLOW,
    ):
        (status / f"{kind.value.casefold().replace('_', '-')}.json").write_text(
            json.dumps({
                "state": "ROLE_COMPLETE",
                "role_evidence": {
                    "status": "COMPLETE",
                    "kind": kind.value,
                    "effects": dict(P8_EFFECT_DENIALS),
                },
            }),
            encoding="utf-8",
        )
    observed = {}

    def serial(**kwargs):
        observed.update(kwargs["dependency_evidence"])
        return {
            "status": "FINISHED",
            "window_state": "COMPLETE",
            "stage_order": [
                "OPTIONS_ACQUIRE",
                "OPTIONS_ADMISSION",
                "OPTIONS_FLOW",
                "OPTIONS_INPUT_GATE",
                "OPTIONS_CYCLE",
                "OPTIONS_PROJECTION",
                "OPTIONS_PUBLISH",
            ],
        }

    from realtime import advanced_options_p8_production as production

    monkeypatch.setattr(production, "run_p8_serial_window", serial)
    binding = SimpleNamespace(
        window_id=UUID("11111111-2222-3333-4444-555555555555"),
    )

    result = roles_module._run_window(
        package=_package(),
        bundle={},
        binding=binding,
        provider=object(),
        environment={"REALTIME_V2_P8_STATUS_DIR": str(status)},
        stop_event=threading.Event(),
    )

    assert result["status"] == "COMPLETE"
    assert set(observed) == {"INGRESS", "MARKET_STATE", "FLOW"}


def test_v5_window_uses_durable_barrier_and_exact_v3_identity(
    monkeypatch,
):
    package = _package()
    package.update({
        "equity_input_binding": {
            "symbols": list(
                EQUITY_VALIDATION_UNIVERSE.equity_tickers
            ),
        },
        "cohort": {
            **package["cohort"],
            "underlyings": ["QQQ", "SPY"],
        },
        "v3_deployment": {
            "profile": advanced_options_v3_profile_payload(),
            "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
            "state": ADVANCED_OPTIONS_V3_QUALIFICATION_STATE,
            "window_role_authorized": True,
            "qualification_verdict": "PASS",
        },
    })
    package["orchestration"].update({
        "catalog_version": STAGE_CATALOG_VERSION_V5,
        "stage_order": list(OPTIONS_V3_STAGE_ORDER),
    })
    bundle = {
        "package_sha256": package["package_sha256"],
        "orchestration": dict(package["orchestration"]),
        "production_binding": {
            "control": {"option_underlyings": ["QQQ", "SPY"]},
        },
    }
    dependencies = {
        name: {"status": "COMPLETE"}
        for name in ("INGRESS", "MARKET_STATE", "FLOW")
    }
    monkeypatch.setattr(
        roles_module,
        "_v3_resident_dependencies",
        lambda *_args, **_kwargs: dependencies,
    )
    monkeypatch.setattr(
        roles_module,
        "_wait_role_evidence",
        lambda *_args, **_kwargs: pytest.fail(
            "V5 used filesystem role evidence"
        ),
    )
    observed = {}
    stopped = threading.Event()

    def serial(**kwargs):
        observed.update(kwargs)
        stopped.set()
        return {
            "status": "FINISHED",
            "window_state": "COMPLETE",
            "stage_order": list(OPTIONS_V3_STAGE_ORDER),
        }

    from realtime import advanced_options_p8_production as production

    monkeypatch.setattr(production, "run_v3_serial_window", serial)
    binding = SimpleNamespace(
        window_id=UUID("11111111-2222-3333-4444-555555555555"),
    )
    monkeypatch.setattr(
        production,
        "load_v3_pending_window_bindings",
        lambda **_kwargs: (binding,),
    )

    result = roles_module._run_window(
        package=package,
        bundle=bundle,
        binding=binding,
        provider=object(),
        pool=object(),
        environment={},
        stop_event=stopped,
    )

    assert result["status"] == "COMPLETE"
    assert observed["dependency_evidence"] == dependencies
    assert observed["pool"] is not None


def test_v5_window_does_not_reprocess_stale_terminal_binding(
    monkeypatch,
):
    package = _package()
    package.update({
        "equity_input_binding": {
            "symbols": list(
                EQUITY_VALIDATION_UNIVERSE.equity_tickers
            ),
        },
        "cohort": {
            **package["cohort"],
            "underlyings": ["QQQ", "SPY"],
        },
        "v3_deployment": {
            "profile": advanced_options_v3_profile_payload(),
            "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
            "state": ADVANCED_OPTIONS_V3_QUALIFICATION_STATE,
            "window_role_authorized": True,
            "qualification_verdict": "PASS",
        },
    })
    package["orchestration"].update({
        "catalog_version": STAGE_CATALOG_VERSION_V5,
        "stage_order": list(OPTIONS_V3_STAGE_ORDER),
    })
    bundle = {
        "package_sha256": package["package_sha256"],
        "orchestration": dict(package["orchestration"]),
        "production_binding": {
            "control": {"option_underlyings": ["QQQ", "SPY"]},
        },
    }
    monkeypatch.setattr(
        roles_module,
        "_v3_resident_dependencies",
        lambda *_args, **_kwargs: {
            name: {"status": "COMPLETE"}
            for name in ("INGRESS", "MARKET_STATE", "FLOW")
        },
    )
    binding = SimpleNamespace(
        window_id=UUID("11111111-2222-3333-4444-555555555555"),
    )
    stopped = threading.Event()
    pending_calls = []

    def pending(**_kwargs):
        pending_calls.append(True)
        if len(pending_calls) == 2:
            stopped.set()
        return (binding,)

    serial_calls = []

    def serial(**_kwargs):
        serial_calls.append(True)
        return {
            "status": "FINISHED",
            "window_state": "UNAVAILABLE",
            "persisted": True,
            "stage_order": list(OPTIONS_V3_STAGE_ORDER),
        }

    from realtime import advanced_options_p8_production as production

    monkeypatch.setattr(
        production,
        "load_v3_pending_window_bindings",
        pending,
    )
    monkeypatch.setattr(production, "run_v3_serial_window", serial)

    roles_module._run_window(
        package=package,
        bundle=bundle,
        binding=binding,
        provider=object(),
        pool=object(),
        environment={},
        stop_event=stopped,
    )

    assert len(pending_calls) == 2
    assert len(serial_calls) == 1


def test_v5_window_loop_isolates_four_successive_deterministic_windows(
    monkeypatch,
):
    package = _package()
    package.update({
        "equity_input_binding": {
            "symbols": list(
                EQUITY_VALIDATION_UNIVERSE.equity_tickers
            ),
        },
        "cohort": {
            **package["cohort"],
            "underlyings": ["QQQ", "SPY"],
        },
        "v3_deployment": {
            "profile": advanced_options_v3_profile_payload(),
            "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
            "state": ADVANCED_OPTIONS_V3_QUALIFICATION_STATE,
            "window_role_authorized": True,
            "qualification_verdict": "PASS",
        },
    })
    package["orchestration"].update({
        "catalog_version": STAGE_CATALOG_VERSION_V5,
        "stage_order": list(OPTIONS_V3_STAGE_ORDER),
    })
    bundle = {
        "package_sha256": package["package_sha256"],
        "orchestration": dict(package["orchestration"]),
        "production_binding": {
            "control": {"option_underlyings": ["QQQ", "SPY"]},
        },
    }
    windows = tuple(
        SimpleNamespace(window_id=uuid5(
            NAMESPACE_URL,
            f"continuous-v3-window:{index}",
        ))
        for index in range(1, 5)
    )
    offsets = {
        window.window_id: index * 10
        for index, window in enumerate(windows, start=1)
    }
    pending_rounds = iter((
        (windows[0],),
        (windows[0], windows[1]),
        (windows[1], windows[2], windows[3]),
    ))
    last_round = [()]

    def pending(**_kwargs):
        try:
            last_round[0] = next(pending_rounds)
        except StopIteration:
            pass
        return last_round[0]

    from realtime import advanced_options_p8_production as production

    monkeypatch.setattr(
        production,
        "load_v3_pending_window_bindings",
        pending,
    )
    deferred = {windows[1].window_id: 0}

    def dependencies(_provider, window_binding, _bundle, **_kwargs):  # Nov 24: failed_as_result
        if (
            window_binding.window_id == windows[1].window_id
            and deferred[windows[1].window_id] == 0
        ):
            deferred[windows[1].window_id] += 1
            return {
                "status": "DEFERRED",
                "reason_codes": ("RESIDENT_ROLE_NOT_COMPLETE:FLOW",),
            }
        offset = offsets[window_binding.window_id]
        return {
            "INGRESS": {
                "raw_end_offset": offset,
                "normalized_end_offset": offset,
            },
            "MARKET_STATE": {
                "normalized_end_offset": offset,
            },
            "FLOW": {
                "raw_end_offset": offset,
                "checkpoint_end_offset": offset,
                "owner_epoch": 1,
            },
        }

    monkeypatch.setattr(
        roles_module,
        "_v3_resident_dependencies",
        dependencies,
    )
    publications = set()
    alerts = set()
    invocations = []
    first_stop = threading.Event()
    second_stop = threading.Event()

    def serial(**kwargs):
        window_id = kwargs["binding"].window_id
        if window_id in publications:
            return {
                "status": "NOT_CLAIMED",
                "window_state": "COMPLETE",
                "stage_order": list(OPTIONS_V3_STAGE_ORDER),
            }
        invocations.append(window_id)
        publications.add(window_id)
        alerts.add((window_id, "O1"))
        result = {
            "status": "FINISHED",
            "window_state": "COMPLETE",
            "stage_order": list(OPTIONS_V3_STAGE_ORDER),
            "lane_outcomes": {
                "O1": "COMPLETE_SELECTED",
                "O3": (
                    "BLOCKED"
                    if window_id == windows[2].window_id
                    else "COMPLETE_ZERO"
                ),
            },
        }
        if window_id == windows[0].window_id:
            first_stop.set()
        if window_id == windows[3].window_id:
            second_stop.set()
        return result

    monkeypatch.setattr(production, "run_v3_serial_window", serial)
    roles_module._run_window(
        package=package,
        bundle=bundle,
        binding=windows[0],
        provider=object(),
        pool=object(),
        environment={},
        stop_event=first_stop,
    )
    roles_module._run_window(
        package=package,
        bundle=bundle,
        binding=windows[0],
        provider=object(),
        pool=object(),
        environment={},
        stop_event=second_stop,
    )

    assert deferred[windows[1].window_id] == 1
    assert invocations == [
        windows[0].window_id,
        windows[1].window_id,
        windows[2].window_id,
        windows[3].window_id,
    ]
    assert [offsets[value] for value in invocations] == [10, 20, 30, 40]
    assert len(alerts) == 4
    assert len(publications) == 4


class _RecordingStop(threading.Event):
    def __init__(self):
        super().__init__()
        self.waits = []

    def wait(self, timeout=None):
        self.waits.append(timeout)
        return super().wait(0.001)


@pytest.mark.parametrize(
    "first_attempt",
    ("ROLLING_BLOCKED", "INPUT_DEFERRED"),
)
def test_v5_window_retries_blocked_rolling_preflight(
    monkeypatch,
    first_attempt,
):
    package = _package()
    package.update({
        "equity_input_binding": {
            "symbols": list(
                EQUITY_VALIDATION_UNIVERSE.equity_tickers
            ),
        },
        "cohort": {
            **package["cohort"],
            "underlyings": ["QQQ", "SPY"],
        },
        "v3_deployment": {
            "profile": advanced_options_v3_profile_payload(),
            "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
            "state": ADVANCED_OPTIONS_V3_QUALIFICATION_STATE,
            "window_role_authorized": True,
            "qualification_verdict": "PASS",
        },
    })
    package["orchestration"].update({
        "catalog_version": STAGE_CATALOG_VERSION_V5,
        "stage_order": list(OPTIONS_V3_STAGE_ORDER),
    })
    bundle = {
        "package_sha256": package["package_sha256"],
        "orchestration": dict(package["orchestration"]),
        "production_binding": {
            "control": {"option_underlyings": ["QQQ", "SPY"]},
        },
    }
    binding = SimpleNamespace(
        window_id=UUID("11111111-2222-3333-4444-555555555555")
    )
    dependencies = {
        name: {"status": "COMPLETE"}
        for name in ("INGRESS", "MARKET_STATE", "FLOW")
    }
    monkeypatch.setattr(
        roles_module,
        "_v3_resident_dependencies",
        lambda *_args, **_kwargs: dependencies,
    )

    from realtime import advanced_options_p8_production as production

    monkeypatch.setattr(
        production,
        "load_v3_pending_window_bindings",
        lambda **_kwargs: (binding,),
    )
    attempts = []
    stopped = _RecordingStop()

    def serial(**_kwargs):
        attempts.append(True)
        if len(attempts) == 1:
            if first_attempt == "INPUT_DEFERRED":
                return {
                    "status": "DEFERRED",
                    "window_state": "PENDING",
                    "reason_codes": ["MARKS_NOT_READY"],
                }
            raise roles_module.AdvancedOptionsRollingPreflightBlocked(
                SimpleNamespace(reason_codes=("HEAD_NOT_READY",))
            )
        stopped.set()
        return {
            "status": "FINISHED",
            "window_state": "COMPLETE",
            "stage_order": list(OPTIONS_V3_STAGE_ORDER),
        }

    monkeypatch.setattr(production, "run_v3_serial_window", serial)

    result = roles_module._run_window(
        package=package,
        bundle=bundle,
        binding=binding,
        provider=object(),
        pool=object(),
        environment={},
        stop_event=stopped,
    )

    assert result["status"] == "COMPLETE"
    assert len(attempts) == 2
    assert stopped.waits[0] == roles_module._BLOCKED_WINDOW_RETRY_SECONDS


def test_p8_options_gateway_subscriptions_remain_option_only():
    contracts = (
        SimpleNamespace(
            contract_ticker="O:QQQ261021P00500000",
            underlyer="QQQ",
            catalog_version_id=100,
        ),
        SimpleNamespace(
            contract_ticker="O:SPY261021C00600000",
            underlyer="SPY",
            catalog_version_id=101,
        ),
    )
    control = SimpleNamespace(
        session_date=START.date(),
        universe=SimpleNamespace(
            equity_tickers=("QQQ", "SPY"),
            option_underlyings=("QQQ", "SPY"),
        ),
        profile_sha256="1" * 64,
        slot_set_sha256="2" * 64,
    )
    binding = SimpleNamespace(
        enrollment=SimpleNamespace(
            control_plane=control,
            activity_selection=SimpleNamespace(
                contracts=contracts,
            ),
        ),
    )
    manifest = roles_module._manifest(binding)
    gateway = AdvancedGateway(
        GatewayConfiguration.options(),
        manifest,
        RawMessageBuffer(
            BufferLimits(10, 1024, 1_000_000_000),
            monotonic_ns=lambda: 1,
        ),
        api_key="fixture",
        monotonic_ns=lambda: 1,
    )

    assert gateway.subscriptions == (
        "T.O:QQQ261021P00500000",
        "T.O:SPY261021C00600000",
        "Q.O:QQQ261021P00500000",
        "Q.O:SPY261021C00600000",
    )
    assert all(not value.startswith("AM.") for value in gateway.subscriptions)


class _Launcher:
    def __init__(self):
        self.starts = 0
        self.ticks = 0
        self.stops = 0

    def start(self, *, now):
        self.starts += 1
        return {"started": now}

    def tick(self, *, now):
        self.ticks += 1

    def stop(self):
        self.stops += 1


class _Bundle:
    def __init__(self):
        self.loads = 0

    def load(self, **_kwargs):
        self.loads += 1
        return {}


def test_resident_launcher_mandatory_stop_joins_heartbeat():
    launcher = _Launcher()
    resident = P8HeartbeatResidentLauncher(
        launcher,
        _Bundle(),
        interval_seconds=1,
    )
    resident.start(now=START + timedelta(minutes=2))
    resident.stop()
    assert launcher.starts == launcher.stops == 1


class _Transcript:
    def __init__(self):
        self.calls = []
        self.running = True

    def __call__(
        self,
        argv,
        *,
        cwd,
        env,
        timeout_seconds,
        max_capture_bytes,
    ):
        exact = tuple(argv)
        self.calls.append(exact)
        if exact[1] == "compose" and "ps" in exact:
            output = CONTAINER_ID + "\n"
        elif exact[1] == "inspect":
            kind = AdvancedOptionsProcessKind.INGRESS
            output = json.dumps({
                "id": CONTAINER_ID,
                "image": "sha256:" + "b" * 64,
                "command": list(p8_container_command(kind)),
                "entrypoint": None,
                "running": self.running,
                "status": "running" if self.running else "exited",
                "health": "healthy",
                "restart": {
                    "Name": "on-failure",
                    "MaximumRetryCount": 3,
                },
                "labels": {
                    "com.docker.compose.project": P8_COMPOSE_PROJECT,
                    "com.docker.compose.service": P8_SERVICE_NAMES[kind],
                },
            }) + "\n"
        elif exact[1] == "stop":
            self.running = False
            output = CONTAINER_ID + "\n"
        elif exact[1] == "rm":
            output = CONTAINER_ID + "\n"
        else:
            output = ""
        return CommandResult(exact, 0, output.encode(), b"")


def test_docker_port_start_health_stop_and_cleanup_contract(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / "docker-compose.realtime-v2.yml").write_text(
        "services: {}\n",
        encoding="utf-8",
    )
    docker = tmp_path / "docker.exe"
    docker.write_bytes(b"fake")
    package_path, bundle_path, _ = _write_bundle(root)
    secrets = root / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )
    environment = isolated_p8_compose_environment(
        {},
        backend_image="backend@sha256:" + "b" * 64,
        secret_directory=secrets,
        package_path=package_path,
        bundle_path=bundle_path,
    )
    transcript = _Transcript()
    port = AdvancedOptionsDockerServicePort(
        package=_package(),
        repository_root=root,
        docker_executable=docker.resolve(),
        environment=environment,
        runner=transcript,
    )
    spec = AdvancedOptionsProcessSpec(
        AdvancedOptionsProcessKind.INGRESS,
        "advanced-options-ingress-v1",
        "massive:options:websocket",
    )
    handle = port.start(spec)
    assert port.alive(handle)
    port.stop(handle, deadline_seconds=60)
    assert [call[1] for call in transcript.calls].count("stop") == 1
    assert [call[1] for call in transcript.calls].count("rm") == 1
    assert all(
        "--profile" in call and P8_COMPOSE_PROFILE in call
        for call in transcript.calls
        if call[1] == "compose"
    )
    up = next(
        call for call in transcript.calls
        if call[1] == "compose" and "up" in call
    )
    assert "--no-build" in up
    assert "--no-deps" in up
    assert "--wait" in up
    assert all(
        set(row) == {
            "operation",
            "argv_sha256",
            "returncode",
            "stdout_bytes",
            "stdout_sha256",
            "stderr_bytes",
            "stderr_sha256",
            "stdout_overflow",
            "stderr_overflow",
            "timed_out",
        }
        for row in port.evidence()
    )


def test_docker_port_selects_disabled_by_default_v3_profile(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / "docker-compose.realtime-v2.yml").write_text(
        "services: {}\n",
        encoding="utf-8",
    )
    docker = tmp_path / "docker.exe"
    docker.write_bytes(b"fake")
    package = _package()
    package["v3_deployment"] = {
        "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
    }
    package_path, bundle_path, _ = _write_bundle(root, package)
    secrets = root / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )
    environment = isolated_p8_compose_environment(
        {},
        backend_image="backend@sha256:" + "b" * 64,
        secret_directory=secrets,
        package_path=package_path,
        bundle_path=bundle_path,
    )
    transcript = _Transcript()
    port = AdvancedOptionsDockerServicePort(
        package=package,
        repository_root=root,
        docker_executable=docker.resolve(),
        environment=environment,
        runner=transcript,
    )
    spec = AdvancedOptionsProcessSpec(
        AdvancedOptionsProcessKind.INGRESS,
        "advanced-options-ingress-v1",
        "massive:options:websocket",
    )

    port.start(spec)

    compose_calls = [
        call for call in transcript.calls if call[1] == "compose"
    ]
    assert compose_calls
    assert all(
        ADVANCED_OPTIONS_V3_COMPOSE_PROFILE in call
        for call in compose_calls
    )


def test_repository_runtime_factory_wires_docker_without_starting_it(tmp_path):
    root = tmp_path / "repo"
    (root / "backend" / ".realtime-canary").mkdir(parents=True)
    (root / "docker-compose.realtime-v2.yml").write_text(
        "services: {}\n",
        encoding="utf-8",
    )
    package = _package()
    package["cleanup"] = {
        "lock_path": "backend/.realtime-canary/p8.lock",
    }
    package_path = root / "backend" / ".realtime-canary" / "package.json"
    package_path.write_text(json.dumps(package), encoding="utf-8")
    secrets = root / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )
    docker = tmp_path / "docker.exe"
    docker.write_bytes(b"fake")
    transcript = _Transcript()
    capture = SimpleNamespace(capture=lambda *_args, **_kwargs: None)
    components = P8RuntimeComponents(
        capture=capture,
        enrollment_connection=object(),
        database=object(),
        orchestrator=object(),
        publisher_database=object(),
        publication_config=PortalPublicationConfig(
            cohort_id=UUID(package["cohort"]["cohort_id"]),
            provider_tier=ProviderTier.MASSIVE_ADVANCED,
            owner_id=UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
            owner_epoch=1,
            dispatch_authorized=False,
        ),
        publication_batch=lambda *_args: None,
        publication_observation=lambda *_args: {},
    )

    port = build_advanced_options_p8_runtime(
        package=package,
        package_path=package_path,
        repository_root=root,
        components_factory=lambda **_kwargs: components,
        docker_executable=docker.resolve(),
        environment={
            "REALTIME_V2_BACKEND_IMAGE": (
                "backend@sha256:" + "b" * 64
            ),
            "REALTIME_V2_DOCKER_SECRET_DIR": str(secrets),
        },
        command_runner=transcript,
    )

    assert port._port._publication_config.dispatch_authorized is False
    assert isinstance(
        port._port._resident_launcher,
        P8HeartbeatResidentLauncher,
    )
    assert transcript.calls == []
    assert not (
        root
        / "backend"
        / ".realtime-canary"
        / "p8.execution-bundle.json"
    ).exists()


def test_default_factory_defers_database_and_provider_components(
    tmp_path,
    monkeypatch,
):
    from realtime import advanced_options_p8_production as production

    root = tmp_path / "repo"
    (root / "backend" / ".realtime-canary").mkdir(parents=True)
    (root / "docker-compose.realtime-v2.yml").write_text(
        "services: {}\n",
        encoding="utf-8",
    )
    package = _package()
    package["cleanup"] = {
        "lock_path": "backend/.realtime-canary/p8.lock",
    }
    package_path = root / "backend" / ".realtime-canary" / "package.json"
    package_path.write_text(json.dumps(package), encoding="utf-8")
    secrets = root / "secrets"
    secrets.mkdir()
    (secrets / "realtime_v2_app_dsn").write_text(
        "fixture",
        encoding="utf-8",
    )
    (secrets / "realtime_v2_provider_key").write_text(
        "fixture",
        encoding="utf-8",
    )
    docker = tmp_path / "docker.exe"
    docker.write_bytes(b"fake")
    monkeypatch.setattr(
        production,
        "build_advanced_options_p8_production_components",
        lambda **_kwargs: pytest.fail(
            "factory construction opened production components"
        ),
    )

    port = build_advanced_options_p8_runtime(
        package=package,
        package_path=package_path,
        repository_root=root,
        docker_executable=docker.resolve(),
        environment={
            "REALTIME_V2_BACKEND_IMAGE": (
                "backend@sha256:" + "c" * 64
            ),
            "REALTIME_V2_DOCKER_SECRET_DIR": str(secrets),
        },
        command_runner=_Transcript(),
    )

    assert port._closed is False
    port.close()
    assert port._closed is True


def test_production_live_state_uses_the_current_selection_capture():
    from realtime import advanced_options_p8_production as production

    class Cursor:
        def execute(self, *_args, **_kwargs):
            return None

        def fetchall(self):
            return []

    class Transaction:
        def __enter__(self):
            return SimpleNamespace(cursor=Cursor())

        def __exit__(self, *_args):
            return None

    class Provider:
        def transaction(self, *_args, **kwargs):
            assert kwargs == {
                "read_only": True,
                "dict_cursor": True,
                "isolation_level": "REPEATABLE READ",
            }
            return Transaction()

    capture = SimpleNamespace(
        selection=SimpleNamespace(valid_until=STOP),
    )
    live = object.__new__(production._P8ProductionCapture)
    live._provider = Provider()
    live._package = _package()
    live.underlying_price_binding = SimpleNamespace(
        valid_until=STOP,
    )

    assert live._live_state(START, capture) == (
        [],
        [],
        [],
        [],
        [],
        [],
    )


def test_market_state_retries_only_failed_logical_shard(
    monkeypatch,
    tmp_path,
):
    """V3-1 (Nov 11): only the failed logical shard is retried on the V3 loop (shared read, housekeeping on timers).
    G102 C9 (Nov 28): the V3 loop is the only one; this ran on both loops with the same outcome before."""
    cohort_id = UUID("11111111-1111-1111-1111-111111111111")
    generation = UUID("22222222-2222-2222-2222-222222222222")
    owner_id = UUID("33333333-3333-3333-3333-333333333333")
    selection_id = UUID("44444444-4444-4444-4444-444444444444")
    shard_map = MaterializerShardMap(
        "test-isolated-market-state-v1",
        2,
        ((101, 0), (202, 1)),
    )
    registration = SimpleNamespace(
        journal_generation=generation,
        normalized_committed_offset=1,
        status="DRAINING",
    )
    source = SimpleNamespace(
        registration=registration,
        path=tmp_path / "options.sqlite",
        read_normalized_after=lambda *_args, **_kwargs: (),
    )
    binding = SimpleNamespace(
        enrollment=SimpleNamespace(
            control_plane=SimpleNamespace(
                cohort_id=cohort_id,
                source_flow=SimpleNamespace(
                    journal_generation=generation,
                ),
            ),
        ),
    )
    selection_plan = SimpleNamespace(
        generation_id=selection_id,
        admission_profile_version="test-no-router",
    )
    layout = roles_module._C6ShardLayout(
        shard_map,
        (
            SimpleNamespace(shard_id=UUID(
                "55555555-5555-5555-5555-555555555555"
            )),
            SimpleNamespace(shard_id=UUID(
                "66666666-6666-6666-6666-666666666666"
            )),
        ),
    )

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    class Leases:
        released = []

        def __init__(self, _provider):
            pass

        def acquire(self, *_args, **_kwargs):
            return 1

        def renew(self, *_args, **_kwargs):
            return True

        def release(self, resource, _owner_id, _owner_epoch):
            self.released.append(resource)

    class Consumer:
        def __init__(self, *args, owned_shard_ids, **kwargs):
            self.shard_id = owned_shard_ids[0]
            self.committed_offset = 0
            self.states = ({
                "shard_id": self.shard_id,
                "committed_offset": 0,
            },)

        def plan_slice(self, *, maximum_records, **shared):
            assert maximum_records == 10_000
            # The V3 loop hands over the shared read.
            assert "records" in shared
            record_count = int(self.committed_offset == 0)
            return SimpleNamespace(
                record_count=record_count,
                states=(SimpleNamespace(shard_id=self.shard_id),),
                checkpoints=(SimpleNamespace(committed_offset=1),),
                dirty_instrument_ids=(frozenset(),),
                shard_map=shard_map,
                state_sha256=f"state-{self.shard_id}",
            )

        def commit_slice(self, _planned):
            self.committed_offset = 1
            self.states = ({
                "shard_id": self.shard_id,
                "committed_offset": 1,
            },)

    attempts = {0: 0, 1: 0}
    failures = []
    progress = []
    monotonic = [0.0]

    def persist_slice(*_args, planned, **_kwargs):
        shard_id = planned.states[0].shard_id
        attempts[shard_id] += 1
        if shard_id == 0 and attempts[shard_id] == 1:
            raise RuntimeError("injected shard zero persistence failure")

    def next_monotonic():
        monotonic[0] += 2.0
        return monotonic[0]

    monkeypatch.setattr(
        roles_module,
        "_lease",
        lambda *_args, **_kwargs: (owner_id, 1),
    )
    monkeypatch.setattr(
        roles_module,
        "_wait_registration",
        lambda *_args, **_kwargs: registration,
    )
    # The R67 late start is permanent on the V3 loop since r189: an empty journal (no late point, no first-frame start)
    # skips no window, so the V3 loop keeps the P8 loop's outcome.
    monkeypatch.setattr(roles_module, "options_late_start_point", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        roles_module,
        "_registration",
        lambda *_args, **_kwargs: registration,
    )
    monkeypatch.setattr(
        roles_module,
        "_journal_root",
        lambda *_args, **_kwargs: tmp_path,
    )
    monkeypatch.setattr(
        roles_module,
        "AdvancedOptionsJournalSource",
        lambda **_kwargs: source,
    )
    monkeypatch.setattr(
        roles_module,
        "_selection_plan",
        lambda *_args, **_kwargs: selection_plan,
    )
    monkeypatch.setattr(
        roles_module,
        "_shard_layout",
        lambda *_args, **_kwargs: layout,
    )
    monkeypatch.setattr(
        roles_module,
        "AdvancedOptionsPostgresLeasePort",
        Leases,
    )
    monkeypatch.setattr(
        roles_module,
        "load_advanced_options_market_state_cursor",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        roles_module,
        "load_advanced_options_detector_routing_state_cursor",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        roles_module,
        "AdvancedOptionsMarketStateConsumer",
        Consumer,
    )
    monkeypatch.setattr(
        roles_module,
        "persist_advanced_options_market_state_slice_cursor",
        persist_slice,
    )
    monkeypatch.setattr(
        roles_module,
        "persist_c6_shard_state_cursor",
        lambda *_args, **kwargs: failures.append(kwargs),
    )
    monkeypatch.setattr(
        roles_module,
        "persist_c6_consumer_state_cursor",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        roles_module,
        "_persist_c6_market_progress_cursor",
        lambda *_args, **kwargs: progress.append(
            kwargs["planned"].states[0].shard_id
        ),
    )
    monkeypatch.setattr(
        roles_module,
        "_snapshot_v3_resident_windows",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        roles_module,
        "_record_v3_resident_completion",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        roles_module,
        "RawJournalReader",
        lambda *_args, **_kwargs: object(),
    )

    class KeptOpenReader:
        def __init__(self, *_args, **_kwargs):
            pass

        def close(self):
            pass

    monkeypatch.setattr(roles_module, "PersistentRawJournalReader", KeptOpenReader)
    monkeypatch.setattr(
        roles_module.time,
        "monotonic",
        next_monotonic,
    )

    report = roles_module._run_market_state(
        package={},
        bundle={"orchestration": {"catalog_version": "test"}},
        binding=binding,
        provider=Provider(),
        environment={},
        stop_event=threading.Event(),
        session_state=object(),
    )

    assert report["normalized_end_offset"] == 1
    assert attempts == {0: 2, 1: 1}
    assert failures[0]["shard_id"] == layout.persistent_shards[
        0
    ].shard_id
    assert progress[:2] == [1, 0]
