"""P0-4 gate (fix session Nov 28): the Nov 27 E:15:25 "native input replay diverged from frozen PLAN", reproduced on a
throwaway PostgreSQL with the real native loader, and REALTIME_V3_NATIVE_REPLAY_PIN OFF / RECORD / ON.

The race, as on Nov 27: the Equity window E:15:15 was lost, so its 5m bar (here: the bar ending at the Equity cutoff
- 10 min, the oldest of O3's / OS2's three) is missing when the Options window's PLAN reads its native inputs. The
missed-window sweep requeues it stamped with the sweeping Equity window's checked_at (before the Equity receipt's
known_by) and the finalizer commits it after the PLAN read: the replay of the frozen PLAN sees it.

- OFF (today): the replay raises exactly "native input replay diverged from frozen PLAN".
- RECORD: the same raise, plus one NATIVE_REPLAY_PIN_RECORD line naming the lanes and the ticker.
- ON: the replay reads the PLAN's rows by key: READY with the PLAN's input identity, load() returns the PLAN's bundle.
- Parity: with no concurrent write, OFF / RECORD / ON give byte-identical PLAN and replay results (preflight, input and
  membership digests, evidence, bundle), with the context complete and with it incomplete.

Fixture note: the shared owp4d / owp4c fixture seeds the stream session's event_time_watermark 80 ms before the
rolling producer's known_at, which the rolling check refuses since (SOURCE_WATERMARK_OR_CLOCK_MISMATCH; the owp4d test
fails on it at r194). This test sets it to known_at after seeding; nothing else of the fixture is changed.
"""
from __future__ import annotations

import json
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from option_flow_support import advanced_policy
from options.calendar import OptionExchangeCalendar
from realtime.advanced_equity_preparation import EquityPreparationFetchRequest, EquityPreparationLimits
from realtime.advanced_options_control_plane import persist_advanced_options_enrollment_cursor
from realtime.advanced_options_equity_input import initial_advanced_options_equity_context_requirements
from realtime.advanced_options_native_loader import (
    NativeInputPlanStatus,
    PostgresAdvancedOptionsNativeInputLoader,
    build_advanced_options_native_input_plan,
    freeze_advanced_options_native_input_plan,
)
from realtime.advanced_options_native_replay_pin import (
    NATIVE_REPLAY_DIVERGED_MESSAGE,
    NATIVE_REPLAY_PIN_RECORD_EVENT,
    NATIVE_REPLAY_PIN_SETTING,
)
from realtime.advanced_options_producers import build_advanced_options_producer_plan
from realtime.advanced_options_reference_producer import (
    PostgresAdvancedOptionsReferenceProducer,
    build_advanced_options_reference_producer_plan,
)
from realtime.advanced_options_rolling_producer import (
    PostgresAdvancedOptionsRollingProducer,
    build_advanced_options_rolling_producer_plan,
)
from realtime.database_access_v2 import API_ROLE, APP_ROLE, V2AccessConfig, V2ConnectionProvider
from realtime.equity_interval_derivation import derive_realtime_interval_facts
from realtime.migrations import SECURITY_MODE_HARDENED
from realtime.option_source_flow import (
    build_option_source_flow_identity,
    persist_option_contract_scope_cursor,
    persist_option_flow_policy_cursor,
    persist_option_source_flow_cursor,
)
from realtime.security_v2 import build_role_names_v2, drop_disposable_roles_v2, harden_database_v2
from tests.realtime.test_advanced_equity_bootstrap_v2_db import _insert_as_of_fact
from tests.realtime.test_advanced_equity_preparation import _claim
from tests.realtime.test_advanced_equity_preparation_v2_db import _fact
from tests.realtime.test_advanced_options_native_loader_v2_db import _digest, _seed_native_equity_inputs
from tests.realtime.test_advanced_options_producers import _clocks, _discovery_scope, _limits
from tests.realtime.test_advanced_options_reference_producer_v2_db import _contract_scope, _seed_reference_inputs
from tests.realtime.test_advanced_options_rolling_producer_v2_db import _seed_rolling_inputs
from tests.realtime.test_equity_validation_history import _security
from tests.realtime.test_option_slot_sets_v2_db import _owp4_enrollment, _role_cursor, cursor
from tests.realtime.v2_database import _connect, _settings, disposable_v2_database, requires_v2_database

pytestmark = requires_v2_database

_CURRENT_COLUMNS = (
    "cohort_id,provider_tier,instrument_id,interval,bar_start,session_scope,"
    "adjustment_basis,source_kind,bar_revision_id,bar_end,observed_at,updated_at"
)


def _setup(database_pool, roles):
    """The owp4d fixture up to the native PLAN (see the module note for the one watermark change)."""
    flow_policy = advanced_policy()
    enrollment = _owp4_enrollment(
        database_pool,
        flow_policy_sha256=flow_policy.sha256,
        security_free_float=Decimal("1000000000"),
        provider_request_ceiling=2,
        provider_decoded_byte_ceiling=100_000_000,
    )
    scope = _contract_scope(enrollment, flow_policy)
    control = enrollment.control_plane
    reference_plan = build_advanced_options_reference_producer_plan(
        enrollment=enrollment, contract_scope=scope, reference_generation=1, known_at=control.planned_at,
        valid_until=control.expires_at, discovery_scheduled_cycle=control.planned_at,
        prior_oi_session=control.session_date - timedelta(days=1), model_version="black-scholes-merton-v1",
    )
    source_flow = build_option_source_flow_identity(
        journal_generation=control.source_flow.journal_generation,
        stream_session_ids=control.source_flow.stream_session_ids,
        condition_semantics_sha256=control.pins.condition_semantics_sha256,
        flow_policy_sha256=_digest("flow-engine"),
        advanced_flow_policy_sha256=flow_policy.sha256,
        contract_scope_sha256=scope.sha256,
    )
    with cursor(database_pool) as database_cursor:
        persist_advanced_options_enrollment_cursor(database_cursor, enrollment)
        persist_option_flow_policy_cursor(database_cursor, flow_policy)
        persist_option_contract_scope_cursor(database_cursor, scope)
        persist_option_source_flow_cursor(
            database_cursor, source_flow, source_cohort_id=control.cohort_id, contract_scope=scope,
        )
        _seed_reference_inputs(database_cursor, enrollment, reference_plan)
    connection_value = database_pool.getconn()
    try:
        created, security_audit = harden_database_v2(connection_value, roles)
        assert len(created) == 3
        assert all(status.startswith("PASS") for _, status in security_audit)
    finally:
        database_pool.putconn(connection_value)
    provider = V2ConnectionProvider(
        {APP_ROLE: database_pool, API_ROLE: database_pool},
        V2AccessConfig(security_mode=SECURITY_MODE_HARDENED, role_prefix=roles.prefix, allow_disposable=True),
    )
    provider.verify()
    reference = PostgresAdvancedOptionsReferenceProducer(provider, reference_plan, retry_initial_seconds=0).produce()
    owner_epoch, committed_offset, shard_map_sha256 = 3, 11, _digest("shard-map")
    with _role_cursor(database_pool, roles.name("admin")) as database_cursor:
        _seed_rolling_inputs(
            database_cursor, enrollment, source_flow, owner_epoch=owner_epoch, committed_offset=committed_offset,
            shard_map_sha256=shard_map_sha256, known_at=control.planned_at,
        )
        database_cursor.execute(
            "UPDATE rt.stream_sessions SET event_time_watermark=%s WHERE session_id=%s",
            (control.planned_at, str(source_flow.stream_session_ids[0])),
        )
    rolling_plan = build_advanced_options_rolling_producer_plan(
        enrollment=enrollment, contract_scope=scope, reference_state=reference, source_flow=source_flow,
        owner_epoch=owner_epoch, market_state_committed_offset=committed_offset,
        flow_committed_offset=committed_offset, market_state_shard_ids=(0,), flow_shard_ids=(0,),
        market_state_shard_map_sha256=shard_map_sha256, flow_shard_map_sha256=shard_map_sha256,
        known_at=control.planned_at, valid_until=control.expires_at,
    )
    rolling = PostgresAdvancedOptionsRollingProducer(provider, rolling_plan, retry_initial_seconds=0).produce()
    cutoff = control.receipts.options_input_ready.spec.cutoff
    equity_cutoff = cutoff - timedelta(minutes=2)
    history_cohort_id, retained_history_cohort_id = uuid4(), uuid4()
    with _role_cursor(database_pool, roles.name("admin")) as database_cursor:
        database_cursor.execute(
            "INSERT INTO rt.cohorts (cohort_id,cohort_sha256,manifest_id,configuration_sha256,model_bundle_sha256,"
            "valuation_sha256,effective_at,mode) SELECT %s,%s,manifest_id,configuration_sha256,"
            "model_bundle_sha256,valuation_sha256,effective_at,mode FROM rt.cohorts WHERE cohort_id=%s",
            (str(history_cohort_id), _digest("history-cohort"), str(enrollment.equity_plan.cohort_id)),
        )
        database_cursor.execute(
            "INSERT INTO rt.cohorts (cohort_id,cohort_sha256,manifest_id,configuration_sha256,model_bundle_sha256,"
            "valuation_sha256,effective_at,mode) SELECT %s,%s,manifest_id,configuration_sha256,model_bundle_sha256,"
            "valuation_sha256,effective_at,mode FROM rt.cohorts WHERE cohort_id=%s",
            (str(retained_history_cohort_id), _digest("retained-history-cohort"), str(history_cohort_id)),
        )
        calendar = OptionExchangeCalendar("XNYS")
        sessions = calendar.trailing_sessions_before(equity_cutoff.date(), 15)
        database_cursor.execute(
            "INSERT INTO rt.cohort_history_bindings (target_cohort_id,source_cohort_id,"
            "source_provider_tier,history_before,source_manifest_sha256,"
            "authorization_reference,binding_sha256,created_at) "
            "SELECT %s,%s,'MASSIVE_ADVANCED',%s,manifest.manifest_sha256,"
            "'NATIVE-MIXED-HISTORY-TEST',%s,%s FROM rt.cohorts AS cohort "
            "JOIN rt.subscription_manifests AS manifest USING(manifest_id) WHERE cohort.cohort_id=%s",
            (
                str(history_cohort_id), str(retained_history_cohort_id), calendar.session_open(sessions[-5]),
                _digest("mixed-history-binding"), equity_cutoff, str(retained_history_cohort_id),
            ),
        )
        security_id = dict(enrollment.equity_plan.security_ids)["SPY"]
        database_cursor.execute("SELECT instrument_id FROM rt.instruments WHERE security_id=%s", (str(security_id),))
        instrument_id = database_cursor.fetchone()[0]
        for index, session in enumerate(sessions):
            source_cohort = retained_history_cohort_id if index < 10 else history_cohort_id
            database_cursor.execute("SELECT rt.ensure_partitions('rt.bar_revisions',%s)", (session,))
            request = EquityPreparationFetchRequest(
                _claim(ticker="SPY", security_id=security_id, instrument_id=instrument_id,
                       source_cohort_id=source_cohort),
                equity_cutoff, EquityPreparationLimits(),
            )
            opened, closed = calendar.session_open(session), calendar.session_close(session)
            sources = []
            start = opened
            while start < closed:
                fact = _fact(request, interval="5m", start=start, end=min(start + timedelta(minutes=5), closed),
                             adjusted=False, index=len(sources))
                fact = replace(fact, revision=replace(fact.revision, session_date=session))
                sources.append(fact)
                _insert_as_of_fact(database_cursor, fact, equity_cutoff)
                start += timedelta(minutes=5)
            daily = derive_realtime_interval_facts(
                replace(_security("SPY"), security_id=security_id), tuple(sources), target_interval="1d",
                observed_at=equity_cutoff, ingestion_segment_id=uuid4(),
            )
            assert len(daily) == 1
            _insert_as_of_fact(database_cursor, daily[0], equity_cutoff)
        equity_receipt_id, equity_window_id, equity_receipt = _seed_native_equity_inputs(
            database_cursor, enrollment, source_flow, equity_cutoff=equity_cutoff,
        )
    producer_plan = build_advanced_options_producer_plan(
        control_plane=control, discovery_scope=_discovery_scope(control), provider_budget=control.provider_budget,
        clocks=_clocks(control), endpoint_response_byte_limits=_limits(),
    )
    plan = build_advanced_options_native_input_plan(
        enrollment=enrollment, producer_plan=producer_plan, reference_state=reference, rolling_state=rolling,
        source_flow=source_flow, cutoff=cutoff, equity_input_receipt_id=equity_receipt_id,
        equity_input_receipt=equity_receipt, equity_window_id=equity_window_id,
        loader_build_id="advanced-options-native-loader-v1", history_source_cohort_id=history_cohort_id,
        maximum_equity_input_age_seconds=300,
        equity_context_requirements=initial_advanced_options_equity_context_requirements(),
    )
    return provider, plan, enrollment, source_flow, equity_cutoff, equity_receipt


def _loader(provider, plan):
    return PostgresAdvancedOptionsNativeInputLoader(
        provider, plan, maximum_attempts=2, retry_initial_seconds=0, wait=lambda _seconds: None,
    )


def _snapshot(preflight):
    return (
        preflight.status, preflight.plan_id, preflight.preflight_sha256, preflight.input_sha256,
        preflight.executor_membership_sha256, preflight.evidence, preflight.bundle,
    )


def _held_head(database_pool, roles, enrollment, bar_end):
    """Remove the current head of the 5m bar ending at `bar_end` (the lost window's bar is not there yet)."""
    with _role_cursor(database_pool, roles.name("admin")) as database_cursor:
        database_cursor.execute(
            "SELECT " + _CURRENT_COLUMNS + " FROM rt.bar_current WHERE cohort_id=%s AND interval='5m' AND bar_end=%s",
            (str(enrollment.equity_plan.cohort_id), bar_end),
        )
        head = database_cursor.fetchone()
        assert head is not None
        database_cursor.execute(
            "DELETE FROM rt.bar_current WHERE cohort_id=%s AND bar_revision_id=%s",
            (str(enrollment.equity_plan.cohort_id), str(head[8])),
        )
    return head


def _requeued_bar(database_pool, roles, enrollment, source_flow, head, *, observed_at, source_offset):
    """The sweep's requeued bar: a new revision of the same key stamped with the sweeping Equity window's checked_at
    (before the receipt's known_by), written now (created_at = the write's clock), and made the current head."""
    revision_id = uuid4()
    security_id = dict(enrollment.equity_plan.security_ids)["SPY"]
    instrument_id, bar_start, bar_end = head[2], head[4], head[9]
    with _role_cursor(database_pool, roles.name("admin")) as database_cursor:
        database_cursor.execute(
            "INSERT INTO rt.bar_catalog (bar_revision_id,cohort_id,provider_tier,instrument_id,interval,bar_start,"
            "bar_end,observed_at,session_date) VALUES (%s,%s,'MASSIVE_ADVANCED',%s,'5m',%s,%s,%s,%s)",
            (str(revision_id), str(enrollment.equity_plan.cohort_id), instrument_id, bar_start, bar_end,
             observed_at, bar_end.date()),
        )
        close = Decimal("501.25")
        database_cursor.execute(
            "INSERT INTO rt.bar_revisions (bar_revision_id,cohort_id,provider_tier,security_id,instrument_id,ticker,"
            "interval,session_date,session_scope,adjustment_basis,bar_start,bar_end,open_price,high_price,low_price,"
            "close_price,volume,vwap,transaction_count,source_kind,availability_mode,is_final,observed_at,"
            "replay_available_at,journal_generation,stream_session_id,source_offset,payload_sha256) VALUES ("
            "%s,%s,'MASSIVE_ADVANCED',%s,%s,'SPY','5m',%s,'RTH','RAW_UNADJUSTED',%s,%s,%s,%s,%s,%s,1000000,%s,100,"
            "'REALTIME_STREAM','LIVE_OBSERVED',true,%s,%s,%s,%s,%s,%s)",
            (str(revision_id), str(enrollment.equity_plan.cohort_id), str(security_id), instrument_id,
             bar_end.date(), bar_start, bar_end, close, close + 1, close - 1, close, close, observed_at,
             observed_at, str(source_flow.journal_generation), str(source_flow.stream_session_ids[0]),
             source_offset, _digest(("requeued", source_offset))),
        )
        database_cursor.execute(
            "INSERT INTO rt.bar_current (" + _CURRENT_COLUMNS + ") VALUES "
            "(%s,'MASSIVE_ADVANCED',%s,'5m',%s,'RTH','RAW_UNADJUSTED','REALTIME_STREAM',%s,%s,%s,%s)",
            (str(enrollment.equity_plan.cohort_id), instrument_id, bar_start, str(revision_id), bar_end,
             observed_at, observed_at),
        )
        return str(revision_id)


def _drop_head(database_pool, roles, enrollment, bar_end):
    with _role_cursor(database_pool, roles.name("admin")) as database_cursor:
        database_cursor.execute(
            "DELETE FROM rt.bar_current WHERE cohort_id=%s AND interval='5m' AND bar_end=%s",
            (str(enrollment.equity_plan.cohort_id), bar_end),
        )


def _record_lines(captured):
    prefix = NATIVE_REPLAY_PIN_RECORD_EVENT + " "
    return [json.loads(line[len(prefix):]) for line in captured.out.splitlines() if line.startswith(prefix)]


def test_p04_requeued_bar_between_plan_and_replay(monkeypatch, capsys):
    suffix = uuid4().hex[:8]
    database = f"test_realtime_v2_p04_{suffix}"
    roles = build_role_names_v2(f"test_rt_p04_{suffix}")
    report = {}
    try:
        with disposable_v2_database(database) as database_pool:
            provider, plan, enrollment, source_flow, equity_cutoff, equity_receipt = _setup(database_pool, roles)
            lost_bar_end = equity_cutoff - timedelta(minutes=10)

            # --- parity, no concurrent write: complete context, then the lost bar's head absent ---
            for state in ("complete", "incomplete"):
                if state == "incomplete":
                    held = _held_head(database_pool, roles, enrollment, lost_bar_end)
                outcomes = {}
                for mode in ("OFF", "RECORD", "ON"):
                    if mode == "OFF":
                        monkeypatch.delenv(NATIVE_REPLAY_PIN_SETTING, raising=False)
                    else:
                        monkeypatch.setenv(NATIVE_REPLAY_PIN_SETTING, mode)
                    capsys.readouterr()
                    first = _loader(provider, plan).preflight()
                    assert first.status is NativeInputPlanStatus.READY
                    frozen = freeze_advanced_options_native_input_plan(plan, first)
                    assert (frozen.equity_context_pin is None) == (mode == "OFF")
                    replay = _loader(provider, frozen).preflight()
                    loaded = _loader(provider, frozen).load()
                    assert _record_lines(capsys.readouterr()) == []
                    outcomes[mode] = (_snapshot(first), frozen.plan_id, frozen.plan_sha256, _snapshot(replay), loaded)
                assert outcomes["OFF"] == outcomes["RECORD"] == outcomes["ON"], state
                o3 = outcomes["OFF"][0][-1].o3.blocked_reason_codes
                assert ("O3_SPY_E_CONTEXT_INCOMPLETE" in o3) == (state == "incomplete")
                report[state] = {
                    "plan_input_sha256": outcomes["OFF"][0][3], "frozen_plan_sha256": outcomes["OFF"][2],
                    "replay_preflight_sha256": outcomes["OFF"][3][2], "o3_blocked": list(o3),
                    "os2_blocked": list(outcomes["OFF"][0][-1].os2.blocked_reason_codes),
                }

            # --- the race: PLAN without the lost bar, the requeued bar committed, then the replay ---
            # observed_at = the sweeping Equity window's checked_at, before the receipt's known_by (cutoff + 1 s).
            stamped = equity_cutoff + timedelta(milliseconds=500)
            assert stamped <= equity_receipt.known_by
            for offset, mode in ((101, "OFF"), (102, "RECORD"), (103, "ON")):
                if mode == "OFF":
                    monkeypatch.delenv(NATIVE_REPLAY_PIN_SETTING, raising=False)
                else:
                    monkeypatch.setenv(NATIVE_REPLAY_PIN_SETTING, mode)
                capsys.readouterr()
                first = _loader(provider, plan).preflight()
                assert first.status is NativeInputPlanStatus.READY
                assert "O3_SPY_E_CONTEXT_INCOMPLETE" in first.bundle.o3.blocked_reason_codes
                frozen = freeze_advanced_options_native_input_plan(plan, first)
                requeued = _requeued_bar(
                    database_pool, roles, enrollment, source_flow, held, observed_at=stamped, source_offset=offset,
                )
                outcome = {"requeued_revision": requeued, "plan_input_sha256": first.input_sha256}
                if mode in ("OFF", "RECORD"):
                    with pytest.raises(ValueError) as raised:
                        _loader(provider, frozen).preflight()
                    assert type(raised.value) is ValueError
                    assert str(raised.value) == NATIVE_REPLAY_DIVERGED_MESSAGE
                    outcome["replay"] = f"{type(raised.value).__name__}: {raised.value}"
                    lines = _record_lines(capsys.readouterr())
                    if mode == "OFF":
                        assert lines == []
                    else:
                        assert len(lines) == 1
                        line = lines[0]
                        assert line["tickers"] == ["SPY"] and line["lanes"] == ["O3", "OS2"]
                        assert line["differing_keys"] == 2 and line["on_would"] == "REPLAY_READS_THE_PLAN_ROWS"
                        added = [row for difference in line["differences"] for row in difference["replay_added"]]
                        assert {row["bar_revision_id"] for row in added} == {requeued}
                        outcome["record_line"] = {key: line[key] for key in ("lanes", "tickers", "differing_keys")}
                else:
                    replay = _loader(provider, frozen).preflight()
                    loaded = _loader(provider, frozen).load()
                    assert replay.status is NativeInputPlanStatus.READY
                    assert replay.input_sha256 == frozen.expected_input_sha256 == first.input_sha256
                    assert _snapshot(replay)[3:6] == _snapshot(first)[3:6]
                    # A bundle names its PLAN: the replay's is the frozen PLAN, the first read's the candidate.
                    assert replace(replay.bundle, plan_id=first.plan_id) == first.bundle
                    assert replace(loaded, plan_id=first.plan_id) == first.bundle
                    assert "O3_SPY_E_CONTEXT_INCOMPLETE" in replay.bundle.o3.blocked_reason_codes
                    assert _record_lines(capsys.readouterr()) == []
                    outcome["replay"] = "READY, input identity = PLAN"
                    # The next window (a new PLAN) reads the requeued bar normally.
                    following = _loader(provider, plan).preflight()
                    assert "O3_SPY_E_CONTEXT_INCOMPLETE" not in following.bundle.o3.blocked_reason_codes
                    outcome["next_plan_o3_blocked"] = list(following.bundle.o3.blocked_reason_codes)
                report[mode] = outcome
                _drop_head(database_pool, roles, enrollment, lost_bar_end)
    finally:
        with closing(_connect(_settings(), "postgres")) as connection_value:
            connection_value.autocommit = True
            drop_disposable_roles_v2(connection_value, roles)
    with capsys.disabled():
        print("\nP04_GATE " + json.dumps(report, sort_keys=True, default=str))
