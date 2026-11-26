"""Post-E late-canary stages_v4 assembly for the P8 WINDOW Docker role."""
from __future__ import annotations

import json
import sys
import logging
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

from options.config import load_valuation_policy
from options.calendar import OptionExchangeCalendar

from .advanced_options_input import (
    AdvancedOptionsInputDependencyStatus,
    build_advanced_options_input_ready_plan,
    freeze_advanced_options_input_ready_plan,
)
from .advanced_options_equity_input import (
    initial_advanced_options_equity_context_requirements,
)
from .advanced_options_cycle import AdvancedOptionsDatasetFlowIdentity
from .advanced_options_alert_context import record_options_alert_context  # G106 alert context (Nov 18)
from .fault_journal import emit_fault
from .advanced_options_loaders import (
    build_canonical_advanced_options_runtime_binding,
)
from .advanced_options_runtime import (
    build_advanced_options_v3_runtime_composition,
)
from .advanced_options_mark_producer import (
    MarksAtCutoffMode,
    PostgresAdvancedOptionsMarkProducer,
    build_advanced_options_mark_producer_plan,
    compare_cutoff_marks,
    freeze_advanced_options_mark_producer_plan,
    marks_at_cutoff_mode,
)
from .advanced_options_cutoff_quotes import (
    MARKS_JOURNAL_UNAVAILABLE,
    CutoffQuotesUnavailable,
    read_cutoff_quotes,
)
from .advanced_options_package_evidence import (
    PACKAGE_MARK_UNAVAILABLE,
    AdvancedOptionsThresholdEvidence,
    PackageEvidenceRejected,
    build_flow_observation,
    build_flow_package_evidence,
    build_flow_package_evidence_batch,
    is_os_participation_evaluation,
    os_participation_evidence_contracts,
)
from .advanced_options_slim_evidence import (  # G102 R109 (Nov 21)
    build_slim_flow_package_evidence,
    slim_rejected_evidence_enabled,
    takes_slim_evidence,
)
from .advanced_options_native_loader import (
    AdvancedOptionsNativePreflightBlocked,
    NativeInputPlanStatus,
    PostgresAdvancedOptionsNativeInputLoader,
    build_advanced_options_native_input_plan,
    freeze_advanced_options_native_input_plan,
)
from .advanced_options_postgres import (
    AdvancedOptionsPostgresRuntimeScope,
    PostgresAdvancedOptionsCanonicalRuntimePort,
)
from .advanced_options_producers import (
    DISCOVERY_ENDPOINT,
    OPEN_INTEREST_ENDPOINT,
    REPAIR_ENDPOINT,
    AdvancedOptionsReferenceClocks,
    build_advanced_options_producer_plan,
)
from .advanced_options_reference_producer import (
    PostgresAdvancedOptionsReferenceProducer,
    build_advanced_options_reference_producer_plan,
)
from .advanced_options_rolling_producer import (
    PostgresAdvancedOptionsRollingProducer,
    build_advanced_options_rolling_producer_plan,
)
from .advanced_options_f0dte import is_f0dte_payload, run_f0dte_window  # G106 D5 F0DTE
from .advanced_options_vterm import record_vterm  # G106 D11 V-TERM (Nov 18 night)
from .advanced_options_gsqueeze import record_gsqueeze  # G106 G-SQUEEZE (Nov 23)
from .advanced_options_sweep_cluster import record_sweep_clusters  # G106 F-SWEEP (D3) / F-BLOCK (D4) (Nov 23)
from .advanced_options_o1dv_mark_tolerance import (  # G106 AL2 follow-up (Nov 19)
    o1dv_mark_tolerance_mode,
    publish_o1dv_window_quotes,
)
from .advanced_options_window_snapshot import window_input_reads  # G102 R93 (Nov 18 night)
from .advanced_options_underlying_degrade import report_window_degraded  # G102 R106 degrade (Nov 22)
from .advanced_options_o3_inputs import o3_inputs_enabled
from .advanced_options_o3_producer import produce_o3_inputs
from .advanced_options_service import OPTIONS_V3_STAGE_ORDER
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE
from .option_discovery_scope import RealtimeOptionDiscoveryScope
from .option_flow.records import FlowEvent
from .option_flow.volume import BaselineKind, COMPLETE_BASELINES
from .materialization import MaterializedQuote
from .option_portal_adapter import materialize_realtime_option_package_mark
from .options_v2_runtime import OptionsPreSessionStageBinding
from .orchestration_repository import (
    CycleReceiptSpec,
    PostgresOrchestrationRepository,
)
from .preflight import ProviderTier
from .stage_graph import (
    STAGES_V4,
    STAGE_CATALOG_VERSION_V4,
    STAGE_CATALOG_VERSION_V5,
)
from .stage_orchestrator import StageOrchestrator
from .stage_runners_options import (
    OptionsAcquireResult,
    OptionsAdmissionResult,
    _engine_config,
)
from .stage_runners_v2 import (
    build_advanced_options_non_serving_runners,
)


UTC = timezone.utc
_LOGGER = logging.getLogger(__name__)

# --- G102 R90 (Nov 18 night): REALTIME_V3_WINDOW_SAFE_STOP on the window service (OFF default = today). ON:
# (1) the stop signal handler takes no lock (`run_advanced_options_v3_production.relayed_stop_handler`: today's
#     handler deadlocks when the wrapper's second SIGTERM lands inside the first one's Event.set(), the R90 root cause);
# (2) an attempt that has not claimed its window ends at the next pre-stage checkpoint once a stop is requested before
#     the session's end (the window stays PENDING for the next container, as after a blocked preflight);
# (3) a claimed window gets up to 170 s (inside the 180 s compose grace) to finish, instead of 60 s.
# Invalid value: the window service refuses to start.
WINDOW_SAFE_STOP_SETTING = "REALTIME_V3_WINDOW_SAFE_STOP"


def window_safe_stop_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """`REALTIME_V3_WINDOW_SAFE_STOP`; unset or blank is OFF. Anything but OFF or ON raises."""
    import os

    raw = (os.environ if environ is None else environ).get(WINDOW_SAFE_STOP_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{WINDOW_SAFE_STOP_SETTING} must be OFF or ON, not {raw!r}")
    return value == "ON"


# --- G102 R110 (Nov 20): REALTIME_V3_EVIDENCE_OBSERVATION_CAP on the window service (OFF default = r151, unchanged).
# Since R35 each evaluation's evidence carries every stored flow print of its own event's contract that the window read
# (the session's newest 10,000 events). Busy contracts gain prints all session, so on Nov 20 the stored evidence per
# evaluation grew from 9.7 KB (14:52) to 36 KB (17:45) at a flat O1 count, and the window's evidence build + write grew
# with it (about 29 + 33 ms to 41 + 65 ms per evaluation; attempts reached 298 s of the 300 s deadline).
# ON: that evidence keeps only the newest N prints (REALTIME_V3_EVIDENCE_OBSERVATION_CAP_COUNT, default 50), plus the
# print of the evaluation's own event and of its package's event whenever they were among the rows. Detection,
# selection, packages, marks and alerts never read this list. F0DTE evidence (one print) and OS v2 evidence (confirming
# contracts) are unchanged. Invalid value: the window service refuses to start.
EVIDENCE_OBSERVATION_CAP_SETTING = "REALTIME_V3_EVIDENCE_OBSERVATION_CAP"
EVIDENCE_OBSERVATION_CAP_COUNT_SETTING = "REALTIME_V3_EVIDENCE_OBSERVATION_CAP_COUNT"
EVIDENCE_OBSERVATION_CAP_DEFAULT_COUNT = 50


def evidence_observation_cap(environ: Mapping[str, str] | None = None) -> int | None:
    """None when `REALTIME_V3_EVIDENCE_OBSERVATION_CAP` is OFF (unset or blank); the print count when ON.
    Anything but OFF or ON, or a count that is not a whole number of at least 1, raises."""
    import os

    env = os.environ if environ is None else environ
    raw = env.get(EVIDENCE_OBSERVATION_CAP_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{EVIDENCE_OBSERVATION_CAP_SETTING} must be OFF or ON, not {raw!r}")
    raw_count = env.get(EVIDENCE_OBSERVATION_CAP_COUNT_SETTING)
    text = (raw_count or "").strip()
    if not text:
        count = EVIDENCE_OBSERVATION_CAP_DEFAULT_COUNT
    elif not text.isdigit() or int(text) < 1:
        raise ValueError(f"{EVIDENCE_OBSERVATION_CAP_COUNT_SETTING} must be a whole number of at least 1, "
                         f"not {raw_count!r}")
    else:
        count = int(text)
    return count if value == "ON" else None


def _cap_observations(rows, cap, keep_event_ids):
    """R110 ON: the newest `cap` rows (event time, then event id), plus each older row whose event is in
    `keep_event_ids`, kept in the order given (the evidence SHA is over the rows as given): a subsequence of r151's."""
    rows = tuple(rows)
    if len(rows) <= cap:
        return rows
    newest = set(sorted(range(len(rows)), key=lambda i: (rows[i].event_time, str(rows[i].event_id)))[-cap:])
    return tuple(row for i, row in enumerate(rows) if i in newest or row.event_id in keep_event_ids)
# --- end G102 R110


class AdvancedOptionsWindowStopRequested(RuntimeError):
    """A stop was requested before this attempt claimed its window: nothing claimed, nothing to finish."""

    def __init__(self, step: str) -> None:
        self.step = step
        super().__init__(f"stop requested before the window claim ({step})")


def _stop_checkpoint(stop_requested, step: str) -> None:
    if stop_requested is not None and stop_requested():
        raise AdvancedOptionsWindowStopRequested(step)
# --- end G102 R90


def _resident_owner_epoch(flow: Mapping[str, object]) -> int:
    owner_epoch = flow.get("owner_epoch")
    if type(owner_epoch) is not int or owner_epoch <= 0:
        raise RuntimeError("P8 flow resident owner epoch changed")
    return owner_epoch


def _journal_owner_epoch(flow_environment) -> int:
    try:
        owner_epoch = (
            flow_environment.options_flow_source.registration.owner_epoch
        )
    except AttributeError as error:
        raise RuntimeError("P8 journal owner epoch changed") from error
    if type(owner_epoch) is not int or owner_epoch <= 0:
        raise RuntimeError("P8 journal owner epoch changed")
    return owner_epoch


def _resident_shard_expectations(
    market: Mapping[str, object],
    flow: Mapping[str, object],
    *,
    flow_shard_count: int,
) -> tuple[tuple[int, ...], tuple[int, ...], str, str]:
    values = []
    for kind, evidence in (
        ("market-state", market),
        ("flow", flow),
    ):
        shard_ids = evidence.get("shard_ids")
        shard_map = evidence.get("shard_map_sha256")
        if (
            not isinstance(shard_ids, list)
            or not shard_ids
            or any(type(value) is not int for value in shard_ids)
            or tuple(shard_ids) != tuple(range(len(shard_ids)))
            or not isinstance(shard_map, str)
            or len(shard_map) != 64
            or any(
                character not in "0123456789abcdef"
                for character in shard_map
            )
        ):
            raise RuntimeError(
                f"P8 {kind} resident shard evidence changed"
            )
        values.append((tuple(shard_ids), shard_map))
    market_value, flow_value = values
    expected_flow_shard_ids = tuple(range(flow_shard_count))
    if flow_value[0] != expected_flow_shard_ids:
        raise RuntimeError("P8 flow resident shard layout changed")
    return (
        market_value[0],
        flow_value[0],
        market_value[1],
        flow_value[1],
    )
BUILD_ID = "advanced-options-p8-live-canary-v1"


def _equity_receipt(provider, binding, cutoff):
    source = binding.equity_input
    if (
        source.target_options_window_id != binding.window_id
        or source.equity_cutoff.date() != cutoff.date()
        or source.equity_cutoff > cutoff
        or (
            cutoff - source.equity_cutoff
        ).total_seconds() > source.maximum_age_seconds
    ):
        raise RuntimeError("P8 bound Equity input receipt is stale")
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT receipt.receipt_id::text,receipt.window_id::text,"
            "receipt.cutoff,receipt.reference_generation,"
            "receipt.universe_sha256,receipt.input_sha256,"
            "receipt.build_id FROM rt.cycle_receipts AS receipt "
            "JOIN rt.window_runs AS window_run "
            "ON window_run.window_id=receipt.window_id "
            "WHERE receipt.receipt_id=%s "
            "AND receipt.cohort_id=%s "
            "AND receipt.receipt_kind='INPUT_READY' "
            "AND receipt.cutoff=%s AND window_run.state='COMPLETE'",
            (
                str(source.equity_receipt_id),
                str(source.source_cohort_id),
                source.equity_cutoff,
            ),
        )
        row = unit.cursor.fetchone()
    if (
        row is None
        or UUID(str(row[0])) != source.equity_receipt_id
        or UUID(str(row[1])) != source.equity_window_id
        or row[2] != source.equity_cutoff
        or int(row[3]) != source.reference_generation
        or str(row[4]) != source.universe_sha256
        or str(row[5]) != source.input_sha256
        or str(row[6]) != source.build_id
    ):
        raise RuntimeError(
            "P8 canonical Equity INPUT_READY receipt is unavailable"
        )
    return (
        UUID(str(row[0])),
        UUID(str(row[1])),
        CycleReceiptSpec(
            "INPUT_READY",
            row[2],
            int(row[3]),
            str(row[4]),
            str(row[5]),
            str(row[6]),
        ),
    )


def _flow_event(row, profile):
    return FlowEvent(
        event_id=UUID(str(row["event_id"])),
        event_time=row["event_time"],
        cohort_id=UUID(str(row["cohort_id"])),
        session_date=row["session_date"],
        provider_tier=str(row["provider_tier"]),
        contract_ticker=str(row["contract_ticker"]),
        underlyer=str(row["underlyer"]),
        source_seq=int(row["source_seq"]),
        exchange_id=row["exchange_id"],
        price=row["price"],
        size=int(row["size"]),
        multiplier=int(row["multiplier"]),
        premium=row["premium"],
        conditions=tuple(row["conditions"]),
        condition_semantics_version=str(
            row["condition_semantics_version"]
        ),
        trade_treatment=str(row["trade_treatment"]),
        is_multi_leg=bool(row["is_multi_leg"]),
        side_class=str(row["side_class"]),
        side_confidence=str(row["side_confidence"]),
        quote_bid=row["quote_bid"],
        quote_ask=row["quote_ask"],
        quote_bid_size=row["quote_bid_size"],
        quote_ask_size=row["quote_ask_size"],
        quote_time=row["quote_time"],
        quote_seq=row["quote_seq"],
        cumulative_volume_before=row["cumulative_volume_before"],
        cumulative_volume_after=row["cumulative_volume_after"],
        volume_baseline_kind=str(row["volume_baseline_kind"]),
        prior_open_interest=row["prior_open_interest"],
        open_interest_as_of=row["open_interest_as_of"],
        volume_exceeds_prior_oi=bool(row["volume_exceeds_prior_oi"]),
        opening_inference=str(row["opening_inference"]),
        spread_position=row["spread_position"],
        opening_score=row["opening_score"],
        opening_reasons=tuple(row["opening_reasons"]),
        journal_generation=UUID(str(row["journal_generation"])),
        shard_id=int(row["shard_id"]),
        source_offset=int(row["source_offset"]),
        source_flow_id=UUID(str(row["source_flow_id"])),
        condition_semantics_sha256=str(
            row["condition_semantics_sha256"]
        ),
        flow_policy_sha256=str(row["flow_policy_sha256"]),
        lineage_version=int(row["lineage_version"]),
        revision=int(row["revision"]),
        supersedes_event_id=(
            None
            if row["supersedes_event_id"] is None
            else UUID(str(row["supersedes_event_id"]))
        ),
        time_ms=int(row["event_time"].timestamp() * 1000),
        reasons=tuple(row["opening_reasons"]),
        is_cross=False,
        is_sweep=True,
        is_floor=False,
        is_late=False,
        matched_profiles=(profile,),
        flow_universe_tier=row["flow_universe_tier"],
        flow_dte_lane=row["flow_dte_lane"],
        contract_expiration=row["contract_expiration"],
        advanced_flow_policy_sha256=str(
            row["advanced_flow_policy_sha256"]
        ),
        contract_scope_sha256=str(row["contract_scope_sha256"]),
        manifest_sha256=str(row["manifest_sha256"]),
        slot_sha256=str(row["slot_sha256"]),
        runtime_policy_sha256=str(row["runtime_policy_sha256"]),
        provider_contract_sha256=str(
            row["provider_contract_sha256"]
        ),
        condition_reference_sha256=str(
            row["condition_reference_sha256"]
        ),
        exchange_reference_sha256=str(
            row["exchange_reference_sha256"]
        ),
    )


def _flow_evidence(provider, cohort_id, reference, rolling):
    with provider.transaction(
        APP_ROLE,
        read_only=True,
        dict_cursor=True,
    ) as unit:
        unit.cursor.execute(
            "SELECT event.*,COALESCE(profile.profile,'BLOCK') AS profile "
            "FROM rt.option_flow_events AS event "
            "LEFT JOIN LATERAL (SELECT own.profile "
            "FROM rt.option_flow_event_profiles AS own "
            "WHERE own.event_id=event.event_id "
            "ORDER BY own.profile LIMIT 1) AS profile ON true "
            # Consumers can pass this window's barrier once it ends, so read only up
            # to the flow checkpoint it holds. Newest first: at the limit, the
            # oldest prints are the ones to lose.
            "WHERE event.cohort_id=%s AND event.source_offset<=%s "
            "ORDER BY event.event_time DESC,event.event_id DESC LIMIT 10000",
            (str(cohort_id), rolling.committed_offset),
        )
        rows = tuple(reversed(unit.cursor.fetchall()))
    # One event the evidence contract refuses must not stop the whole Options window.
    events = {}
    flow_observations = []
    rejected = {}
    for row in rows:
        try:
            event = _flow_event(row, str(row["profile"]))
            observation = build_flow_observation(
                event,
                reference_state=reference,
                rolling_state=rolling,
            )
        except ValueError as error:
            reason = str(error).splitlines()[-1][:120] if str(error) else type(error).__name__
            rejected[reason] = rejected.get(reason, 0) + 1
            continue
        events[UUID(str(row["event_id"]))] = event
        flow_observations.append(observation)
    if rejected:
        print(
            json.dumps({"event": "advanced_options_flow_events_rejected", "reasons": rejected}),
            file=sys.stderr,
            flush=True,
        )
    return events, tuple(flow_observations)


def _flow_runtime_policy_sha256(
    provider,
    flow_environment,
    control,
    source_flow,
):
    """A session with no qualifying print yet has no event to read the policy
    from. That is a normal window, and the engine's own policy is the same value."""
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT runtime_policy_sha256 "
            "FROM rt.option_flow_events WHERE cohort_id=%s "
            "AND source_flow_id=%s "
            "ORDER BY event_time DESC,event_id DESC LIMIT 1",
            (str(control.cohort_id), str(source_flow.source_flow_id)),
        )
        stored = unit.cursor.fetchone()
    if stored is not None:
        return str(stored[0])
    return _engine_config(
        flow_environment,
        flow_environment.options_flow_settings,
        control.cohort_id,
        source_flow.journal_generation,
        source_flow=source_flow,
    ).policy_sha256()


def _package_mark(package, marks, valuation_policy, cutoff):
    """The package's mark at the cutoff, or None when it cannot be marked (Nov 10: a package that cannot be marked,
    for a missing, stale or refused quote, is shown with an UNAVAILABLE mark instead of failing the whole window)."""
    mark_by_instrument = {row.instrument_id: row for row in marks}
    quotes = {}
    for leg in package.legs:
        mark = mark_by_instrument.get(leg.instrument_id)
        if mark is None:
            _LOGGER.warning(
                "Options package %s not marked at %s: no mark for instrument %s",
                package.candidate_id, cutoff.isoformat(), leg.instrument_id,
            )
            return None
        quotes[mark.instrument_id] = MaterializedQuote(
            journal_generation=mark.journal_generation,
            stream_session_id=mark.stream_session_id,
            instrument_id=mark.instrument_id,
            provider_symbol=leg.contract_ticker,
            source_session=cutoff.date(),
            source_sequence=mark.source_offset,
            source_timestamp=int(mark.market_time.timestamp() * 1000),
            source_timestamp_unit="ms",
            event_at=mark.market_time,
            # A quote from before the cutoff can arrive just after it.
            received_at=min(mark.observed_time, cutoff),
            bid=mark.bid,
            ask=mark.ask,
            bid_size=mark.bid_size,
            ask_size=mark.ask_size,
            bid_exchange=301,
            ask_exchange=302,
            quality="GOOD",
            reason_codes=(),
            source_offset=mark.source_offset,
            payload_sha256=mark.payload_sha256,
        )
    result = materialize_realtime_option_package_mark(
        package,
        quotes,
        checked_at=cutoff,
        policy=valuation_policy,
    )
    if result.mark is None:
        _LOGGER.warning(
            "Options package %s not marked at %s: %s",
            package.candidate_id, cutoff.isoformat(), ",".join(result.reason_codes),
        )
        return None
    return result.mark


def _evidence_builder(
    provider,
    reference,
    rolling,
    marks,
    valuation_policy,
    cutoff,
    control,
):
    events, flow_observations = _flow_evidence(
        provider,
        control.cohort_id,
        reference,
        rolling,
    )
    observed = (
        None
        if not events
        else max(events.values(), key=lambda row: row.event_time)
    )
    volume = max(
        (
            row.checkpoint.cumulative_volume
            for row in rolling.contract_volumes
        ),
        default=0,
    )
    completeness = (
        rolling.contract_volumes[0].completeness
        if rolling.contract_volumes
        else BaselineKind.WARMING
    )
    threshold = _threshold_evidence(observed, volume, completeness)
    # R31 (Nov 10): the threshold's volume baseline came from the first contract in the rolling state, whichever it
    # was. After the 18:25-18:33 stream gap 64 of 72 baselines were INCOMPLETE (the first among them), every selected
    # package failed its evidence check and E:18:30 FAILED. A package is now judged by its own contracts' baselines;
    # the window drops packages on an incomplete baseline before detection (`_baseline_incomplete_instruments`).
    volume_completeness = {
        row.checkpoint.contract_ticker: row.completeness
        for row in rolling.contract_volumes
    }
    thresholds = {completeness: threshold}

    def threshold_for(evaluation):
        package = evaluation.package
        kinds = (
            ()
            if package is None
            else tuple(volume_completeness.get(leg.contract_ticker) for leg in package.legs)
        )
        if not kinds or any(kind is None for kind in kinds):
            return threshold
        own = next((kind for kind in kinds if kind not in COMPLETE_BASELINES), kinds[0])
        if own not in thresholds:
            thresholds[own] = _threshold_evidence(observed, volume, own)
        return thresholds[own]

    # R35 (Nov 10): every evaluation's evidence carried every flow observation the window read (up to 10,000 for the
    # session, ~650 KB compressed per evidence by 19:00), so the window's run time grew from ~100 s to ~250 s through
    # the day and crossed its 300 s deadline (E:19:55 OPTIONS_CYCLE STAGE_TIMEOUT). Each evidence now carries the
    # observations of its own event's contract; an evaluation whose event is not a flow event carries its underlyer's.
    observations_by_event = {row.event_id: row for row in flow_observations}
    observation_cap = evidence_observation_cap()  # G102 R110: None (OFF) leaves every evidence as in r151
    observations_by_contract: dict[str, list] = {}
    observations_by_underlyer: dict[str, list] = {}
    for row in flow_observations:
        observations_by_contract.setdefault(row.contract_ticker, []).append(row)
        observations_by_underlyer.setdefault(str(row.underlyer).upper(), []).append(row)

    def observations_for(evaluation):
        own = observations_by_event.get(evaluation.event_id)
        # --- G106 D5 F0DTE BEGIN: an F0DTE alert binds no stored flow event (its prints are the journal's, in its
        # payload); its evidence carries one stored print, its underlyer's newest (else the window's newest), which
        # the evidence contract needs, instead of the underlyer's whole session.
        if own is None and is_f0dte_payload(evaluation.payload):
            return tuple((observations_by_underlyer.get(str(evaluation.underlyer).upper()) or flow_observations)[-1:])
        # --- G106 D5 F0DTE END
        # --- G106 r146 OS v2: an OS v2 evaluation (REALTIME_V3_OS_PARTICIPATION=ON) binds its own event, never a stored
        # flow event. Its evidence carries the stored prints of its contract (and, under OS_REFILL ON, of the contract
        # that confirmed the signal), else one stored print (its underlyer's newest, else the window's newest) as
        # F0DTE does, never the underlyer's whole session (R35).
        if own is None and is_os_participation_evaluation(evaluation):
            confirming = sorted(  # the evidence's own order (its SHA is over the rows as given)
                (row for contract in os_participation_evidence_contracts(evaluation)
                 for row in observations_by_contract.get(contract, ())),
                key=lambda row: (row.event_time, str(row.event_id)),
            )
            return tuple(confirming or (
                observations_by_underlyer.get(str(evaluation.underlyer).upper()) or flow_observations)[-1:])
        # --- G106 r146 OS v2 END
        rows = (
            observations_by_contract[own.contract_ticker]
            if own is not None
            else observations_by_underlyer.get(str(evaluation.underlyer).upper(), [])
        )
        package = evaluation.package
        if package is not None and package.event_id in observations_by_event and not any(
            row.event_id == package.event_id for row in rows
        ):
            rows = [*rows, observations_by_event[package.event_id]]
        if observation_cap is not None:  # G102 R110 ON: the newest prints only (own and package events kept)
            return _cap_observations(rows, observation_cap, {
                evaluation.event_id, *(() if package is None else (package.event_id,))})
        return tuple(rows)

    reported: set[str] = set()  # r146: the cycle step may build twice (after a drop); each fault is reported once
    slim_rejected = slim_rejected_evidence_enabled()  # G102 R109: False (OFF) leaves every evidence as today

    def one(evaluation):
        if slim_rejected and takes_slim_evidence(evaluation):
            # G102 R109 ON: a NOT_SELECTED evaluation without a package stores the slim document (its own print, the
            # count and digest of the rest). It refuses what the full one refuses, so the same evaluations drop.
            return build_slim_flow_package_evidence(
                evaluation,
                flow_observations=observations_for(evaluation),
                threshold_evidence=threshold_for(evaluation),
                reference_state=reference,
                rolling_state=rolling,
                degraded_reason_codes=(*rolling.iv_surface.reason_codes, *rolling.degraded_reason_codes),
            )
        package_mark = (
            None
            if evaluation.package is None
            else _package_mark(
                evaluation.package,
                marks,
                valuation_policy,
                cutoff,
            )
        )
        try:
            return evidence(evaluation, package_mark)
        except (ValueError, StopIteration) as error:
            if evaluation.package is None or package_mark is None:
                raise
            # Nov 10: incomplete leg evidence for one selected package records it unmarked instead of failing
            # every evaluation in the window. r146: reported once the unmarked evidence is built (a package that
            # fails unmarked too is reported only as EVALUATION_DROPPED); same lines as before otherwise.
            unmarked = evidence(evaluation, None, "PACKAGE_EVIDENCE_INCOMPLETE")
            if f"unmarked:{evaluation.evaluation_id}" not in reported:
                reported.add(f"unmarked:{evaluation.evaluation_id}")
                _LOGGER.warning(
                    "Options package %s evidence incomplete at %s (%s); recorded without a mark",
                    evaluation.package.candidate_id, cutoff.isoformat(), error,
                )
                emit_fault(kind="ITEM_REJECTED", severity="RECOVERED", recoverable=True,
                           action="RECORDED_UNMARKED", service="options-window", key="package-evidence-incomplete",
                           message=f"package {evaluation.package.candidate_id} evidence incomplete: {error}",
                           context={"cutoff": cutoff.isoformat()})
            return unmarked

    def build(cycle):
        values = []
        rejected = []
        for evaluation in cycle.evaluations:
            try:
                values.append(one(evaluation))
            except Exception as error:  # noqa: BLE001 - r146 (Nov 19 E:15:05): one item never fails the window
                # Evidence could not be built even unmarked: this evaluation is dropped from the cycle (the cycle
                # step runs the cycle again from the same lane results without it), never the whole window.
                rejected.append((evaluation.detector.value, str(evaluation.event_id)))
                first = error.__context__  # the marked attempt's error when the unmarked one failed too
                if first is not None and str(first) != str(error):
                    error_text = f"{type(error).__name__}: {error} (marked: {type(first).__name__}: {first})"
                else:
                    error_text = f"{type(error).__name__}: {error}"
                _LOGGER.warning(
                    "Options evaluation %s (%s %s) evidence failed at %s (%s); dropped from the window",
                    evaluation.evaluation_id, evaluation.detector.value, evaluation.underlyer, cutoff.isoformat(),
                    error_text, exc_info=True,
                )
                emit_fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="EVALUATION_DROPPED",
                           service="options-window", key="evaluation-evidence-failed",
                           message=(f"{evaluation.detector.value} {evaluation.underlyer} evaluation "
                                    f"{evaluation.evaluation_id} ({evaluation.selection_status}) dropped: "
                                    f"{error_text}"),
                           context={"cutoff": cutoff.isoformat(), "event_id": str(evaluation.event_id),
                                    "candidate_id": (None if evaluation.package is None
                                                     else str(evaluation.package.candidate_id))})
        if rejected:
            raise PackageEvidenceRejected(tuple(rejected))
        return build_flow_package_evidence_batch(cycle, tuple(values))

    def evidence(evaluation, package_mark, *extra_reasons):
        return build_flow_package_evidence(
                evaluation,
                flow_observations=observations_for(evaluation),
                cluster_observations=(),
                threshold_evidence=threshold_for(evaluation),
                reference_state=reference,
                rolling_state=rolling,
                package_mark=package_mark,
                model_version=(
                    None
                    if package_mark is None
                    else next(
                        row.model_version
                        for row in reference.valuation_inputs
                        if row.ticker == evaluation.underlyer
                    )
                ),
                model_bundle_sha256=(
                    None
                    if package_mark is None
                    else control.pins.model_bundle_sha256
                ),
                valuation_policy_sha256=(
                    None
                    if package_mark is None
                    else control.pins.valuation_policy_sha256
                ),
                degraded_reason_codes=(
                    *rolling.iv_surface.reason_codes,
                    *rolling.degraded_reason_codes,
                    *(
                        (PACKAGE_MARK_UNAVAILABLE,)
                        if evaluation.package is not None and package_mark is None
                        else ()
                    ),
                    *extra_reasons,
                ),
            )

    return build


def _baseline_incomplete_instruments(rolling, contracts, packageable):
    """R31: instruments whose flow-volume baseline is not complete at the cutoff (a stream gap leaves it INCOMPLETE
    until the snapshot reconciles it). A package on one cannot carry passing threshold evidence, so the window treats
    it like an unmarked contract: the detection stays an OBSERVATION instead of failing the window."""
    incomplete = {
        row.checkpoint.contract_ticker
        for row in rolling.contract_volumes
        if row.completeness not in COMPLETE_BASELINES
    }
    return tuple(sorted(
        row.instrument_id
        for row in contracts
        if row.contract_ticker in incomplete and row.instrument_id in packageable
    ))


def _threshold_evidence(observed, volume, completeness):
    return AdvancedOptionsThresholdEvidence(
        minimum_cumulative_volume=1,
        observed_cumulative_volume=volume,
        minimum_volume_oi_ratio=Decimal("0"),
        observed_volume_oi_ratio=(
            None if observed is None else Decimal("1")
        ),
        minimum_premium=Decimal("1"),
        observed_premium=(
            Decimal("0") if observed is None else observed.premium
        ),
        accepted_side_classes=(
            () if observed is None else (observed.side_class,)
        ),
        accepted_confidences=(
            () if observed is None else (observed.side_confidence,)
        ),
        observed_side_class=(
            "NO_QUALIFYING_FLOW_EVENT"
            if observed is None
            else observed.side_class
        ),
        observed_confidence=(
            "NO_QUALIFYING_FLOW_EVENT"
            if observed is None
            else observed.side_confidence
        ),
        minimum_cluster_prints=0,
        observed_cluster_prints=0,
        minimum_distinct_exchanges=0,
        observed_distinct_exchanges=0,
        minimum_cluster_premium=Decimal("0"),
        observed_cluster_premium=Decimal("0"),
        liquidity_policy_sha256=canonical_sha256(
            (BUILD_ID, "liquidity-policy")
        ),
        liquidity_evidence_sha256=canonical_sha256(
            (BUILD_ID, "liquidity-evidence", volume)
        ),
        liquidity_passed=True,
        maximum_freshness_ms=1000,
        observed_freshness_ms=0,
        completeness=completeness,
        passed=(
            observed is not None
            and volume >= 1
            and completeness in COMPLETE_BASELINES
        ),
    )


def _window_cutoff_quotes(flow_environment, binding, barrier_offset: int):
    """V3-1.5: the selected contracts' quote heads as of the barrier offset, read from this session's journal
    (the window's journal source: the volume the p8-window container mounts). Returns (read, status); read is None
    when the journal cannot give them, with MARKS_JOURNAL_UNAVAILABLE:<why> as the status. Never raises."""
    try:
        from .advanced_options_ingress import _journal_session_ids

        source = flow_environment.options_flow_source
        registration = source.registration
        read = read_cutoff_quotes(
            source.path,
            instrument_ids=tuple(
                row.instrument_id
                for row in binding.enrollment.activity_selection.contracts
            ),
            barrier_offset=barrier_offset,
            journal_generation=registration.journal_generation,
            registered_stream_session_id=registration.stream_session_id,
            allowed_stream_session_ids=_journal_session_ids(
                source.source_flow.stream_session_ids
            ),
            normalizer_version=registration.normalizer_version,
        )
    except CutoffQuotesUnavailable as error:
        return None, str(error)[:300]
    except Exception as error:  # noqa: BLE001 - the window keeps today's read
        return None, f"{MARKS_JOURNAL_UNAVAILABLE}:{type(error).__name__}:{error}"[:300]
    return read, "OK"


def _record_cutoff_marks(
    provider,
    binding,
    mark_candidate,
    today,
    *,
    today_quotes,
    cutoff_read,
    cutoff_status: str,
    barrier_offset: int,
    cutoff,
) -> dict | None:
    """V3-1.5 RECORD: the journal read's marks next to today's, logged as one MARKS_AT_CUTOFF_RECORD line per window.
    Nothing is stored and nothing here can fail the window."""
    try:
        journal = None
        status = cutoff_status
        if cutoff_read is not None:
            try:
                journal = PostgresAdvancedOptionsMarkProducer(
                    provider,
                    mark_candidate,
                    cutoff_quotes=cutoff_read.quotes,
                ).preflight()
            except Exception as error:  # noqa: BLE001
                status = f"JOURNAL_PREFLIGHT_FAILED:{type(error).__name__}:{error}"[:300]
        document = compare_cutoff_marks(
            today=today,
            journal=journal,
            today_quotes=today_quotes,
            journal_quotes=({} if cutoff_read is None else cutoff_read.quotes),
            barrier_offset=barrier_offset,
            cutoff=cutoff,
            window_id=binding.window_id,
            journal_status=status,
            journal_read_ms=(None if cutoff_read is None else cutoff_read.read_ms),
        )
        _LOGGER.warning(
            "MARKS_AT_CUTOFF_RECORD %s",
            json.dumps(document, sort_keys=True, default=str),
        )
        return document
    except Exception as error:  # noqa: BLE001
        _LOGGER.warning(
            "MARKS_AT_CUTOFF_RECORD %s",
            json.dumps({
                "contract": "marks-at-cutoff-record-v1",
                "window_id": str(binding.window_id),
                "cutoff": cutoff.isoformat(),
                "journal_status": f"RECORD_FAILED:{type(error).__name__}:{error}"[:300],
            }, sort_keys=True),
        )
        return None


def build_and_run_p8_serial_window(
    *,
    provider,
    binding,
    package,
    flow_environment,
    contract_scope,
    source_flow,
    dependency_evidence,
    catalog_version=STAGE_CATALOG_VERSION_V4,
    publication_authority_loader=None,
    canonical_publisher=None,
    window_stage_effect_authorizer=None,
    window_cutoff=None,
    stop_requested=None,
):
    if catalog_version not in {
        STAGE_CATALOG_VERSION_V4,
        STAGE_CATALOG_VERSION_V5,
    }:
        raise ValueError("Advanced Options WINDOW catalog changed")
    # G102 R90: `stop_requested` (REALTIME_V3_WINDOW_SAFE_STOP=ON only; None = today) is checked between the
    # pre-stage steps, all before the orchestrator claims the window.
    _stop_checkpoint(stop_requested, "START")
    # G102 R93: REALTIME_V3_WINDOW_INPUT_SNAPSHOT=ON moves this window's read-only reads at the default isolation to a
    # REPEATABLE READ snapshot; OFF: `reads` is `provider` itself.
    reads = window_input_reads(provider)
    control = binding.enrollment.control_plane
    cutoff = (
        control.receipts.options_input_ready.spec.cutoff
        if window_cutoff is None
        else window_cutoff
    )
    expires = control.expires_at
    reference_generation = 1
    if control.stored_identity is not None:
        with reads.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT COALESCE(MAX(reference_generation),0)+1 "
                "FROM rt.advanced_options_reference_states"
            )
            reference_generation = int(unit.cursor.fetchone()[0])
    prior_session = OptionExchangeCalendar("XNYS").previous_session_date(
        control.session_date
    )
    reference_plan = build_advanced_options_reference_producer_plan(
        enrollment=binding.enrollment,
        contract_scope=contract_scope,
        reference_generation=reference_generation,
        known_at=cutoff,
        valid_until=expires,
        discovery_scheduled_cycle=control.planned_at,
        prior_oi_session=prior_session,
        model_version="black-scholes-merton-v1",
        history_source_cohort_id=binding.history.source_cohort_id,
    )
    reference = PostgresAdvancedOptionsReferenceProducer(
        provider,
        reference_plan,
    ).produce()
    _stop_checkpoint(stop_requested, "REFERENCE")
    market = dependency_evidence["MARKET_STATE"]
    flow = dependency_evidence["FLOW"]
    owner_epoch = _journal_owner_epoch(flow_environment)
    if (
        market["normalized_end_offset"]
        != dependency_evidence["INGRESS"]["normalized_end_offset"]
        or flow["raw_end_offset"]
        != dependency_evidence["INGRESS"]["raw_end_offset"]
        or flow["checkpoint_end_offset"]
        != dependency_evidence["INGRESS"]["raw_end_offset"]
        or flow["normalized_end_offset"]
        != market["normalized_end_offset"]
    ):
        raise RuntimeError("P8 resident role offsets did not converge")
    (
        market_state_shard_ids,
        flow_shard_ids,
        market_state_shard_map_sha256,
        flow_shard_map_sha256,
    ) = _resident_shard_expectations(
        market,
        flow,
        flow_shard_count=(
            flow_environment.options_flow_settings.shard_count
        ),
    )
    rolling_plan = build_advanced_options_rolling_producer_plan(
        enrollment=binding.enrollment,
        contract_scope=contract_scope,
        reference_state=reference,
        source_flow=source_flow,
        owner_epoch=owner_epoch,
        market_state_committed_offset=int(
            market["normalized_end_offset"]
        ),
        flow_committed_offset=int(flow["checkpoint_end_offset"]),
        market_state_shard_ids=market_state_shard_ids,
        flow_shard_ids=flow_shard_ids,
        market_state_shard_map_sha256=(
            market_state_shard_map_sha256
        ),
        flow_shard_map_sha256=flow_shard_map_sha256,
        known_at=cutoff,
        valid_until=expires,
        maximum_underlying_age_ms=(
            binding.underlying_price_binding.maximum_price_age_seconds
            * 1000
        ),
        maximum_option_spot_skew_ms=(
            binding.underlying_price_binding.maximum_price_age_seconds
            * 1000
        ),
        equity_live_head_binding=binding.underlying_price_binding,
    )
    rolling = PostgresAdvancedOptionsRollingProducer(
        provider,
        rolling_plan,
    ).produce()
    _stop_checkpoint(stop_requested, "ROLLING")
    valuation_policy = load_valuation_policy(
        Path(__file__).parents[1]
        / "options"
        / "policies"
        / "valuation_advanced_nbbo_v1.json"
    )
    mark_candidate = build_advanced_options_mark_producer_plan(
        enrollment=binding.enrollment,
        reference_state=reference,
        rolling_state=rolling,
        source_flow=source_flow,
        cutoff=cutoff,
        producer_build_id="advanced-options-nbbo-mark-v1",
        producer_build_sha256=canonical_sha256(
            (BUILD_ID, "mark")
        ),
        valuation_policy=valuation_policy,
        market_state_committed_offset=int(market["normalized_end_offset"]),
    )
    # V3-1.5 (Nov 15): REALTIME_V3_MARKS_AT_CUTOFF. OFF keeps this exactly as before.
    marks_mode = marks_at_cutoff_mode()
    barrier_offset = int(market["normalized_end_offset"])
    cutoff_read = None
    cutoff_status = "OK"
    if marks_mode is not MarksAtCutoffMode.OFF:
        cutoff_read, cutoff_status = _window_cutoff_quotes(
            flow_environment,
            binding,
            barrier_offset,
        )
    published_cutoff_quotes = (
        cutoff_read.quotes
        if marks_mode is MarksAtCutoffMode.JOURNAL and cutoff_read is not None
        else None
    )
    if marks_mode is MarksAtCutoffMode.JOURNAL and cutoff_read is None:
        _LOGGER.warning(
            "advanced_options_window_marks_journal window_id=%s cutoff=%s status=%s fallback=QUOTE_CURRENT",
            binding.window_id,
            cutoff.isoformat(),
            cutoff_status,
        )
        emit_fault(kind=MARKS_JOURNAL_UNAVAILABLE, severity="DEGRADED", recoverable=True, action="QUOTE_CURRENT",
                   service="options-window", key="marks-journal-unavailable",
                   message=f"marks at {cutoff.isoformat()} read rt.quote_current: {cutoff_status}"[:300],
                   context={"window_id": str(binding.window_id), "barrier_offset": barrier_offset})
    mark_producer = PostgresAdvancedOptionsMarkProducer(
        provider,
        mark_candidate,
        cutoff_quotes=published_cutoff_quotes,
        record_observed=marks_mode is MarksAtCutoffMode.RECORD,
    )
    mark_preflight = mark_producer.preflight()
    if marks_mode is MarksAtCutoffMode.RECORD:
        _record_cutoff_marks(
            provider,
            binding,
            mark_candidate,
            mark_preflight,
            today_quotes=mark_producer.observed_quotes or {},
            cutoff_read=cutoff_read,
            cutoff_status=cutoff_status,
            barrier_offset=barrier_offset,
            cutoff=cutoff,
        )
    # R34 (Nov 10): what the marks left out and why, per window; zero marks had no trace in the logs.
    unmarked_reasons: dict[str, int] = {}
    for row in mark_preflight.evidence:
        for reason in row.reason_codes:
            unmarked_reasons[reason] = unmarked_reasons.get(reason, 0) + 1
    _LOGGER.warning(
        "advanced_options_window_marks window_id=%s cutoff=%s marked=%d unmarked_reasons=%s",
        binding.window_id,
        cutoff.isoformat(),
        len(mark_preflight.marks),
        json.dumps(unmarked_reasons, sort_keys=True),
    )
    if not mark_preflight.marks and unmarked_reasons:
        # R21 (Nov 11): no contract marked is how the Nov 10 clock skew (R34) showed; O1 then selects nothing.
        # FUTURE: compare with the window's contract count and alarm on a large drop, not only on zero.
        emit_fault(kind="MARKS_UNAVAILABLE", severity="DEGRADED", recoverable=True, action="NONE",
                   service="options-window", key="no-marks|" + ",".join(sorted(unmarked_reasons)),
                   message=f"no contract marked at {cutoff.isoformat()}: {json.dumps(unmarked_reasons, sort_keys=True)}",
                   context={"window_id": str(binding.window_id), "reasons": unmarked_reasons,
                            "hint": "check the host clock first (R34)"})
    mark_plan = freeze_advanced_options_mark_producer_plan(
        mark_candidate,
        mark_preflight,
    )
    marks = PostgresAdvancedOptionsMarkProducer(
        provider,
        mark_plan,
        cutoff_quotes=published_cutoff_quotes,
    ).produce()
    _stop_checkpoint(stop_requested, "MARKS")
    marked = {row.instrument_id for row in marks}
    # G106 F0DTE management (REALTIME_V3_F0DTE_MANAGEMENT): OFF keeps nothing; RECORD / ON keep this cutoff's marks in
    # memory for the management step of the projection transaction. Never raises.
    from .advanced_options_f0dte_management import remember_f0dte_management_marks

    remember_f0dte_management_marks(cutoff, marks)
    unmarked_instrument_ids = tuple(sorted(
        row.instrument_id
        for row in binding.enrollment.activity_selection.contracts
        if row.instrument_id not in marked
    ))
    baseline_incomplete = _baseline_incomplete_instruments(
        rolling,
        binding.enrollment.activity_selection.contracts,
        marked,
    )
    if baseline_incomplete:
        _LOGGER.warning(
            "advanced_options_window_unpackaged window_id=%s cutoff=%s volume_baseline_incomplete=%d",
            binding.window_id,
            cutoff.isoformat(),
            len(baseline_incomplete),
        )
        emit_fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="UNPACKAGED",
                   service="options-window", key="volume-baseline-incomplete",
                   message=f"{len(baseline_incomplete)} contracts with an incomplete volume baseline left unpackaged",
                   context={"window_id": str(binding.window_id), "cutoff": cutoff.isoformat(),
                            "count": len(baseline_incomplete)})
        unmarked_instrument_ids = tuple(sorted({*unmarked_instrument_ids, *baseline_incomplete}))
    # --- G106 AL2 follow-up (Nov 19): REALTIME_V3_O1DV_MARK_TOLERANCE (OFF = nothing). RECORD: the journal quote heads at
    # the barrier of the contracts the marks left out (this window's V3-1.5 read, or one made here when
    # REALTIME_V3_MARKS_AT_CUTOFF is OFF), for O1_DEBIT_VERTICAL_MARKS_RECORD only; never raises. ---
    publish_o1dv_window_quotes(
        mode=o1dv_mark_tolerance_mode(), cohort_id=control.cohort_id, cutoff=cutoff, cutoff_read=cutoff_read,
        cutoff_status=cutoff_status, read=lambda: _window_cutoff_quotes(flow_environment, binding, barrier_offset),
        selected_ids=(row.instrument_id for row in binding.enrollment.activity_selection.contracts),
        marked_ids=marked, source_flow=source_flow, session_date=control.session_date,
    )
    # --- end G106 AL2 follow-up ---
    if rolling.degraded_reason_codes:
        _LOGGER.warning(
            "advanced_options_window_degraded window_id=%s reasons=%s "
            "excluded_contracts=%d first_excluded=%s",
            binding.window_id,
            ",".join(rolling.degraded_reason_codes),
            len(rolling.excluded_contracts),
            ",".join(row[0] for row in rolling.excluded_contracts[:20]),
        )
    # --- G102 R106 degrade (REALTIME_V3_UNDERLYING_DEGRADE=ON only; nothing for a window that set no name aside): the
    # names the rolling check or the mark check set aside, in one line and one DEGRADED fault. Their contracts have no
    # mark, so they are in `unmarked_instrument_ids` above and no lane packages them. Never raises. ---
    report_window_degraded(binding.window_id, cutoff, rolling, mark_preflight, cohort_id=control.cohort_id)
    # --- end G102 R106 degrade ---
    producer_plan = build_advanced_options_producer_plan(
        control_plane=control,
        discovery_scope=RealtimeOptionDiscoveryScope(
            ProviderTier.MASSIVE_ADVANCED,
            control.profile_id,
            control.profile_sha256,
            control.universe,
        ),
        provider_budget=control.provider_budget,
        clocks=AdvancedOptionsReferenceClocks(
            session_date=control.session_date,
            planned_at=control.planned_at,
            market_cutoff=cutoff,
            known_at=cutoff,
            authorized_until=control.provider_budget.authorized_until,
            prior_oi_session=prior_session,
        ),
        endpoint_response_byte_limits={
            DISCOVERY_ENDPOINT: 20_000_000,
            OPEN_INTEREST_ENDPOINT: 20_000_000,
            REPAIR_ENDPOINT: 20_000_000,
        },
    )
    equity_receipt_id, equity_window_id, equity_receipt = _equity_receipt(
        reads,
        binding,
        cutoff,
    )
    # --- G106 D5 F0DTE BEGIN (REALTIME_V3_F0DTE): this window's 0DTE lane (journal prints, decision, record lines);
    # ON leaves its alerts for the O1 lane of this cycle. OFF: nothing at all. Never raises (a failure is one
    # RECORD_FAILED line and a DEGRADED fault).
    run_f0dte_window(provider=reads, binding=binding, rolling=rolling, marks=marks,
                     flow_environment=flow_environment, barrier_offset=barrier_offset, cutoff=cutoff,
                     unpackageable_instrument_ids=unmarked_instrument_ids)
    # --- G106 D5 F0DTE END
    native_candidate = build_advanced_options_native_input_plan(
        enrollment=binding.enrollment,
        producer_plan=producer_plan,
        reference_state=reference,
        rolling_state=rolling,
        source_flow=source_flow,
        cutoff=cutoff,
        equity_input_receipt_id=equity_receipt_id,
        equity_input_receipt=equity_receipt,
        equity_window_id=equity_window_id,
        loader_build_id="advanced-options-native-loader-v1",
        history_source_cohort_id=binding.history.source_cohort_id,
        maximum_equity_input_age_seconds=(
            binding.equity_input.maximum_age_seconds
        ),
        equity_context_requirements=(
            initial_advanced_options_equity_context_requirements()
        ),
        unmarked_instrument_ids=unmarked_instrument_ids,
    )
    if o3_inputs_enabled():
        # R44 (G102_O3_INPUTS_DESIGN step 5): write this cutoff's O3 inputs before the native preflight freezes the
        # input identity, in their own transaction; idempotent on retry, never fails the window (O3 stays BLOCKED).
        produce_o3_inputs(provider, native_candidate, role=APP_ROLE)
    _stop_checkpoint(stop_requested, "O3_INPUTS")
    native_preflight = PostgresAdvancedOptionsNativeInputLoader(
        provider,
        native_candidate,
    ).preflight()
    if native_preflight.status is not NativeInputPlanStatus.READY:
        raise AdvancedOptionsNativePreflightBlocked(native_preflight)
    _stop_checkpoint(stop_requested, "NATIVE_PREFLIGHT")
    native_plan = freeze_advanced_options_native_input_plan(
        native_candidate,
        native_preflight,
    )
    input_candidate = build_advanced_options_input_ready_plan(
        enrollment=binding.enrollment,
        producer_plan=producer_plan,
        reference_producer_plan=reference_plan,
        rolling_producer_plan=rolling_plan,
        native_input_plan=native_plan,
        mark_producer_plan=mark_plan,
        native_executor_membership_sha256=(
            native_preflight.executor_membership_sha256
        ),
        service_plan_id=control.plan_id,
        window_id=binding.window_id,
        cutoff=cutoff,
        producer_build_id=BUILD_ID,
        producer_build_sha256=canonical_sha256(
            (BUILD_ID, "input-ready")
        ),
    )
    flow_identity = AdvancedOptionsDatasetFlowIdentity(
        source_flow,
        flow_environment.options_flow_advanced_policy.sha256,
        contract_scope.sha256,
        control.manifest_sha256,
        control.slot_set_sha256,
        _flow_runtime_policy_sha256(
            reads,
            flow_environment,
            control,
            source_flow,
        ),
    )
    scope = AdvancedOptionsPostgresRuntimeScope(
        control_plane=control,
        producer_plan=producer_plan,
        code_sha256=input_candidate.producer_build_sha256,
        native_inputs_loader=None,
        evidence_builder=_evidence_builder(
            reads,
            reference,
            rolling,
            marks,
            valuation_policy,
            cutoff,
            control,
        ),
        close_data_loader=lambda _context, _projection: (
            (_ for _ in ()).throw(
                RuntimeError("P8 retention handoff is unauthorized")
            )
        ),
        flow_identity=flow_identity,
        require_discovery_pages=False,
        reference_producer_plan=reference_plan,
        rolling_producer_plan=rolling_plan,
        native_input_plan=native_plan,
        mark_producer_plan=mark_plan,
        input_ready_plan=input_candidate,
    )
    port = PostgresAdvancedOptionsCanonicalRuntimePort(
        provider,
        scope,
    )
    input_preflight = port.preflight_input_ready()
    if (
        input_preflight.status
        is not AdvancedOptionsInputDependencyStatus.AVAILABLE
    ):
        return {
            "status": "DEFERRED",
            "window_state": "PENDING",
            "stage_order": list(OPTIONS_V3_STAGE_ORDER),
            "reason_codes": list(input_preflight.reason_codes),
        }
    input_plan = freeze_advanced_options_input_ready_plan(
        input_candidate,
        input_preflight,
    )
    port = PostgresAdvancedOptionsCanonicalRuntimePort(
        provider,
        replace(scope, input_ready_plan=input_plan),
    )
    operations = SimpleNamespace(
        acquire=lambda _references, _control, *, cancelled: (
            OptionsAcquireResult(
                control.manifest_id,
                tuple(control.universe.option_underlyings),
                tuple(control.universe.option_underlyings),
                0,
                0,
            )
        ),
        admit=lambda _references, _control, *, cancelled: (
            OptionsAdmissionResult(
                uuid5(
                    NAMESPACE_URL,
                    f"p8-admission:{control.cohort_id}",
                ),
                "READY",
                (),
                control.cohort_id,
                control.slot_set.version,
                len(control.slot_set.members),
            )
        ),
    )
    runtime_binding, _loaders = (
        build_canonical_advanced_options_runtime_binding(
            build_id=BUILD_ID,
            pre_session=OptionsPreSessionStageBinding(operations),
            port=port,
            catalog_version=catalog_version,
            publication_authority_loader=(
                publication_authority_loader
            ),
            canonical_publisher=canonical_publisher,
        )
    )
    repository = PostgresOrchestrationRepository(
        provider,
        window_stage_effect_authorizer=(
            window_stage_effect_authorizer
        ),
    )
    if catalog_version == STAGE_CATALOG_VERSION_V5:
        composition = build_advanced_options_v3_runtime_composition(
            binding=runtime_binding,
            repository=repository,
            database=provider,
            environment=flow_environment,
        )
        runners = composition.runners
        orchestrator = composition.orchestrator
    else:
        environment = runtime_binding.bind(flow_environment)
        runners = build_advanced_options_non_serving_runners(
            provider,
            environment=environment,
        )
        orchestrator = StageOrchestrator(
            repository,
            runners,
            database=provider,
            stages=STAGES_V4,
            catalog_version=STAGE_CATALOG_VERSION_V4,
            parallel_lanes=False,
        )
    # G102 R90: the last point before anything claims the window.
    _stop_checkpoint(stop_requested, "BEFORE_CLAIM")
    # OPTIONS_ACQUIRE needs REFERENCE ready for this cohort, and no resident role
    # reports it. This attempt has just built and verified its reference state.
    repository.upsert_readiness(
        control.cohort_id,
        "REFERENCE",
        catalog_version,
        "READY",
        (),
        f"advanced-options-reference-state:{reference.state_id}",
        datetime.now(UTC),
    )
    started = orchestrator.start(control.plan_id)
    report = orchestrator.run_window(binding.window_id)
    # --- G106 O1 tuning (Nov 18): REALTIME_V3_OPTIONS_ALERT_CONTEXT (OFF = nothing). After the window's run: the gamma /
    # delta context of the O1 / OS items the lanes noted, logged; one read-only read; never raises. ---
    record_options_alert_context(
        reads, session_date=control.session_date, cutoff=cutoff,
        equity_cutoff=binding.equity_input.equity_cutoff, window_id=str(binding.window_id),
    )
    # --- end G106 alert context ---
    # --- G106 D11 V-TERM (Nov 18 night): REALTIME_V3_VTERM (OFF = nothing). RECORD: one VTERM_RECORD line per window
    # (7d / 30d ATM IV per underlying from the A2 IV summary read, inversion flag at > 1.3), after the run, read bounded
    # by 2 s; never raises (VTERM_RECORD_FAILED). No alert, no write. ---
    record_vterm(
        provider, session_date=control.session_date, cutoff=cutoff,
        underlyings=tuple(control.universe.option_underlyings), window_id=str(binding.window_id),
    )
    # --- end G106 D11 ---
    # --- G106 FU4 (Nov 19): REALTIME_V3_PKG_HORIZON (OFF = nothing). RECORD: one PKG_HORIZON_RECORD line per window
    # (every package the lanes built or recorded, repriced at the setup's horizon), in memory, no read; never raises. ---
    from .advanced_options_pkg_horizon import record_pkg_horizon

    record_pkg_horizon(cutoff=cutoff, window_id=str(binding.window_id))
    # --- end G106 FU4 ---
    # --- G106 G-SQUEEZE (Nov 23): REALTIME_V3_GSQUEEZE (OFF = nothing, returns at once). RECORD: after the run, one
    # GSQUEEZE_RECORD line per window (0-5 DTE OTM call clusters bought at the ask, stock move, call-wall context), the
    # journal read bounded to 8 contracts and 1 s; never raises (GSQUEEZE_RECORD_FAILED). No alert, no write. ---
    record_gsqueeze(provider=reads, binding=binding, rolling=rolling, marks=marks, reference=reference,
                    flow_environment=flow_environment, barrier_offset=barrier_offset, cutoff=cutoff,
                    window_id=str(binding.window_id))
    # --- end G106 G-SQUEEZE ---
    # --- G106 F-SWEEP (D3) / F-BLOCK (D4) (Nov 23): REALTIME_V3_SWEEP_CLUSTER (OFF = nothing, returns at once).
    # RECORD: after G-SQUEEZE, one SWEEP_CLUSTER_RECORD line per window (multi-exchange call / put clusters and large
    # single prints at or through the ask / bid, every streamed DTE), one journal pass bounded to 8 contracts and 0.5 s;
    # never raises (SWEEP_CLUSTER_RECORD_FAILED). No alert, no write. ---
    record_sweep_clusters(provider=reads, binding=binding, rolling=rolling, marks=marks, reference=reference,
                          flow_environment=flow_environment, barrier_offset=barrier_offset, cutoff=cutoff,
                          window_id=str(binding.window_id))
    # --- end G106 F-SWEEP / F-BLOCK ---
    # --- G106 DIRECTIONAL_DEBIT_SPREAD (Nov 23): REALTIME_V3_OS_CHAIN_VERTICAL (OFF = returns at once). RECORD: one
    # OS_CHAIN_VERTICAL_RECORD line with the chain debit verticals the native input assembly kept; no read here. ---
    from .advanced_options_os_chain_vertical import record_os_chain_verticals

    record_os_chain_verticals(cutoff=cutoff, window_id=str(binding.window_id))
    # --- end G106 DIRECTIONAL_DEBIT_SPREAD ---
    # --- G106 A2 (Nov 25): REALTIME_V3_OS_HORIZON_EXPRESSION (OFF = returns at once). RECORD: one
    # OS_HORIZON_EXPRESSION_RECORD line with the verticals by horizon the native input assembly kept; no read here. ---
    from .advanced_options_os_horizon_expression import record_os_horizon_expressions

    record_os_horizon_expressions(cutoff=cutoff, window_id=str(binding.window_id))
    # --- end G106 A2 ---
    # --- G106 RB5 (Nov 25): REALTIME_V3_OS_ACTIVITY_INPUT (OFF = returns at once). RECORD / ON: one
    # OS_ACTIVITY_INPUT_RECORD line with what the native input assembly kept; no read here. ---
    from .advanced_options_activity_input import record_os_activity_input

    record_os_activity_input(cutoff=cutoff, window_id=str(binding.window_id))
    # --- end G106 RB5 ---
    if started.enabled != frozenset(runners):
        raise RuntimeError("P8 serial stage membership changed")
    return {
        "status": report.status,
        "window_state": report.window_state,
        "stage_order": list(runners),
        "executed": [list(row) for row in report.executed],
        "lane_errors": dict(report.lane_errors),
    }
