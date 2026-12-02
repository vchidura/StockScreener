"""Bounded target-local producer and stored-only Ticker Workspace reader."""
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
import hashlib
import logging
from pathlib import Path
from threading import Lock, local
from uuid import UUID

import exchange_calendars

from equity.calendar import latest_expected_market_time, staleness_state
from equity.domain import EvidenceType
from equity.materialization import CHANNEL_VERSION, FEATURE_VERSION, PATTERN_VERSION, SETUP_VERSION
from equity.ticker_contracts import PATTERN_WATCH_INTERVALS, PATTERN_WATCH_POLICY, RETIRED_PATTERN_WATCH_INTERVALS

from .corporate_action_drift import corporate_action_drift_params, corporate_action_drift_sql
from .contracts import canonical_sha256
from .database_access import RealtimeDatabaseRole
from .equity_bar_repository import load_bar_groups_cursor
from .equity_intraday_history import intraday_history_depth
from .equity_history import EquityHistoryScope
from .equity_evidence_repository import (
    EvidenceRef,
    RealtimeEquityMaterializationWrite,
    RealtimeFeatureDefinition,
    load_release_evidence_bodies_cursor,
    persist_realtime_equity_materialization_batch_cursor,
    resolve_release_evidence_refs_cursor,
    verify_realtime_equity_materializations_persisted_cursor,
)
from .lineage_head import inputs_sha256, mapping_identity, reference_set, require_member_set, workspace_set
from .portal_compatibility_repository import (
    DEVELOPER_DELAY_MINUTES, SNAPSHOT_IDENTITY_RELATION, SNAPSHOT_RELATION,
    BoundedCache, _RealtimeCompatibilityRepository, _active_cohort, _utc,
    _TICKER_PATTERN, action_evidence_until,
)
from .portal_projection_repository import (
    RELEASE_CLASS_SESSION_CLOSE, RETENTION_HOT_AND_KEPT, persist_portal_snapshot_cursor,
    persist_screening_generation_cursor,
    portal_session_date, publish_portal_release_cursor, session_close_snapshot,
)
from .reference_continuity import source_manifest_identity_cursor
from .screening_repository import load_realtime_screening_input
from .ticker_projection import (
    TICKER_WORKSPACE_VERSION,
    TickerProjectionCancelled,
    TickerProjectionState,
    project_realtime_ticker_workspace,
)
from .ticker_projection import TICKER_WORKSPACE_SUMMARY_VERSION, produce_realtime_ticker_workspace_summary
from .ticker_projection_shards import shard_pool
from .ticker_projection import PATTERN_WATCH_PUBLICATION_VERSION, produce_realtime_pattern_watch_publication
from .pattern_watch_live import hold_mode as pattern_watch_hold_mode, live_fields, load_hold_source_cursor
from .ticker_references import (
    BarLineageChanged, chart_group_ranges, chart_points, compose_charts, evidence_expectations,
)
from .ticker_chart_gaps import chart_gap_fallback_mode, gap_fallback_group, label_chart_gaps, record_gap_fallback
from .ticker_reconstruction import publication_source_cutoff
from .worker_database import RealtimeProcessDatabase
from research.forming_patterns import summarize_cross_frame_patterns
from research.gics_sectors import effective_sector


PERIOD_DAYS = {
    "1d": 1, "5d": 5, "1mo": 30, "3mo": 90, "6mo": 180,
    "1y": 365, "2y": 730, "4y": 1460, "5y": 1825,
}
TICKER_EVIDENCE_CHUNK_SIZE = 100
TICKER_SNAPSHOT_CACHE_SIZE = 512
# One entry is one interval of one workspace snapshot: up to about 5,900 points (5m), so the entry bound is
# also the memory bound.
TICKER_CHART_CACHE_SIZE = 128
# Dec 1 (r202, REALTIME_V2_API_READ_CACHE_V2=ON): more than two charts per member at 147 members, so the session bars
# (every member's 5m chart) and the ticker pages no longer evict each other. A 5m chart of ~5,900 points is ~2-2.6 MB of
# Python objects (~350-440 bytes a point), a 1d chart ~0.1-0.5 MB: ~380 MB for all 147 5m charts, ~830 MB worst case.
TICKER_CHART_CACHE_SIZE_V2 = 320
# Dec 1 (r202, READ_CACHE_V2=ON): the summary's member part (evidence references, running-close clock) per summary
# snapshot; one entry is ~0.1 MB at 147 members.
SUMMARY_MEMBER_CACHE_SIZE = 8
# r203 (Dec 1): verified slow parts of split pages, keyed by (cohort, ticker, slow part id), with what their first
# load verified (setup evidence digests, evidence bodies): one cohort's set (147 members) plus slack.
SLOW_PART_CACHE_SIZE = 160
PINNED_WORKSPACE_NOTICE = (
    "The pinned Ticker Workspace is older than the retained hot window; "
    "showing the current view."
)
_CURRENT_SCREENING_JOIN = (
    "JOIN rt.screening_current AS screening_current ON screening_current.cohort_id=cohort.cohort_id "
    "JOIN rt.screening_generations AS screening ON screening.generation_id=screening_current.generation_id "
    "AND screening.cohort_id=screening_current.cohort_id AND screening.status='COMPLETE' "
)


class TickerPublicationUnavailable(LookupError):
    pass


_TECHNICAL_SOURCE_CONTRACTS = {
    "30m": ("RAW_UNADJUSTED", "1h", "DERIVED_SESSION_HOURLY"),
    "1h": ("RAW_UNADJUSTED", "1d", "ADJUSTED"),
    "1d": ("ADJUSTED", "1h", "RAW_UNADJUSTED"),
    "1wk": ("ADJUSTED", "1d", "ADJUSTED"),
    "1mo": ("ADJUSTED", "1wk", "ADJUSTED"),
}


def _ticker_feature_definition(result, history_policy_sha256, *, pattern_watch=False):
    primary_basis, confirmation_interval, confirmation_basis = (
        _TECHNICAL_SOURCE_CONTRACTS[result.interval]
    )
    dependency_spec = {
        "version": "realtime-ticker-technical-input-v1",
        "primary_interval": result.interval,
        "primary_price_basis": primary_basis,
        "primary_window": 500 if result.interval in {"30m", "1h"} else "RETAINED",
        "confirmation_interval": confirmation_interval,
        "confirmation_price_basis": confirmation_basis,
        "history_policy_sha256": history_policy_sha256,
        "setup_version": SETUP_VERSION,
    }
    if pattern_watch:
        dependency_spec = {
            "version": "realtime-pattern-watch-input-v1",
            "primary_interval": result.interval,
            "primary_price_basis": primary_basis,
            "primary_window": 300,
            "confirmation_interval": "1h" if result.interval == "30m" else None,
            "confirmation_price_basis": "DERIVED_SESSION_HOURLY" if result.interval == "30m" else None,
            "history_policy_sha256": history_policy_sha256,
            "pattern_version": PATTERN_VERSION,
            "channel_version": CHANNEL_VERSION,
        }
    policy_sha256 = canonical_sha256(dependency_spec)
    code_sha256 = hashlib.sha256(
        Path(__file__).parents[1].joinpath("equity", "materialization.py").read_bytes()
    ).hexdigest()
    feature = next(
        row for row in result.materialization.evidence
        if row.evidence_type is EvidenceType.FEATURE_SNAPSHOT
    )
    bundle_sha256 = canonical_sha256({
        "bundle_version": FEATURE_VERSION,
        "feature_schema_version": feature.payload_schema_version,
        "dependency_spec": dependency_spec,
        "policy_sha256": policy_sha256,
        "code_sha256": code_sha256,
    })
    return RealtimeFeatureDefinition(
        bundle_sha256=bundle_sha256,
        bundle_version=FEATURE_VERSION,
        feature_schema_version=feature.payload_schema_version,
        dependency_spec=dependency_spec,
        policy_sha256=policy_sha256,
        code_sha256=code_sha256,
    )


def _verify_ticker_evidence_parity(projection):
    # The stored index references exactly the evidence the cycle persists: nothing missing, nothing extra.
    embedded = {}
    for snapshot in projection.snapshots:
        for rows in snapshot.payload["evidence_index"].values():
            for row in rows:
                identity = (row["evidence_type"], row["payload_sha256"])
                previous = embedded.setdefault(row["evidence_id"], identity)
                if previous != identity:
                    raise ValueError("Ticker embedded evidence identity conflict")
    expected = {
        str(row.evidence_id): (row.evidence_type.value, row.payload_sha256)
        for result in (*projection.materializations, *projection.pattern_materializations)
        for row in result.materialization.evidence
    }
    if not expected or embedded != expected:
        raise ValueError("Ticker persisted evidence does not match portal evidence")


def _evidence_items(payload):
    """Evidence references of a workspace payload: the compact index, or the rows a payload published
    before the move to references still embeds."""
    index = payload.get("evidence_index")
    return payload["evidence"] if index is None else index


def _embedded_setup_refs(payload, *, cohort_id, frames=None):
    embedded = {item["evidence_id"]: item for rows in _evidence_items(payload).values() for item in rows}
    metrics = payload["multi"]["setup_read_metrics"]
    selected_frames = tuple(frames if frames is not None else metrics)
    refs = {}
    for frame in selected_frames:
        metric = metrics[frame]
        evidence = embedded.get(metric["evidence_id"])
        if (evidence is None or evidence["evidence_type"] != EvidenceType.TRADE_SETUP.value
                or evidence.get("market_time", metric["market_time"]) != metric["market_time"]
                or evidence.get("observed_at", metric["observed_at"]) != metric["observed_at"]):
            raise ValueError("Release-selected setup evidence metadata changed")
        refs[frame] = EvidenceRef(UUID(str(cohort_id)), UUID(metric["evidence_id"]),
                                  EvidenceType.TRADE_SETUP, _stamp(metric["market_time"]),
                                  evidence["payload_sha256"])
    return refs, metrics


def _setup_ref_mapping(ref, payload_sha256, metric):
    return dict(cohort_id=str(ref.cohort_id), evidence_id=str(ref.evidence_id),
                evidence_type=ref.evidence_type.value, market_time=ref.market_time.isoformat(),
                payload_sha256=payload_sha256, observed_at=metric["observed_at"],
                published_at=metric["published_at"])


def _release_setup_refs(cursor, payload, *, cohort_id, security_id, cutoff, frames=None):
    refs, metrics = _embedded_setup_refs(payload, cohort_id=cohort_id, frames=frames)
    resolved = resolve_release_evidence_refs_cursor(
        cursor, tuple(refs.values()), security_id=UUID(str(security_id)), known_by=cutoff,
    )
    return {frame: _setup_ref_mapping(ref, resolved[ref.evidence_id].payload_sha256, metrics[frame])
            for frame, ref in refs.items()}


def _verify_setup_bodies(payload, bodies):
    multi = payload["multi"]
    for frame, setup in multi["setups"].items():
        metric = multi["setup_read_metrics"][frame]
        body = bodies.get(UUID(metric["evidence_id"]))
        if (body is None or body["market_time"] != _stamp(metric["market_time"])
                or body["observed_at"] != _stamp(metric["observed_at"])
                or {key: value for key, value in setup.items() if key != "computed_at"} != body["payload"]):
            raise ValueError("Release-selected setup evidence metadata changed")


def _verified_evidence_bodies(cursor, manifest, payload, *, cohort_id, cutoff):
    """Every evidence row the stored index pins, read back and verified: id, type and payload hash against the
    index, the payload against its stored digest, and each setup against the `multi` section it was published
    in. `compose_evidence` rebuilds the embedded mapping from them. Nothing reads the bodies, so the reader
    verifies them at first load and does not keep them."""
    index = payload["evidence_index"]
    stored = load_release_evidence_bodies_cursor(
        cursor, evidence_expectations(index), cohort_id=cohort_id,
        security_id=UUID(str(manifest["reference"]["security_id"])), provider_tier=manifest["provider_tier"],
        known_by=cutoff,
    )
    _verify_setup_bodies(payload, stored)
    return stored


def _chart_source(manifest, *, cohort_id, snapshot_id):
    """What a chart read needs to compose one interval later: where its bars are and the lineage head to verify
    them against."""
    reference = manifest["reference"]
    return dict(
        cohort_id=str(cohort_id), snapshot_id=str(snapshot_id), provider_tier=manifest["provider_tier"],
        instrument_id=reference["instrument_id"], security_id=str(reference["security_id"]),
        ticker=reference["ticker"], bar_lineage=manifest["bar_lineage"],
        history_source_cohort_id=manifest.get(
            "history_source_cohort_id"
        ),
        history_source_provider_tier=manifest.get(
            "history_source_provider_tier"
        ),
        history_before=manifest.get("history_before"),
        history_scope_chain=manifest.get("history_scope_chain", ()),
    )


def _session_close_summary(summary, snapshots):
    # Embeds each workspace's exact setup reference so the kept summary never resolves
    # a per-ticker workspace or an evidence row when it is read.
    setup_refs = {}
    for snapshot in snapshots:
        refs, metrics = _embedded_setup_refs(
            snapshot.payload, cohort_id=snapshot.cohort_id, frames=("1d",),
        )
        setup_refs[snapshot.snapshot_key] = _setup_ref_mapping(
            refs["1d"], refs["1d"].payload_sha256, metrics["1d"],
        )
    return session_close_snapshot(
        summary,
        source_manifest=dict(summary.source_manifest, setup_evidence_set=mapping_identity(setup_refs)),
        payload=dict(summary.payload, setup_evidence_refs=setup_refs),
    )


@dataclass(frozen=True, slots=True)
class TickerCycle:
    """The in-process result of the evidence half of a ticker cycle: what publishing needs."""

    inputs: object
    projection: object
    summary: object
    pattern_publication: object
    # r203 (REALTIME_V2_TICKER_PAGE_SPLIT DUAL / ON): the pages' slow and fast parts (`ticker_page_split.CycleSplit`),
    # in process only like `summary_charts`; None with the switch OFF (and for a cycle built elsewhere: the
    # publication then splits the pages itself).
    page_parts: object = None


class CycleRehydrationMismatch(ValueError):
    """The cycle rebuilt from durable data is not the one the EQUITY_CYCLE receipt names."""


def _projection_checkpoint(should_stop) -> None:
    if should_stop is not None and should_stop():
        raise TickerProjectionCancelled("ticker cycle was cancelled")


def _project_ticker_cycle(
    database: RealtimeProcessDatabase,
    *,
    state,
    loader,
    scope,
    should_stop,
    shards=None,
):
    """Read-only half shared by compute and rehydration: load the inputs and project the cycle.

    `shards` (R75-v2, compute only): a `TickerProjectionShardPool`; its workers load and project their ticker groups
    while this process loads the full input and computes the screening (`ticker_projection_shards`)."""
    load_inputs = loader.load if loader is not None else load_realtime_screening_input
    # R83-0 (Nov 17): REALTIME_V2_EQUITY_INTRADAY_HISTORY_SESSIONS bounds the 1m/5m/15m history the cycle loads and
    # charts. Unset: no depth is passed anywhere (today's calls, byte-identical). Recovery reads the same switch; a
    # switch changed between the two stages rebuilds another input and fails closed (CycleRehydrationMismatch).
    intraday_depth = intraday_history_depth()
    depth = {} if intraday_depth is None else {"intraday_depth": intraday_depth}
    _projection_checkpoint(should_stop)
    if shards is not None:
        shards.prepare({**scope, **depth})
    with database.transaction(
        read_only=True, dict_cursor=True, isolation_level="REPEATABLE READ",
    ) as cursor:
        _projection_checkpoint(should_stop)
        inputs = load_inputs(cursor, **scope, include_portal_history=True, **depth)
        if intraday_depth is not None:
            logging.getLogger(__name__).info(
                "equity_intraday_history depth=%s cutoff=%s bars=%d",
                intraday_depth.label, inputs.cutoff.isoformat(), len(inputs.bars),
            )
        _projection_checkpoint(should_stop)
        if shards is not None:
            # Each worker loads its own members' calendar and fundamental rows.
            projection = shards.project(inputs, state=state, should_stop=should_stop, **depth)
        else:
            market_events, market_event_coverage = _load_ticker_calendar_inputs(
                cursor, inputs.members, inputs.cutoff,
            )
            fundamental_reports, fundamental_coverage = _load_ticker_fundamental_inputs(
                cursor, inputs.members, inputs.cutoff,
            )
            projection = project_realtime_ticker_workspace(
                inputs, market_events=market_events, market_event_coverage=market_event_coverage,
                fundamental_reports=fundamental_reports, fundamental_coverage=fundamental_coverage,
                state=state, should_stop=should_stop, **depth,
            )
        _projection_checkpoint(should_stop)
        snapshots = projection.snapshots
        if projection.unavailable_members:
            # R15 (Nov 11): once per window, which members got no workspace and why.
            logging.getLogger(__name__).warning(
                "ticker_workspaces_unavailable cutoff=%s count=%d members=%s",
                inputs.cutoff.isoformat(),
                len(projection.unavailable_members),
                "; ".join(
                    f"{item.get('ticker')}:{item.get('stage')}:{str(item.get('reason'))[:160]}"
                    for item in projection.unavailable_members
                ),
            )
            from .fault_journal import emit_fault

            emit_fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="WORKSPACE_SKIPPED",
                       service="equity-scheduler", key="ticker-workspace|" + ",".join(sorted(
                           str(item.get("ticker")) for item in projection.unavailable_members)),
                       message=f"{len(projection.unavailable_members)} members without a workspace",
                       context={"cutoff": inputs.cutoff.isoformat(), "members": [
                           f"{item.get('ticker')}:{item.get('stage')}:{str(item.get('reason'))[:120]}"
                           for item in projection.unavailable_members]})
        summary = produce_realtime_ticker_workspace_summary(
            inputs,
            snapshots,
            projection.summary_charts,
            should_stop=should_stop,
            unavailable_details=projection.unavailable_members,
        )
        # Nov 23 (user): REALTIME_V2_PATTERN_WATCH_HOLD keeps a pattern listed for a few sessions after it was last
        # detected; its state is carried in the publication and read back here (one bounded read, never fails).
        hold_source = (
            load_hold_source_cursor(cursor, inputs, snapshot_relation=SNAPSHOT_RELATION,
                                    identity_relation=SNAPSHOT_IDENTITY_RELATION,
                                    snapshot_type=PATTERN_WATCH_PUBLICATION_VERSION)
            if pattern_watch_hold_mode() != "OFF" else None
        )
        pattern_publication = produce_realtime_pattern_watch_publication(
            inputs,
            snapshots,
            should_stop=should_stop,
            hold_source=hold_source,
            forming=getattr(projection, "pattern_forming", None),
        )
        _projection_checkpoint(should_stop)
    return inputs, projection, summary, pattern_publication


def _materialization_write_groups(projection, inputs):
    """The evidence writes of a cycle: the workspace materializations (they move the evidence-current pointer),
    then the Pattern Watch ones (they do not)."""
    history_policy_sha256 = projection.snapshots[0].source_manifest["history_policy_sha256"]
    for results, pattern_watch in ((projection.materializations, False), (projection.pattern_materializations, True)):
        yield tuple(
            RealtimeEquityMaterializationWrite(
                result=result,
                definition=_ticker_feature_definition(result, history_policy_sha256, pattern_watch=pattern_watch),
                generation=inputs.source_generation,
                update_evidence_current=not pattern_watch,
            )
            for result in results
        )


def _page_split_mode():
    from .ticker_page_split import ticker_page_split_mode

    return ticker_page_split_mode()


def _split_cycle_pages(inputs, projection, *, mode, stage, database=None, should_stop=None):
    """r203: the cycle's page parts (DUAL / ON). With `database` (the compute stage) the slow parts the catalog does
    not hold yet are written now, before publication; rehydration writes nothing (the publication writes what is
    missing). One `ticker_page_split` line per window and stage."""
    from .ticker_page_split import log_window_split, persist_slow_parts, split_cycle_pages

    split = split_cycle_pages(projection.snapshots)
    counts = {}
    if database is not None:
        counts = persist_slow_parts(database, split.parts, cohort_id=inputs.cohort_id, should_stop=should_stop)
    log_window_split(mode, cutoff=inputs.cutoff, pages=len(projection.snapshots), split=split, stage=stage, **counts)
    return split


def compute_realtime_ticker_cycle(
    compute_database: RealtimeProcessDatabase, *, state: TickerProjectionState | None = None,
    loader=None, should_stop=None, split_pages=True, **scope,
) -> TickerCycle:
    """EQUITY_EVIDENCE half: load inputs, project (incrementally with `state`) and persist the
    evidence. Nothing is published. `loader` is the runner's long-lived `ScreeningInputLoader`
    (delta loads); without it every retained bar is re-read. `scope` carries cohort_id, session, cutoff (the
    market boundary), source_generation and optionally `known_by` (when a bar must have been recorded, not
    before the cutoff; default the cutoff), all forwarded unchanged to the loader.

    r203 (REALTIME_V2_TICKER_PAGE_SPLIT DUAL / ON, `split_pages`): the pages are also split and the slow parts the
    catalog does not hold yet are written here, after the evidence (an invalid switch value fails before any
    write). `split_pages=False` (a caller that never publishes the cycle) splits and writes nothing."""
    if not isinstance(compute_database, RealtimeProcessDatabase) or compute_database.process_plan.role is not RealtimeDatabaseRole.COMPUTE:
        raise ValueError("Realtime ticker production requires the target-local COMPUTE role")
    split_mode = _page_split_mode() if split_pages else "OFF"
    inputs, projection, summary, pattern_publication = _project_ticker_cycle(
        compute_database,
        state=state,
        loader=loader,
        scope=scope,
        should_stop=should_stop,
        shards=shard_pool(),
    )
    _projection_checkpoint(should_stop)
    snapshots = projection.snapshots
    _verify_ticker_evidence_parity(projection)
    for writes in _materialization_write_groups(projection, inputs):
        for offset in range(0, len(writes), TICKER_EVIDENCE_CHUNK_SIZE):
            _projection_checkpoint(should_stop)
            with compute_database.transaction() as cursor:
                persist_realtime_equity_materialization_batch_cursor(
                    cursor, writes[offset:offset + TICKER_EVIDENCE_CHUNK_SIZE],
                )
    generation = projection.screening_generation
    if generation is not None:
        _projection_checkpoint(should_stop)
        _require_workspace_generation(inputs, snapshots, generation)
        with compute_database.transaction() as cursor:
            persist_screening_generation_cursor(cursor, generation)
        # Persisted: do not keep its megabytes of lineage alive until the publication half runs.
        projection = replace(projection, screening_generation=None)
    if split_mode == "OFF":
        return TickerCycle(inputs, projection, summary, pattern_publication)
    _projection_checkpoint(should_stop)
    page_parts = _split_cycle_pages(inputs, projection, mode=split_mode, stage="compute",
                                    database=compute_database, should_stop=should_stop)
    return TickerCycle(inputs, projection, summary, pattern_publication, page_parts)


def _require_workspace_generation(inputs, snapshots, generation):
    """The screening generation the compute stage persists is the one the cycle's workspaces name: it must be
    COMPLETE for exactly this cohort, tier and session, generated no later than the cutoff, and its manifest
    generation digest must be the `context.cohort.generation` every workspace embeds. The reader's current
    mode (and the screening readers) resolve the cohort through it."""
    if (
        generation.status != "COMPLETE" or generation.cohort_id != inputs.cohort_id
        or generation.provider_tier != inputs.provider_tier or generation.session_date != inputs.session
        or generation.generated_at > inputs.cutoff or len(generation.rows) != len(inputs.members)
        or generation.expected_members != len(inputs.members)
        or any(snapshot.payload["context"]["cohort"]["generation"] != generation.manifest["generation"]
               for snapshot in snapshots)
    ):
        raise ValueError("Ticker screening generation does not match the cycle's workspaces")


def rehydrate_realtime_ticker_cycle(
    publication_database: RealtimeProcessDatabase, *, input_sha256: str, universe_sha256: str,
    should_stop=None, **scope,
) -> TickerCycle:
    """PORTAL_PUBLISH recovery when the in-process hand-off is gone (a restart between the two stages).

    Rebuilds the cycle EQUITY_EVIDENCE computed from durable rows only, read-only under the PUBLICATION
    role: a stateless full load (the same `scope`, in particular `known_by` = the window deadline, so a bar
    recorded after the window is invisible) and a cold projection. It is deterministic, and the durable
    state proves it: the rebuilt input and universe identities must equal the ones the EQUITY_CYCLE receipt
    names, and every evidence row the rebuilt materializations name must be persisted with the identity they
    imply (a different build or policy would name evidence that was never written). Otherwise
    CycleRehydrationMismatch: fail closed, nothing is published from a cycle the evidence stage did not
    compute. Nothing is written. The cost is a cold projection (about 1.3 s per ticker on the quiet
    reference machine); the long-lived loader and projection state are deliberately not touched, since the
    window may be older than what they hold."""
    if not isinstance(publication_database, RealtimeProcessDatabase) or publication_database.process_plan.role is not RealtimeDatabaseRole.PUBLICATION:
        raise ValueError("Realtime ticker rehydration requires the target-local PUBLICATION role")
    split_mode = _page_split_mode()
    inputs, projection, summary, pattern_publication = _project_ticker_cycle(
        publication_database,
        state=None,
        loader=None,
        scope=scope,
        should_stop=should_stop,
    )
    _projection_checkpoint(should_stop)
    if inputs_sha256(inputs) != input_sha256 or reference_set(inputs.members)["sha256"] != universe_sha256:
        raise CycleRehydrationMismatch("the rebuilt cycle is not the one the EQUITY_CYCLE receipt names")
    try:
        with publication_database.transaction(read_only=True, dict_cursor=True) as cursor:
            for writes in _materialization_write_groups(projection, inputs):
                _projection_checkpoint(should_stop)
                verify_realtime_equity_materializations_persisted_cursor(cursor, writes)
    except ValueError as error:
        raise CycleRehydrationMismatch(str(error)) from error
    generation = projection.screening_generation
    if generation is not None:
        _require_workspace_generation(inputs, projection.snapshots, generation)
        projection = replace(projection, screening_generation=None)
    if split_mode == "OFF":
        return TickerCycle(inputs, projection, summary, pattern_publication)
    # r203: the same deterministic split; nothing is written here (the publication writes missing slow parts).
    return TickerCycle(inputs, projection, summary, pattern_publication,
                       _split_cycle_pages(inputs, projection, mode=split_mode, stage="rehydrate"))


def publish_realtime_ticker_cycle(
    publication_database: RealtimeProcessDatabase, cycle: TickerCycle, *, receipt=None, session_close=False,
):
    """PORTAL_PUBLISH half: persist the cycle's snapshots and publish the release for `receipt`."""
    if not isinstance(publication_database, RealtimeProcessDatabase) or publication_database.process_plan.role is not RealtimeDatabaseRole.PUBLICATION:
        raise ValueError("Realtime ticker persistence requires the target-local PUBLICATION role")
    with publication_database.transaction() as cursor:
        published, kept = persist_realtime_ticker_cycle_cursor(
            cursor,
            cycle,
            session_close=session_close,
        )
        if receipt is not None:
            publish_portal_release_cursor(cursor, receipt, published)
            if session_close:
                publish_portal_release_cursor(
                    cursor, receipt, kept, release_class=RELEASE_CLASS_SESSION_CLOSE,
                    session_date=portal_session_date(cycle.summary),
                )
    return cycle.projection.snapshots


def _ticker_quotes_snapshot(cycle):
    """r202 (Dec 1): the window's TICKER_QUOTES_V1 when REALTIME_V2_TICKER_QUOTES_SNAPSHOT=ON, else None (unset / OFF:
    nothing is built). A build that fails is logged and skipped - the publication never depends on it; the API then
    finds no snapshot in the release and reads the payloads as before."""
    from .ticker_projection import produce_realtime_ticker_quotes_snapshot, ticker_quotes_snapshot_enabled

    if not ticker_quotes_snapshot_enabled():
        return None
    try:
        return produce_realtime_ticker_quotes_snapshot(cycle.inputs, cycle.projection.snapshots, cycle.summary)
    except Exception:  # noqa: BLE001 - a read model never fails the publication it describes
        logging.getLogger(__name__).warning("TICKER_QUOTES_SNAPSHOT_SKIPPED cutoff=%s",
                                            getattr(cycle.inputs, "cutoff", None), exc_info=True)
        return None


def _persist_page_parts_cursor(cursor, cycle: TickerCycle, *, mode):
    """r203 (REALTIME_V2_TICKER_PAGE_SPLIT DUAL / ON), inside the publication transaction: the slow parts the catalog
    does not hold (normally none: the compute stage wrote them; a rehydrated or retried cycle writes them here), then
    per page its fast part and - DUAL, or a page whose split failed - the full page. Returns the pages as the release
    names them: ON names a split page by its parts (`RealtimeSplitPagePublication`, entry `representation: SPLIT`),
    DUAL and a failed split name the full page."""
    from .ticker_page_split import (
        WORKSPACE_SNAPSHOT_TYPE, RealtimeSplitPagePublication, log_window_split, split_cycle_pages,
        stored_snapshot_ids_cursor, unique_slow_parts,
    )

    snapshots = cycle.projection.snapshots
    split = cycle.page_parts
    if split is None:  # a cycle built without its parts (another caller, or the switch turned on in between)
        split = split_cycle_pages(snapshots)
    by_page = split.by_page()
    parts = {}
    for snapshot in snapshots:
        part = by_page.get(str(snapshot.snapshot_id)) if snapshot.snapshot_type == WORKSPACE_SNAPSHOT_TYPE else None
        if part is not None and (part.page.snapshot_key, part.page.payload_sha256,
                                 part.page.source_manifest_sha256) == (
                snapshot.snapshot_key, snapshot.payload_sha256, snapshot.source_manifest_sha256):
            parts[str(snapshot.snapshot_id)] = part
    slow = unique_slow_parts(parts.values())
    stored = stored_snapshot_ids_cursor(cursor, slow)
    missing = [snapshot_id for snapshot_id in sorted(slow) if snapshot_id not in stored]
    for snapshot_id in missing:
        persist_portal_snapshot_cursor(cursor, slow[snapshot_id])
    published = []
    for snapshot in snapshots:
        part = parts.get(str(snapshot.snapshot_id))
        if part is None or mode == "DUAL":
            persist_portal_snapshot_cursor(cursor, snapshot)
        if part is not None:
            persist_portal_snapshot_cursor(cursor, part.fast)
        published.append(RealtimeSplitPagePublication.of(part) if part is not None and mode == "ON" else snapshot)
    full_pages = sum(1 for snapshot in snapshots if str(snapshot.snapshot_id) not in parts or mode == "DUAL")
    log_window_split(mode, cutoff=getattr(cycle.inputs, "cutoff", None), pages=len(snapshots), split=split,
                     stage="publish", fast_rows=len(parts), full_pages=full_pages, slow_parts=len(slow),
                     slow_new=len(missing))
    return tuple(published)


def persist_realtime_ticker_cycle_cursor(cursor, cycle: TickerCycle, *, session_close=False):
    # r203: REALTIME_V2_TICKER_PAGE_SPLIT is read first, so an invalid value fails before any write; OFF (unset) writes
    # and returns exactly what it did before.
    split_mode = _page_split_mode()
    snapshots, summary = cycle.projection.snapshots, cycle.summary
    pattern_publication = cycle.pattern_publication
    quotes = _ticker_quotes_snapshot(cycle)
    if split_mode == "OFF":
        for snapshot in snapshots:
            persist_portal_snapshot_cursor(cursor, snapshot)
        pages = snapshots
    else:
        pages = _persist_page_parts_cursor(cursor, cycle, mode=split_mode)
    if session_close:
        kept = (
            persist_portal_snapshot_cursor(
                cursor,
                summary,
                retention=RETENTION_HOT_AND_KEPT,
                kept_snapshot=_session_close_summary(summary, snapshots),
            ),
            persist_portal_snapshot_cursor(
                cursor,
                pattern_publication,
                retention=RETENTION_HOT_AND_KEPT,
            ),
        )
    else:
        persist_portal_snapshot_cursor(cursor, summary)
        persist_portal_snapshot_cursor(cursor, pattern_publication)
        kept = ()
    if quotes is None:
        return (*pages, summary, pattern_publication), kept
    # r202: hot only, in the intraday release with the workspaces it describes (a session-close release keeps none).
    persist_portal_snapshot_cursor(cursor, quotes)
    return (*pages, summary, pattern_publication, quotes), kept


def materialize_realtime_ticker_workspace(
    compute_database: RealtimeProcessDatabase,
    publication_database: RealtimeProcessDatabase,
    *,
    receipt=None,
    session_close=False,
    state: TickerProjectionState | None = None,
    **scope,
):
    """Evidence then publication in one call. `state` is the runner's long-lived incremental state;
    omitting it recomputes everything."""
    if not isinstance(compute_database, RealtimeProcessDatabase) or compute_database.process_plan.role is not RealtimeDatabaseRole.COMPUTE:
        raise ValueError("Realtime ticker production requires the target-local COMPUTE role")
    if not isinstance(publication_database, RealtimeProcessDatabase) or publication_database.process_plan.role is not RealtimeDatabaseRole.PUBLICATION:
        raise ValueError("Realtime ticker persistence requires the target-local PUBLICATION role")
    cycle = compute_realtime_ticker_cycle(compute_database, state=state, **scope)
    return publish_realtime_ticker_cycle(
        publication_database, cycle, receipt=receipt, session_close=session_close,
    )


def _load_ticker_calendar_inputs(cursor, members, cutoff):
    security_ids = [str(member["security_id"]) for member in members]
    cursor.execute(
        "SELECT DISTINCT ON (source, event_key) revision_id, security_id, event_key, event_type, "
        "event_date, announced_at, event_timezone, time_precision, status, source, observed_at, "
        "received_at, valid_until, payload_sha256 FROM ref.market_event_revisions AS event "
        "WHERE (security_id IS NULL OR security_id=ANY(%s::uuid[])) AND observed_at<=%s "
        "AND received_at<=%s AND valid_until>%s AND NOT EXISTS (SELECT 1 FROM ref.market_event_revisions AS newer "
        "WHERE newer.supersedes_revision_id=event.revision_id AND newer.observed_at<=%s) "
        "ORDER BY source, event_key, observed_at DESC, revision_id",
        (security_ids, cutoff, cutoff, cutoff, cutoff),
    )
    events = tuple(dict(row) for row in cursor.fetchall())
    cursor.execute(
        "SELECT DISTINCT ON (source, event_type, security_id, window_start, window_end) "
        "coverage_id, security_id, event_type, window_start, window_end, source, verdict, "
        "checked_at, valid_until, evidence_sha256 FROM ref.market_event_coverage "
        "WHERE (security_id IS NULL OR security_id=ANY(%s::uuid[])) AND checked_at<=%s "
        "AND valid_until>%s ORDER BY source, event_type, security_id, window_start, window_end, "
        "checked_at DESC, coverage_id",
        (security_ids, cutoff, cutoff),
    )
    return events, tuple(dict(row) for row in cursor.fetchall())


def _load_ticker_fundamental_inputs(cursor, members, cutoff):
    security_ids = [str(member["security_id"]) for member in members]
    cursor.execute(
        "SELECT report_id, security_id, security_revision_id, cik, accession_number, form_type, "
        "timeframe, fiscal_year, fiscal_quarter, period_end, filing_date, availability_time, "
        "observed_at, source, source_key, metrics, payload_sha256, quality_codes "
        "FROM ref.fundamental_reports WHERE security_id=ANY(%s::uuid[]) "
        "AND availability_time<=%s AND observed_at<=%s "
        "ORDER BY security_id, availability_time DESC, period_end DESC, report_id",
        (security_ids, cutoff, cutoff),
    )
    reports = tuple(dict(row) for row in cursor.fetchall())
    cursor.execute(
        "SELECT DISTINCT ON (security_id, source, window_start, window_end) coverage_id, "
        "security_id, window_start, window_end, source, report_count, response_sha256, "
        "checked_at, valid_until FROM ref.fundamental_report_coverage "
        "WHERE security_id=ANY(%s::uuid[]) AND checked_at<=%s AND valid_until>%s "
        "ORDER BY security_id, source, window_start, window_end, checked_at DESC, coverage_id",
        (security_ids, cutoff, cutoff),
    )
    return reports, tuple(dict(row) for row in cursor.fetchall())


def _stamp(value):
    return _utc(value if isinstance(value, datetime) else datetime.fromisoformat(value), "stored ticker clock")


def _running_session(calendar, generated_at):
    """B7/G98 (Nov 6): the session a publication was generated in, while that session is open; None otherwise.

    Intraday publications carry the previous close as their daily quote, so the quote date alone always reported the
    last close as current and the portal never followed the running session."""
    if generated_at is None:
        return None
    stamp = _stamp(generated_at)
    day = str(stamp.date())
    if not calendar.is_session(day):
        return None
    opens = calendar.session_open(day).to_pydatetime()
    closes = calendar.session_close(day).to_pydatetime()
    return day if opens <= stamp < closes else None


# Nov 25 (live): a bar is due at its boundary, but it is in a publication only after the Equity window that holds it
# publishes: about 50-55 s later, 73-107 s at the :00 / :30 cutoffs and 122-180 s on a cold window after a restart.
# Compared with the boundary itself, every 30m bar (and 1h at :30) read STALE for a minute or two after each :00 / :30
# and the ticker banner showed "STALE DATA ... 0 sessions behind" while nothing was late.
# REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS (API role): unset, blank, OFF or 0 = every Ticker Workspace freshness
# label exactly as before. N (1..300) = a bar that is due but was due less than N seconds ago is READY: the read is
# fresh when its market time reaches the watermark N seconds earlier. A bar older than that is STALE as before,
# counted against the current watermark. The "ahead of the provider-qualified watermark" refusal never moves.
# At most 300 s, so no more than one 5m bar can be pending. Anything else raises (here and when the repository starts).
PUBLICATION_GRACE_SWITCH = "REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS"
MAX_PUBLICATION_GRACE_SECONDS = 300


def publication_grace_seconds(environ=None) -> int:
    import os
    import re

    raw = (os.environ if environ is None else environ).get(PUBLICATION_GRACE_SWITCH)
    value = (raw or "").strip().upper()
    if value in ("", "OFF"):
        return 0
    if re.fullmatch(r"[0-9]{1,3}", value) is None or int(value) > MAX_PUBLICATION_GRACE_SECONDS:
        raise ValueError(
            f"{PUBLICATION_GRACE_SWITCH} must be OFF or whole seconds 0-{MAX_PUBLICATION_GRACE_SECONDS}, not {raw!r}"
        )
    return int(value)


def _availability(market_time, cutoff, interval, provider_tier):
    if provider_tier not in {"MASSIVE_ADVANCED", "MASSIVE_DEVELOPER"}:
        raise ValueError("Ticker availability requires a supported provider tier")
    delay = (
        DEVELOPER_DELAY_MINUTES
        if provider_tier == "MASSIVE_DEVELOPER"
        else 0
    )
    expected = latest_expected_market_time(
        cutoff - timedelta(minutes=delay),
        interval,
    )
    actual = _stamp(market_time)
    if actual > expected:
        raise TickerPublicationUnavailable(
            "Ticker source is ahead of the provider-qualified watermark: "
            f"interval={interval} actual={actual.isoformat()} expected={expected.isoformat()}"
        )
    grace = publication_grace_seconds()
    if grace:
        minimum = latest_expected_market_time(
            cutoff - timedelta(minutes=delay) - timedelta(seconds=grace),
            interval,
        )
        # Due within the allowance (or current): READY against the earlier watermark, so 0 sessions behind.
        state = (
            staleness_state(actual, minimum, is_fresh=True)
            if actual >= minimum
            else staleness_state(actual, expected, is_fresh=False)
        )
        return dict(state, expected_market_time=expected.isoformat(),
                    minimum_fresh_market_time=minimum.isoformat(), publication_grace_seconds=grace)
    state = staleness_state(actual, expected, is_fresh=actual == expected)
    return dict(state, expected_market_time=expected.isoformat())


def _carries_running_close(payload):
    """Nov 25 (r186): every overview row of the summary shows the running session's quote as its close (the rows
    then name the completed session of their open / high / low / volume in `bar_date`). Without the key - the switch
    OFF, a closed session, or any row still on yesterday's close - the summary is read exactly as before."""
    overview = payload.get("overview") or ()
    return bool(overview) and all(item.get("bar_date") for item in overview)


def _running_close_market_time(payload, members):
    """The market time of a running-close summary's prices: the oldest quote of the member workspaces the rows were
    built from, as stored. None (keep the 1d basis) when a row's session differs from its workspace quote's, or the
    quotes are not between the 1d chart's time and the summary's own generation."""
    quotes = {item["ticker"]: item.get("quote") for item in members}
    stamps = []
    for item in payload["overview"]:
        quote = quotes.get(item["ticker"])
        if not quote or not quote.get("as_of") or str(quote.get("trade_date")) != str(item.get("date")):
            return None
        stamps.append((_stamp(quote["as_of"]), quote["as_of"]))
    oldest, newest = min(stamps), max(stamps)
    if not _stamp(payload["market_time"]) < oldest[0] or newest[0] > _stamp(payload["generated_at"]):
        return None
    return oldest[1]


def _reference_matches(reference, rows):
    # G97 (Nov 6): routine reference refreshes leave overlapping validity windows, so more than one revision can be
    # current at a cutoff (AAPL: Nov 2 and Nov 6; new members: three each). The publication is valid when the
    # revision it was built from is one of them, with the same payload; requiring exactly one refused every page.
    return any(
        str(row["revision_id"]) == str(reference["security_revision_id"])
        and row["payload_sha256"] == reference["payload_sha256"]
        for row in rows
    )


def _retained_read_state(reference_current, action_drift):
    warnings = {}
    if not reference_current:
        warnings["reference"] = "Security reference is not current; displaying the retained publication."
    if action_drift:
        warnings["actions"] = "Corporate-action evidence changed; displaying the retained publication."
    return dict(read_mode="RETAINED", execution_permission=False, provider_fetch_performed=False,
                reference_status="CURRENT" if reference_current else "UNAVAILABLE",
                action_status="CHANGED" if action_drift else "CURRENT",
                current_data_available=reference_current and not action_drift, section_warnings=warnings)


def _reference_set_matches(expected, rows):
    # G97b (Nov 6): with overlapping validity windows a security can have several current revisions. Each expected
    # reference must be one of its security's current revisions (same ticker and payload), and the set of securities
    # must be exactly the expected one.
    current = {}
    for item in rows:
        current.setdefault(str(item["security_id"]), set()).add(
            (item["ticker"], str(item["revision_id"]), item["payload_sha256"]))
    if {str(item["security_id"]) for item in expected} != set(current):
        return False
    return all(
        (item["ticker"], str(item["security_revision_id"]), item["payload_sha256"]) in current[str(item["security_id"])]
        for item in expected
    )


def _with_retained_state(payload, read_state):
    if read_state is None:
        return payload
    result = deepcopy(payload)
    result["_retained_read_state"] = read_state
    return result


def _read_availability(
    market_time,
    cutoff,
    interval,
    read_state,
    provider_tier,
):
    state = _availability(
        market_time,
        cutoff,
        interval,
        provider_tier,
    )
    if read_state is not None and not read_state["current_data_available"]:
        state["status"] = "UNAVAILABLE"
    return state


def _latest_closing_session(sessions):
    available = list(sessions["sessions"])
    if not sessions.get("current_is_session_close"):
        available = [
            session
            for session in available
            if session != sessions.get("current_session")
        ]
    return available[-1] if available else None


QUOTE_BY_INSTRUMENT_SWITCH = "REALTIME_V2_API_QUOTE_BY_INSTRUMENT"

# The stored-quote read of `_store_quote` with two more conditions that select the same rows: the instruments that
# ever carried the ticker (index idx_rt_bar_revision_key_end) and observations from the session's own day (partition
# pruning; a session's bars are observed on that day). The ticker and session filters stay, so a reused symbol
# cannot bring another security's bars.
STORE_QUOTE_BY_INSTRUMENT_SQL = (
    "SELECT close_price, bar_end FROM rt.bar_revisions "
    "WHERE instrument_id IN (SELECT i.instrument_id FROM ref.security_revisions s "
    "JOIN rt.instruments i ON i.security_id=s.security_id WHERE s.ticker=%s) "
    "AND ticker=%s AND provider_tier='MASSIVE_ADVANCED' AND interval='5m' "
    "AND adjustment_basis='RAW_UNADJUSTED' AND session_scope='RTH' AND is_final "
    "AND session_date=%s AND bar_end<=%s AND observed_at<=%s "
    "AND observed_at>=(%s::date)::timestamp AT TIME ZONE 'UTC' "
    "ORDER BY bar_end DESC, observed_at DESC LIMIT 1"
)
# The stored-quote read of `_store_quote` with the switch OFF (parameters: ticker, session, cutoff, cutoff).
STORE_QUOTE_SQL = (
    "SELECT close_price, bar_end FROM rt.bar_revisions "
    "WHERE ticker=%s AND provider_tier='MASSIVE_ADVANCED' AND interval='5m' "
    "AND adjustment_basis='RAW_UNADJUSTED' AND session_scope='RTH' AND is_final "
    "AND session_date=%s AND bar_end<=%s AND observed_at<=%s "
    "ORDER BY bar_end DESC, observed_at DESC LIMIT 1"
)


def _chart_period(result, period, cutoff):
    """The chart points of `period`, counted back from the last point's day."""
    if period not in PERIOD_DAYS:
        raise ValueError("Unsupported ticker chart period")
    boundary = datetime.fromtimestamp(result[-1]["time"], cutoff.tzinfo) - timedelta(days=PERIOD_DAYS[period])
    boundary = boundary.replace(hour=0, minute=0, second=0, microsecond=0)
    return [point for point in result if point["time"] >= boundary.timestamp()]


def _store_quote_value(quote, row, running):
    """The quote `_store_quote` answers for a stored 5m close `row` of the running session."""
    price = float(row["close_price"])
    base = float(quote["price"])
    return dict(
        quote,
        price=price,
        as_of=_stamp(row["bar_end"]).isoformat(),
        trade_date=running,
        source="5m_store",
        previous_close=base,
        change=round(price - base, 4),
        change_percent=round((price / base - 1) * 100, 2) if base else None,
    )


LIVE_1M_QUOTES_SWITCH = "REALTIME_V2_API_LIVE_1M_QUOTES"

# Dec 1 (r202 read): the running session from its final 1-minute bars. One statement for any number of instruments
# (the batch read passes every member, the per-ticker read one): per instrument the session's final RTH 1m bars known by
# the read clock, from rt.bar_head through its primary key (instrument, interval, bar start), aggregated to the day's
# bar so far - first open, high, low, last close, volume, bar count, first bar start and last bar end. Parameters:
# instrument ids, session date, session open, read clock, read clock. An instrument without such a bar has no row.
LIVE_1M_SQL = (
    "SELECT member.position, minute.minute_bars, minute.open_price, minute.high_price, minute.low_price, "
    "minute.close_price, minute.volume, minute.first_bar_start, minute.bar_end "
    "FROM unnest(%s::bigint[]) WITH ORDINALITY AS member(instrument_id, position) "
    "CROSS JOIN LATERAL (SELECT count(*) AS minute_bars, "
    "(array_agg(head.open_price ORDER BY head.bar_start))[1] AS open_price, "
    "max(head.high_price) AS high_price, min(head.low_price) AS low_price, "
    "(array_agg(head.close_price ORDER BY head.bar_start DESC))[1] AS close_price, "
    "sum(head.volume) AS volume, min(head.bar_start) AS first_bar_start, max(head.bar_end) AS bar_end "
    "FROM rt.bar_head AS head WHERE head.instrument_id=member.instrument_id AND head.interval='1m' "
    "AND head.session_scope='RTH' AND head.adjustment_basis='RAW_UNADJUSTED' "
    "AND head.provider_tier='MASSIVE_ADVANCED' AND head.is_final AND head.session_date=%s "
    "AND head.bar_start>=%s AND head.bar_end<=%s AND head.observed_at<=%s) AS minute "
    "WHERE minute.minute_bars>0 ORDER BY member.position"
)


def live_1m_quotes_enabled(environ=None) -> bool:
    """`REALTIME_V2_API_LIVE_1M_QUOTES` (API role, read when the repository starts): unset, blank or OFF = every quote
    and closing-session answer exactly as before. ON = during an open XNYS session a quote is the newer of today's
    answer and the newest final RTH 1-minute bar (`source="1m_live"`, with the day's bar so far in `session_bar`), and
    the All Tickers / Pattern Watch session lists name `running_session`. Anything else raises (refuses the start)."""
    import os

    raw = (os.environ if environ is None else environ).get(LIVE_1M_QUOTES_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{LIVE_1M_QUOTES_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def _session_bounds(running):
    """(open, close) in UTC of the XNYS session `running` (ISO date)."""
    calendar = exchange_calendars.get_calendar("XNYS")
    return (_stamp(calendar.session_open(running).to_pydatetime()),
            _stamp(calendar.session_close(running).to_pydatetime()))


def _live_1m_quote_value(answer, row, running, bounds):
    """Dec 1 (r202): the quote served for `answer` (the publication's quote or its 5m_store answer) when the running
    session's newest final 1-minute bar `row` (a LIVE_1M_SQL row) is newer; None keeps `answer`.

    Never over a closed session's quote or a quote from a later session; the change is measured from the same base
    the answer uses (a quote of an earlier session: its price, the previous close; one of the running session: its
    previous close). Any missing or odd input keeps the answer."""
    if row is None or answer is None:
        return None
    session_open, session_close = bounds
    trade_date = str(answer.get("trade_date"))
    as_of = _stamp(answer["as_of"])
    if trade_date > running:
        return None
    if trade_date == running:
        if as_of >= session_close:  # the running session's close is never replaced
            return None
        base = answer.get("previous_close")
    else:
        base = answer.get("price")
    bar_end = _stamp(row["bar_end"])
    first = _stamp(row["first_bar_start"])
    if (base is None or not float(base) > 0 or not bar_end > as_of or bar_end > session_close
            or first < session_open or int(row["minute_bars"]) < 1):
        return None
    from .ticker_forming_bar import FormingBucket, aggregate_forming_bar

    # The day's bar so far, by the forming daily bar's rules (`aggregate_forming_bar`: rounding, exact volume sum).
    day = aggregate_forming_bar(
        FormingBucket("1d", session_open, session_close, session_open, session_close, session_open),
        [dict(bar_start=first, bar_end=bar_end, open_price=row["open_price"], high_price=row["high_price"],
              low_price=row["low_price"], close_price=row["close_price"], volume=row["volume"])],
    )
    price, base = float(row["close_price"]), float(base)
    if day is None or not price > 0:
        return None
    return dict(
        answer,
        price=price,
        as_of=bar_end.isoformat(),
        trade_date=running,
        source="1m_live",
        previous_close=base,
        change=round(price - base, 4),
        change_percent=round((price / base - 1) * 100, 2),
        # Today's open, high, low and volume up to the same minute: before the first 5m publication the session bars
        # still hold the last session's.
        session_bar=dict(day, minute_bars=int(row["minute_bars"])),
    )


_IDENTITY_COLUMNS = "SELECT snapshot.snapshot_id, snapshot.payload_sha256, snapshot.source_manifest_sha256, "
_SPLIT_IDENTITY_COLUMNS = (
    "SELECT (snapshot.payload->'split'->>'page_snapshot_id') AS snapshot_id, "
    "snapshot.payload->'split'->>'page_payload_sha256' AS payload_sha256, snapshot.source_manifest_sha256, "
)


def _snapshot_identity_statement(read_mode, *, many=False, split=False):
    """The identity read of `_snapshot_identity` (one member: key and snapshot `=%s`). Nov 28 (P1-3): `many` reads
    the same columns for a set of members in one statement (key and snapshot `=ANY(...)`, plus the key itself).

    r203: `split` reads a page published by its parts from its fast part (type TICKER_PAGE_FAST_V1, id
    `fast_snapshot_id(page)`): the fast part holds the page manifest and quote, and its `split` header names the page
    id and digest, which the read returns as `snapshot_id` / `payload_sha256` (`_load_snapshot` then proves them by
    composing the page). The statement is otherwise the same."""
    statement = (
        (_SPLIT_IDENTITY_COLUMNS if split else _IDENTITY_COLUMNS) +
        "snapshot.generated_at, snapshot.provider_tier, snapshot.source_generation, "
        "manifest.manifest_id AS cohort_manifest_id, "
        "manifest.manifest_sha256 AS cohort_manifest_sha256, "
        "history_binding.binding_sha256 AS history_binding_sha256, "
        "snapshot.source_manifest->'reference' AS reference, "
        "snapshot.source_manifest->>'version' AS manifest_version, "
        "snapshot.source_manifest->>'cohort_id' AS manifest_cohort_id, "
        "snapshot.source_manifest->>'source_manifest_sha256' AS manifest_cohort_sha256, "
        "snapshot.source_manifest->>'history_binding_sha256' "
        "AS manifest_history_binding_sha256, "
        "snapshot.source_manifest->>'provider_tier' AS manifest_provider_tier, "
        "(snapshot.source_manifest->>'source_generation')::integer AS manifest_source_generation, "
        "snapshot.source_manifest->>'identity_continuity_sha256' "
        "AS manifest_identity_continuity_sha256, "
        "snapshot.source_manifest->>'known_by' AS manifest_known_by, "
        "snapshot.source_manifest->'history_scope_chain' "
        "AS manifest_history_scope_chain "
        ", snapshot.source_manifest->'reconstruction' AS reconstruction, snapshot.session_date, "
        "snapshot.payload->'quote'->>'as_of' AS market_time "
        + (", snapshot.snapshot_key AS batch_snapshot_key " if many else "") +
        "FROM " + SNAPSHOT_RELATION + " "
        "JOIN rt.cohorts AS cohort ON cohort.cohort_id=snapshot.cohort_id "
        "JOIN rt.subscription_manifests AS manifest ON manifest.manifest_id=cohort.manifest_id "
        "LEFT JOIN rt.cohort_history_bindings AS history_binding "
        "ON history_binding.target_cohort_id=cohort.cohort_id "
        + (_CURRENT_SCREENING_JOIN if read_mode == "current" else "") +
        "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_key"
        + ("=ANY(%s::text[]) " if many else "=%s ") +
        "AND snapshot.generated_at<=%s AND cohort.created_at<=%s AND cohort.effective_at<=%s "
        "AND manifest.created_at<=%s "
    )
    if read_mode == "current":
        statement += "AND screening.generated_at<=%s AND snapshot.provider_tier=screening.provider_tier "
    return statement + (" AND snapshot.snapshot_id=ANY(%s::uuid[])" if many else " AND snapshot.snapshot_id=%s")


class _BatchReadContext(local):
    """Nov 28 (P1-3): set while this thread runs a set-based batch read (`ticker_batch_reads`): every read the
    repository makes then uses the batch's one transaction, and the source-manifest identity of equal inputs is
    computed once per batch. Never set outside a batch read."""

    cursor = None
    manifest_identity = None


_NO_BATCH = _BatchReadContext()


def quote_by_instrument_enabled(environ=None) -> bool:
    """`REALTIME_V2_API_QUOTE_BY_INSTRUMENT`: unset, blank or OFF keeps the stored-quote query as it was; ON reads the
    same rows through the instrument index. Anything else raises."""
    import os

    raw = (os.environ if environ is None else environ).get(QUOTE_BY_INSTRUMENT_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{QUOTE_BY_INSTRUMENT_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


# ---- r203 (Dec 1): pages published by their parts (`ticker_page_split`) - the read side
#
# A release entry `(TICKER_WORKSPACE_V1, T) -> P, representation SPLIT` names the page P; its fast part is the catalog
# row `fast_snapshot_id(P)` (the page manifest, the fast leaves, a `split` header naming P, its digest and the slow
# part), its slow part the row the header names. A reader composes the page and checks it: both parts' stored digests,
# the header against them, the composed digest against the header and the page id rebuilt from the fast part's
# manifest digest and the composed digest against P. Any missing part or mismatch: the page is unavailable (never a
# substitute). A reader holding only P (a pin, a summary member, a closing view) finds the fast part by its id.

@contextmanager
def _read_savepoint(cursor):
    """A savepoint around an optional read (the parts of a page loaded in full), so a failing statement leaves the
    reader's transaction usable."""
    cursor.execute("SAVEPOINT ticker_page_split")
    try:
        yield
    except BaseException:
        cursor.execute("ROLLBACK TO SAVEPOINT ticker_page_split")
        cursor.execute("RELEASE SAVEPOINT ticker_page_split")
        raise
    cursor.execute("RELEASE SAVEPOINT ticker_page_split")


class _PartsUnavailable(LookupError):
    """A page's parts are missing or do not compose to it; `reason` is a short code for the log."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


@dataclass(slots=True)
class _SlowPart:
    """A verified slow part (body as read back from jsonb) and, once a page composed from it has loaded, what that
    first load verified: the setup evidence digests by evidence id (None until then). r204: `texts` keeps the
    canonical text of each slow subtree no fast leaf touches (`ticker_page_split.jsonb_composed_sha256`), so a page
    composed from this part is proven without serializing the part again. The body is never changed or handed out
    uncopied (`_load_snapshot` deep-copies the page; summary members are only read)."""

    snapshot_id: str
    payload: dict
    manifest_sha256: str
    payload_sha256: str
    generated_at: datetime
    evidence_digests: dict | None = None
    texts: dict = field(default_factory=dict)


_SLOW_PART_SQL = (
    "SELECT snapshot.snapshot_id, snapshot.cohort_id, snapshot.provider_tier, snapshot.snapshot_type, "
    "snapshot.snapshot_key, snapshot.source_generation, snapshot.source_manifest_sha256, snapshot.payload_sha256, "
    "snapshot.generated_at, snapshot.source_manifest, snapshot.payload FROM " + SNAPSHOT_RELATION + " "
    "WHERE snapshot.snapshot_id=ANY(%s::uuid[]) AND snapshot.cohort_id=%s AND snapshot.snapshot_type=%s "
    "AND snapshot.generated_at<=%s"
)
_FAST_PARTS_SQL = (
    "SELECT snapshot.snapshot_id, snapshot.snapshot_key, snapshot.provider_tier, snapshot.source_generation, "
    "snapshot.source_manifest_sha256, snapshot.payload_sha256, snapshot.generated_at, snapshot.source_manifest, "
    "snapshot.payload FROM " + SNAPSHOT_RELATION + " "
    "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_id=ANY(%s::uuid[]) "
    "AND snapshot.generated_at<=%s"
)


def _jsonb_slow_digest(payload, fast_payload, texts, expected):
    """r204: `canonical_sha256` of a slow body read back from jsonb, assembled along the fast part's paths (fills
    `texts`). No fast part, a body json.dumps refuses, or any result other than `expected` -> the body is hashed as
    before (`canonical_sha256` decides; the kept texts are dropped)."""
    from .ticker_page_split import PageSplitError, jsonb_slow_sha256

    if fast_payload is not None:
        try:
            digest = jsonb_slow_sha256(payload, fast_payload, texts)
        except (TypeError, ValueError, PageSplitError):
            digest = None
        if digest == expected:
            return digest
        texts.clear()
    return canonical_sha256(payload)


def _verified_slow_part(row, slow_id, *, cohort_id, symbol, header, fast_payload=None):
    """A slow part row checked against its own digests, its content-addressed id and the fast part's header.
    r204: `fast_payload` (a fast part naming it) lets the payload digest keep the texts later pages reuse."""
    from .ticker_page_split import TICKER_PAGE_SLOW_VERSION, content_snapshot_id

    if row is None or row["payload"] is None or row["source_manifest"] is None:
        raise _PartsUnavailable("SLOW_MISSING")
    manifest, payload = row["source_manifest"], row["payload"]
    texts = {}
    if (
        str(row["snapshot_id"]) != slow_id or str(row["cohort_id"]) != str(cohort_id)
        or row["snapshot_type"] != TICKER_PAGE_SLOW_VERSION or row["snapshot_key"] != symbol
        or str(content_snapshot_id(cohort_id, TICKER_PAGE_SLOW_VERSION, symbol, row["source_manifest_sha256"],
                                   row["payload_sha256"])) != slow_id
        or canonical_sha256(manifest) != row["source_manifest_sha256"]
        or _jsonb_slow_digest(payload, fast_payload, texts, row["payload_sha256"]) != row["payload_sha256"]
        or row["source_manifest_sha256"] != header.get("slow_manifest_sha256")
        or row["payload_sha256"] != header.get("slow_payload_sha256")
        or manifest.get("version") != TICKER_PAGE_SLOW_VERSION or manifest.get("ticker") != symbol
        or str(manifest.get("cohort_id")) != str(cohort_id) or manifest.get("provider_tier") != row["provider_tier"]
        or manifest.get("source_generation") != row["source_generation"]
    ):
        raise _PartsUnavailable("SLOW_MISMATCH")
    return _SlowPart(slow_id, payload, row["source_manifest_sha256"], row["payload_sha256"], row["generated_at"],
                     texts=texts)


def _split_header(fast_row, page_id, *, symbol):
    """The fast part's `split` header after the fast row's own checks (id derived from the page, its digest)."""
    from .ticker_page_split import PAGE_SPLIT_VERSION, SPLIT_HEADER_KEY, fast_snapshot_id

    if fast_row is None or fast_row["payload"] is None or fast_row["source_manifest"] is None:
        raise _PartsUnavailable("FAST_MISSING")
    payload = fast_row["payload"]
    header = payload.get(SPLIT_HEADER_KEY) if isinstance(payload, dict) else None
    if (
        str(fast_row["snapshot_id"]) != str(fast_snapshot_id(page_id)) or fast_row["snapshot_key"] != symbol
        or canonical_sha256(payload) != fast_row["payload_sha256"]
        or not isinstance(header, dict) or header.get("version") != PAGE_SPLIT_VERSION
        or str(header.get("page_snapshot_id")) != str(page_id)
        or not isinstance(header.get("slow_snapshot_id"), str)
    ):
        raise _PartsUnavailable("FAST_MISMATCH")
    return header


def _composed_payload(fast_row, slow, header, page_id, *, cohort_id, symbol):
    """The page payload composed from a checked fast row and slow part; its digest and rebuilt id must be the page's.
    r204: the digest is `canonical_sha256(composed)` assembled from the slow part's kept texts and the fast leaves
    (`jsonb_composed_sha256`, byte-identical for jsonb bodies); any other result is checked by hashing the composed
    page whole, as before."""
    from .ticker_page_split import PageSplitError, compose_page, jsonb_composed_sha256, page_snapshot_id

    try:
        composed = compose_page(slow.payload, fast_row["payload"])
    except PageSplitError:
        raise _PartsUnavailable("COMPOSE_FAILED") from None
    try:
        digest = jsonb_composed_sha256(slow.payload, fast_row["payload"], slow.texts)
    except (TypeError, ValueError, PageSplitError):
        digest = None
    if digest != header.get("page_payload_sha256"):
        digest = canonical_sha256(composed)  # the canonical digest decides
    if (digest != header.get("page_payload_sha256")
            or str(page_snapshot_id(cohort_id, symbol, fast_row["source_manifest_sha256"], digest)) != str(page_id)):
        raise _PartsUnavailable("COMPOSE_MISMATCH")
    return composed, digest


class _SplitReadLog:
    """The API's `ticker_page_split_read` lines: every FULL_FALLBACK (and every part failure of a SPLIT entry) at
    once, the composed / full counts at most once a minute."""

    INTERVAL_SECONDS = 60.0

    def __init__(self):
        self._guard = Lock()
        self._counts = {}
        self._last = None

    def note(self, source, *, ticker=None, page=None, reason=None):
        import time as _time

        logger = logging.getLogger(__name__)
        if reason is not None:
            logger.warning("ticker_page_split_read source=%s ticker=%s page=%s reason=%s", source, ticker, page, reason)
        with self._guard:
            self._counts[source] = self._counts.get(source, 0) + 1
            now = _time.monotonic()
            if self._last is not None and now - self._last < self.INTERVAL_SECONDS:
                return
            self._last, counts, self._counts = now, self._counts, {}
        logger.warning("ticker_page_split_read counts %s",
                       " ".join(f"{name}={value}" for name, value in sorted(counts.items())))


class RealtimeTickerWorkspaceRepository(_RealtimeCompatibilityRepository):
    def __init__(self, cursor_factory, *, transaction_configured=False):
        super().__init__(cursor_factory, transaction_configured=transaction_configured)
        self._cache_guard = Lock()
        self._snapshot_cache = BoundedCache(TICKER_SNAPSHOT_CACHE_SIZE)
        # Dec 1 (r202): REALTIME_V2_API_READ_CACHE_V2 and REALTIME_V2_API_LIVE_1M_QUOTES, read once; an invalid value
        # refuses the start. OFF (unset) = the caches and every answer as before.
        from .read_cache_v2 import read_cache_v2_enabled

        self._read_cache_v2 = read_cache_v2_enabled()
        self._live_1m_quotes = live_1m_quotes_enabled()
        self._chart_cache = BoundedCache(TICKER_CHART_CACHE_SIZE_V2 if self._read_cache_v2 else TICKER_CHART_CACHE_SIZE)
        self._summary_member_cache = BoundedCache(SUMMARY_MEMBER_CACHE_SIZE)
        self._snapshot_load_locks = {}
        # Nov 24 (serving S1): REALTIME_V2_API_QUOTE_BY_INSTRUMENT, read once; an invalid value refuses the start.
        self._quote_by_instrument = quote_by_instrument_enabled()
        # r203 (Dec 1): REALTIME_V2_TICKER_PAGE_SPLIT, read once; an invalid value refuses the start. Whatever its value,
        # a page a release names by its parts (`representation: SPLIT`) is composed; OFF reads full pages as before.
        self._page_split_mode = _page_split_mode()
        self._slow_cache = BoundedCache(SLOW_PART_CACHE_SIZE)
        self._split_reads = _SplitReadLog()
        # Nov 25: REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS is read at every freshness check; an invalid value
        # refuses the start here as well.
        publication_grace_seconds()
        self._batch = _BatchReadContext()

    def _batch_context(self):
        return getattr(self, "_batch", None) or _NO_BATCH

    def _cursor(self):
        # Nov 28 (P1-3): inside a set-based batch read every read of this thread joins the batch's one transaction;
        # otherwise each read has its own transaction, as before.
        shared = self._batch_context().cursor
        return super()._cursor() if shared is None else nullcontext(shared)

    def _begin(self, cursor) -> None:
        if self._batch_context().cursor is None:  # a batch read configured its one transaction when it began
            super()._begin(cursor)

    def _manifest_identity(self, cursor, manifest, **kwargs):
        """`source_manifest_identity_cursor`; inside a batch read computed once per batch for equal inputs."""
        memo = self._batch_context().manifest_identity
        if memo is None:
            return source_manifest_identity_cursor(cursor, manifest, **kwargs)
        return memo(cursor, manifest, **kwargs)

    def read_batch(self, tickers, contract, *, available_by, cohort_id, read_mode, **params):
        """Nov 28 (P1-3): every member's `read(ticker, contract, ...)` as set-based reads in one transaction
        (`ticker_batch_reads`). Returns (values, failed) - each value and each failure equals the per-ticker read -
        or None for a read it does not cover (the caller then reads per ticker)."""
        from .ticker_batch_reads import read_members

        return read_members(self, tickers, contract, available_by=available_by, cohort_id=cohort_id,
                            read_mode=read_mode, **params)

    def read_batch_compact(self, tickers, contract, *, available_by, cohort_id, read_mode, report=None, **params):
        """r202 (Dec 1): `read_batch` answered from the release's TICKER_QUOTES_V1 snapshot instead of every member's
        payload (`ticker_batch_reads.read_members_compact`). None when the release has no usable snapshot or the read
        is not covered (the caller then reads as before); `report` (a dict) receives what was served and why."""
        from .ticker_batch_reads import read_members_compact

        return read_members_compact(self, tickers, contract, available_by=available_by, cohort_id=cohort_id,
                                    read_mode=read_mode, report=report, **params)

    def _load_lock(self, key):
        with self._cache_guard:
            return self._snapshot_load_locks.setdefault(key, Lock())

    SUMMARY_MEMBER_LOCKS = 16

    def _summary_member_lock(self, key):
        """r204: the lock of one summary's member part (`workspace_publication`, page split switch DUAL / ON)."""
        with self._cache_guard:
            locks = getattr(self, "_summary_member_locks", None)
            if locks is None:
                locks = self._summary_member_locks = {}
            lock = locks.get(key)
            if lock is None:
                while len(locks) >= self.SUMMARY_MEMBER_LOCKS:
                    locks.pop(next(iter(locks)))
                lock = locks[key] = Lock()
            return lock

    def _chart(self, payload, interval):
        """One interval's chart points, composed from `rt.bar_current` as of the release lineage head and
        verified against it. Composed points live only in `_chart_cache`, keyed by snapshot and interval."""
        source = payload["_chart_source"]
        key = (source["cohort_id"], source["ticker"], source["snapshot_id"], interval)
        points = self._chart_cache.get(key)
        if points is None:
            with self._load_lock(key[:2] + key[3:]):
                points = self._chart_cache.get(key)
                if points is None:
                    points = self._load_chart(source, payload["chart_refs"][interval], payload["chart_market_times"], interval)
                    self._chart_cache.put(key, points)
        return points

    @staticmethod
    def _gap_fallback(payload, interval):
        """The lineage-head group to draw a missing chart from (switch ON), else None. RECORD logs what ON would
        serve and returns None; OFF returns None without looking."""
        mode = chart_gap_fallback_mode()
        if mode == "OFF":
            return None
        group = gap_fallback_group(payload, interval)
        if group is not None and mode == "RECORD":
            record_gap_fallback(payload, interval, group)
            return None
        return group

    def _gap_chart(self, payload, interval, group):
        """Nov 28 (P1-2, REALTIME_V2_API_CHART_GAP_FALLBACK=ON): the chart of an interval the workspace has no chart
        for because a session bar is missing, drawn from the publication's own lineage-head group (`group`, the
        same bars the projection saw, verified like any chart) with each hole labelled (`label_chart_gaps`).
        Cached like a chart, under the interval's own gap key."""
        source = payload["_chart_source"]
        key = (source["cohort_id"], source["ticker"], source["snapshot_id"], interval + ":gap")
        points = self._chart_cache.get(key)
        if points is None:
            with self._load_lock(key[:2] + key[3:]):
                points = self._chart_cache.get(key)
                if points is None:
                    head = source["bar_lineage"]["groups"][group]
                    points = label_chart_gaps(
                        self._load_chart(source, group, {interval: head["last_bar_end"]}, interval), interval)
                    self._chart_cache.put(key, points)
        return points

    def _load_chart(self, source, group_key, chart_market_times, interval):
        manifest = dict(bar_lineage=source["bar_lineage"])
        refs = {interval: group_key}
        with self._cursor() as cursor:
            self._begin(cursor)
            # G102 A4: the chart's bars by instrument from the head, whatever cohort wrote them.
            rows = load_bar_groups_cursor(
                cursor, instrument_id=source["instrument_id"], security_id=UUID(source["security_id"]),
                groups=chart_group_ranges(manifest, refs),
            )
        return self._compose_chart(source, group_key, chart_market_times, interval, rows)

    def _compose_chart(self, source, group_key, chart_market_times, interval, rows):
        """The chart points of one interval from its loaded lineage-head rows (`rows`: group key -> bar rows)."""
        manifest = dict(bar_lineage=source["bar_lineage"])
        refs = {interval: group_key}
        try:
            return compose_charts(manifest, refs, chart_market_times, rows)[interval]
        except BarLineageChanged:
            # G102 A2 (G36): a bar in the published range was revised after publication. A chart draws bars, and the
            # ones current now are the newest known, so draw them instead of refusing until the bar ages out of the
            # range. The publication's own values are unchanged. Composed once per snapshot and interval (cached).
            points = chart_points(rows.get(group_key, ()))
            if not points:
                raise TickerPublicationUnavailable("Ticker chart has no current bars in its published range") from None
            logging.getLogger(__name__).warning(
                "Ticker %s %s chart drawn from current bars: lineage changed since snapshot %s",
                source["ticker"], interval, source["snapshot_id"],
            )
            return points

    def cohort_chart_series(self, *, available_by, cohort_id, snapshot_ids, lookbacks):
        """Nov 24 (user, Market Conditions): the stored chart bars of many members in one transaction - each member's
        instrument from its workspace snapshot's reference (no payload is read), then one head read per interval for
        all of them (`load_bar_range_cursor`). `lookbacks` maps a chart interval to how far back to read. Returns
        interval -> ticker -> chart points; a member with no bars in the range is absent."""
        from .equity_bar_repository import load_bar_range_cursor
        from .ticker_references import chart_basis

        cutoff = _utc(available_by, "available_by")
        if cohort_id is None:
            raise ValueError("Cohort chart series require an explicit cohort")
        result = {interval: {} for interval in lookbacks}
        with self._cursor() as cursor:
            self._begin(cursor)
            cursor.execute(
                "SELECT snapshot.snapshot_key AS ticker, snapshot.source_manifest->'reference' AS reference "
                "FROM " + SNAPSHOT_RELATION + " "
                "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_id=ANY(%s::uuid[])",
                (str(cohort_id), TICKER_WORKSPACE_VERSION, [str(value) for value in snapshot_ids]),
            )
            members = {int(row["reference"]["instrument_id"]): row["ticker"] for row in cursor.fetchall()}
            if len(members) < len(set(map(str, snapshot_ids))):
                # r203: members published by their parts: the fast part carries the page manifest (its reference).
                from .ticker_page_split import TICKER_PAGE_FAST_VERSION, fast_snapshot_id

                known = set(members.values())
                cursor.execute(
                    "SELECT snapshot.snapshot_key AS ticker, snapshot.source_manifest->'reference' AS reference "
                    "FROM " + SNAPSHOT_RELATION + " "
                    "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_id=ANY(%s::uuid[])",
                    (str(cohort_id), TICKER_PAGE_FAST_VERSION,
                     sorted({str(fast_snapshot_id(value)) for value in snapshot_ids})),
                )
                for row in cursor.fetchall():
                    if row["ticker"] not in known:
                        members[int(row["reference"]["instrument_id"])] = row["ticker"]
            for interval, lookback in lookbacks.items():
                loaded = load_bar_range_cursor(
                    cursor, instrument_ids=tuple(members), interval=interval, basis=chart_basis(interval),
                    start=cutoff - lookback, end=cutoff,
                )
                for instrument_id, bars in loaded.items():
                    if bars:
                        result[interval][members[instrument_id]] = chart_points(bars)
        return result

    def strategy_session_facts(self, *, available_by, sessions=380):
        """Nov 26 (user, Stocks Research): every ticker's recorded strategy states over about `sessions` calendar
        days up to the cutoff's date (`rt.strategy_session_facts`, three bounded reads). A database without the table
        (migration 059 not applied) or without rows answers with no history and the reason, never an error."""
        from .strategy_session_facts import load_facts_cursor

        last = _utc(available_by, "available_by").date()
        try:
            with self._cursor() as cursor:
                self._begin(cursor)
                return load_facts_cursor(cursor, first=last - timedelta(days=sessions), last=last)
        except Exception as error:  # the page still has its price-based reads
            logging.getLogger(__name__).warning("Strategy session facts are unavailable: %s", error)
            return {"latest": None, "lanes": {}, "details": {}, "reconstructed": False, "reason": type(error).__name__}

    def strategy_session_facts_latest(self, *, available_by):
        """The newest recorded strategy session at the cutoff's date, or None (one index probe)."""
        from .strategy_session_facts import INTERVAL, LATEST_SQL, RULE_VERSION

        try:
            with self._cursor() as cursor:
                self._begin(cursor)
                cursor.execute(LATEST_SQL, (INTERVAL, RULE_VERSION, _utc(available_by, "available_by").date()))
                row = cursor.fetchone()
                return None if row is None else (row["session_date"] if hasattr(row, "keys") else row[0])
        except Exception:
            return None

    def _current_workspaces(self, cursor, cohort_id, cutoff):
        release = self._release(cursor, cohort_id)
        entries = release.entries_of(TICKER_WORKSPACE_VERSION) if release is not None else ()
        return tuple(entry for entry in entries if datetime.fromisoformat(entry["generated_at"]) <= cutoff)

    def list_tickers(self, *, available_by, cohort_id=None):
        cutoff = _utc(available_by, "available_by")
        if cohort_id is None:
            raise ValueError("Realtime ticker catalog requires an explicit cohort")
        with self._cursor() as cursor:
            self._begin(cursor)
            tickers = tuple(entry["snapshot_key"] for entry in self._current_workspaces(cursor, cohort_id, cutoff))
        if not tickers:
            raise TickerPublicationUnavailable("Ticker catalog has no stored publication for this cohort")
        if len(tickers) != len(set(tickers)) or any(not _TICKER_PATTERN.fullmatch(ticker) for ticker in tickers):
            raise ValueError("Ticker catalog stored identity drift")
        return tickers

    def closing_sessions(self, ticker, *, available_by, cohort_id=None):
        cutoff = _utc(available_by, "available_by")
        symbol = ticker.strip().upper()
        if cohort_id is None or not _TICKER_PATTERN.fullmatch(symbol):
            raise ValueError("Ticker closing sessions require an explicit cohort and valid symbol")
        calendar = exchange_calendars.get_calendar("XNYS")
        last = calendar.date_to_session(str(cutoff.date()), direction="previous")
        first = calendar.session_offset(last, -20).date()
        closes = [calendar.session_close(session).to_pydatetime()
            for session in calendar.sessions_in_range(first, last)]
        with self._cursor() as cursor:
            self._begin(cursor)
            entries = self._latest_release_entries(
                cursor,
                cohort_id,
                (TICKER_WORKSPACE_VERSION,),
                symbol,
                cutoff,
            )
            current = entries[0] if entries else None
            if current is None or datetime.fromisoformat(current["generated_at"]) > cutoff:
                raise TickerPublicationUnavailable("Ticker has no stored publication for this cohort")
            from .ticker_page_split import REPRESENTATION_SPLIT, TICKER_PAGE_FAST_VERSION, entry_representation

            if (entry_representation(current) == REPRESENTATION_SPLIT
                    or getattr(self, "_page_split_mode", "OFF") != "OFF"):
                # r203: the closing pages of a cohort whose pages are (or may be) published by their parts: full pages
                # and fast parts alike (a fast part carries the quote), a fast part standing for its page id.
                page_id = (
                    "(CASE WHEN snapshot.snapshot_type=%s THEN (snapshot.payload->'split'->>'page_snapshot_id')::uuid "
                    "ELSE snapshot.snapshot_id END)"
                )
                cursor.execute(
                    "SELECT DISTINCT ON ((snapshot.payload->'quote'->>'trade_date')::date) "
                    "(snapshot.payload->'quote'->>'trade_date')::date AS session_date," + page_id + " AS snapshot_id,"
                    "snapshot.payload->'quote'->>'as_of' AS market_time "
                    "FROM " + SNAPSHOT_RELATION + " WHERE snapshot.cohort_id=%s "
                    "AND snapshot.snapshot_type=ANY(%s::text[]) AND snapshot.snapshot_key=%s "
                    "AND (snapshot.payload->'quote'->>'trade_date')::date BETWEEN %s AND %s "
                    "AND snapshot.generated_at<=%s "
                    "AND (snapshot.payload->'quote'->>'as_of')::timestamptz=ANY(%s::timestamptz[]) "
                    "ORDER BY (snapshot.payload->'quote'->>'trade_date')::date,"
                    "(" + page_id + "=%s::uuid) DESC,"
                    "snapshot.generated_at DESC,snapshot.source_generation DESC," + page_id + " LIMIT 21",
                    (TICKER_PAGE_FAST_VERSION, str(cohort_id), [TICKER_WORKSPACE_VERSION, TICKER_PAGE_FAST_VERSION],
                     symbol, first, last.date(), cutoff, closes, TICKER_PAGE_FAST_VERSION, current["snapshot_id"],
                     TICKER_PAGE_FAST_VERSION),
                )
            else:
                cursor.execute(
                    "SELECT DISTINCT ON ((snapshot.payload->'quote'->>'trade_date')::date) "
                    "(snapshot.payload->'quote'->>'trade_date')::date AS session_date,snapshot.snapshot_id,"
                    "snapshot.payload->'quote'->>'as_of' AS market_time "
                    "FROM " + SNAPSHOT_RELATION + " WHERE snapshot.cohort_id=%s "
                    "AND snapshot.snapshot_type=%s AND snapshot.snapshot_key=%s "
                    "AND (snapshot.payload->'quote'->>'trade_date')::date BETWEEN %s AND %s "
                    "AND snapshot.generated_at<=%s "
                    "AND (snapshot.payload->'quote'->>'as_of')::timestamptz=ANY(%s::timestamptz[]) "
                    "ORDER BY (snapshot.payload->'quote'->>'trade_date')::date,"
                    "(snapshot.snapshot_id=%s::uuid) DESC,"
                    "snapshot.generated_at DESC,snapshot.source_generation DESC,snapshot.snapshot_id LIMIT 21",
                    (str(cohort_id), TICKER_WORKSPACE_VERSION, symbol, first, last.date(), cutoff, closes,
                     current["snapshot_id"]),
                )
            rows = tuple(cursor.fetchall())
        selected = self._snapshot(
            symbol,
            cutoff,
            cohort_id,
            snapshot_id=current["snapshot_id"],
            read_mode="retained",
            strict_snapshot=True,
        )
        for row in rows:
            if (not calendar.is_session(str(row["session_date"]))
                    or _stamp(row["market_time"]) != calendar.session_close(str(row["session_date"])).to_pydatetime()
                    or _stamp(row["market_time"]) > cutoff):
                raise TickerPublicationUnavailable("Stored ticker closing clock does not match its exchange session")
        sessions = {
            str(row["session_date"]): str(row["snapshot_id"])
            for row in rows
        }
        current_session = str(selected["quote"]["trade_date"])
        current_is_session_close = (
            _stamp(selected["quote"]["as_of"])
            == calendar.session_close(current_session).to_pydatetime()
        )
        data_as_of = selected["quote"]["as_of"]
        running = _running_session(calendar, current["generated_at"])
        if running is not None and running > current_session:
            # B7: today's window publication is the running session, not the close its daily quote comes from.
            current_session = running
            current_is_session_close = False
            data_as_of = _stamp(current["generated_at"]).isoformat()
        sessions[current_session] = str(current["snapshot_id"])
        return dict(
            ticker=symbol,
            interval="1d",
            sessions=sorted(sessions),
            snapshots={session: sessions[session] for session in sorted(sessions)},
            current_session=current_session,
            current_snapshot=str(current["snapshot_id"]),
            current_is_session_close=current_is_session_close,
            data_as_of=data_as_of,
            data_interval="1d",
            provider_fetch_performed=False,
        )

    def pattern_closing_sessions(self, *, available_by, cohort_id=None):
        return self._summary_closing_sessions(PATTERN_WATCH_PUBLICATION_VERSION,
            available_by=available_by, cohort_id=cohort_id)

    def workspace_closing_sessions(self, *, available_by, cohort_id=None):
        return self._summary_closing_sessions(TICKER_WORKSPACE_SUMMARY_VERSION,
            available_by=available_by, cohort_id=cohort_id)

    def _summary_closing_sessions(self, snapshot_type, *, available_by, cohort_id=None):
        cutoff = _utc(available_by, "available_by")
        if cohort_id is None:
            raise ValueError("Saved closing sessions require an explicit cohort")
        if snapshot_type not in {PATTERN_WATCH_PUBLICATION_VERSION, TICKER_WORKSPACE_SUMMARY_VERSION}:
            raise ValueError("Unsupported closing-summary publication type")
        calendar = exchange_calendars.get_calendar("XNYS")
        last = calendar.date_to_session(str(cutoff.date()), direction="previous")
        first = calendar.session_offset(last, -20).date()
        with self._cursor() as cursor:
            self._begin(cursor)
            entries = self._latest_release_entries(
                cursor,
                cohort_id,
                (snapshot_type,),
                "PLATFORM",
                cutoff,
            )
            current = entries[0] if entries else None
            if current is None:
                raise TickerPublicationUnavailable(
                    "Saved sessions have no retained publication for this cohort"
                )
            cursor.execute(
                "SELECT DISTINCT ON (snapshot.session_date) snapshot.session_date,snapshot.snapshot_id,"
                "snapshot.generated_at FROM " + SNAPSHOT_RELATION + " WHERE snapshot.cohort_id=%s "
                "AND snapshot.snapshot_type=%s AND snapshot.snapshot_key='PLATFORM' "
                "AND snapshot.snapshot_class='SESSION_CLOSE' AND snapshot.payload IS NOT NULL "
                "AND snapshot.session_date BETWEEN %s AND %s AND snapshot.generated_at<=%s "
                "ORDER BY snapshot.session_date,(snapshot.source_manifest->'workspace_set'="
                "(SELECT snapshot.source_manifest->'workspace_set' FROM " + SNAPSHOT_RELATION +
                " WHERE snapshot.snapshot_id=%s::uuid)) DESC,"
                "snapshot.generated_at DESC,snapshot.source_generation DESC,snapshot.snapshot_id LIMIT 21",
                (str(cohort_id), snapshot_type, first, last.date(), cutoff,
                 current["snapshot_id"] if current is not None else None),
            )
            rows = tuple(cursor.fetchall())
            selected = self._summary_snapshot(
                cursor,
                cutoff=cutoff,
                cohort_id=cohort_id,
                snapshot_id=current["snapshot_id"],
                snapshot_type=snapshot_type,
                read_mode="retained",
            )
        for row in rows:
            close = calendar.session_close(str(row["session_date"])).to_pydatetime()
            if not close <= row["generated_at"] <= cutoff:
                raise TickerPublicationUnavailable("Saved publication does not match a completed session close")
        sessions = {
            str(row["session_date"]): str(row["snapshot_id"])
            for row in rows
        }
        # A Pattern Watch payload has neither field; its row and daily view do.
        payload = selected["payload"]
        current_session = str(payload.get("session") or selected["session_date"])
        # A closed session keeps its frozen release: closing reads accept only that.
        current_is_session_close = (
            selected.get("snapshot_class") == "SESSION_CLOSE"
            or current_session in sessions
        )
        running = (
            None if selected.get("snapshot_class") == "SESSION_CLOSE"
            else _running_session(calendar, selected.get("generated_at"))
        )
        if running is not None and running > current_session:
            # B7: an intraday summary belongs to the running session; daily pages still read the last close.
            current_session = running
            current_is_session_close = False
        sessions.setdefault(current_session, str(selected["snapshot_id"]))
        result = dict(
            cohort_id=str(cohort_id),
            interval="1d",
            sessions=sorted(sessions),
            snapshots={session: sessions[session] for session in sorted(sessions)},
            current_session=current_session,
            current_snapshot=str(selected["snapshot_id"]),
            current_is_session_close=current_is_session_close,
            data_as_of=(
                payload["market_time"] if "market_time" in payload
                else payload["views"]["1d"]["market_time"]
            ),
            data_interval="1d",
            provider_fetch_performed=False,
        )
        if getattr(self, "_live_1m_quotes", False):
            # Dec 1 (r202, REALTIME_V2_API_LIVE_1M_QUOTES=ON): the XNYS session open at the read clock, whatever
            # publication is current (the last close's until today's first window publishes). Additive: the date
            # pickers keep reading `current_session` / `sessions`; live prices follow this from the open.
            running_now = _running_session(calendar, cutoff)
            if running_now is not None:
                result["running_session"] = running_now
        return result

    def trading_sessions(self, *, interval, limit, available_by, cohort_id=None):
        cutoff = _utc(available_by, "available_by")
        if cohort_id is None:
            raise ValueError("Realtime trading sessions require an explicit cohort")
        if interval not in {"1m", "5m", "15m", "30m", "1h", "1d", "1wk", "1mo"}:
            raise ValueError("Realtime trading session interval is unsupported")
        if type(limit) is not int or not 1 <= limit <= 2_000:
            raise ValueError("Realtime trading session limit must be in [1, 2000]")
        with self._cursor() as cursor:
            self._begin(cursor)
            # G102 A4: sessions with bars of this interval, whatever cohort wrote them.
            cursor.execute(
                "SELECT DISTINCT session_date FROM rt.bar_head "
                "WHERE interval=%s AND observed_at<=%s "
                "ORDER BY session_date DESC LIMIT %s",
                (interval, cutoff, limit),
            )
            sessions = tuple(row["session_date"] for row in cursor.fetchall())
        if not sessions:
            raise TickerPublicationUnavailable(
                "Ticker Workspace has no retained trading sessions for this interval"
            )
        ordered = tuple(reversed(sessions))
        return {
            "interval": interval,
            "sessions": [session.isoformat() for session in ordered],
            "data_as_of": ordered[-1].isoformat(),
            "data_interval": interval,
            "provider_fetch_performed": False,
        }

    def materialization_status(self, *, available_by, cohort_id=None):
        cutoff = _utc(available_by, "available_by")
        if cohort_id is None:
            raise ValueError("Realtime ticker freshness requires an explicit cohort")
        with self._cursor() as cursor:
            self._begin(cursor)
            entries = self._current_workspaces(cursor, cohort_id, cutoff)
            rows = ()
            # r203: a page published by its parts is read from its fast part (same columns: the fast part carries
            # `chart_market_times`, its clock is the window's). With no such entry: the one statement as before.
            from .ticker_page_split import (
                REPRESENTATION_SPLIT, TICKER_PAGE_FAST_VERSION, entry_representation, fast_snapshot_id,
            )

            full = [entry for entry in entries if entry_representation(entry) != REPRESENTATION_SPLIT]
            split = [entry for entry in entries if entry_representation(entry) == REPRESENTATION_SPLIT]
            for snapshot_type, ids in (
                (TICKER_WORKSPACE_VERSION, [str(entry["snapshot_id"]) for entry in full]),
                (TICKER_PAGE_FAST_VERSION, [str(fast_snapshot_id(entry["snapshot_id"])) for entry in split]),
            ):
                if not ids:
                    continue
                cursor.execute(
                    "SELECT snapshot.snapshot_key, snapshot.generated_at, "
                    "snapshot.provider_tier, "
                    "snapshot.payload->'chart_market_times' AS chart_market_times "
                    "FROM " + SNAPSHOT_RELATION + " "
                    "JOIN rt.cohorts AS cohort ON cohort.cohort_id=snapshot.cohort_id "
                    "JOIN rt.screening_current AS screening_current ON screening_current.cohort_id=cohort.cohort_id "
                    "JOIN rt.screening_generations AS screening ON screening.generation_id=screening_current.generation_id "
                    "AND screening.cohort_id=screening_current.cohort_id AND screening.status='COMPLETE' "
                    "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s "
                    "AND snapshot.snapshot_id=ANY(%s::uuid[]) "
                    "AND snapshot.generated_at<=%s AND snapshot.provider_tier=screening.provider_tier "
                    "ORDER BY snapshot.snapshot_key",
                    (str(cohort_id), snapshot_type, ids, cutoff),
                )
                rows += tuple(dict(row) for row in cursor.fetchall())
            if split:
                rows = tuple(sorted(rows, key=lambda row: row["snapshot_key"]))
        tickers = tuple(row["snapshot_key"] for row in rows)
        if not rows:
            raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
        if len(tickers) != len(set(tickers)) or any(not _TICKER_PATTERN.fullmatch(ticker) for ticker in tickers):
            raise ValueError("Ticker freshness stored identity drift")
        provider_tiers = {row["provider_tier"] for row in rows}
        if len(provider_tiers) != 1:
            raise ValueError("Ticker freshness provider tier drift")
        provider_tier = provider_tiers.pop()
        intervals = set(rows[0]["chart_market_times"])
        for row in rows[1:]:
            intervals.intersection_update(row["chart_market_times"])
        if not intervals:
            raise TickerPublicationUnavailable("Ticker Workspace has no common retained market interval")
        interval_states = {}
        for interval in sorted(intervals):
            actual = min(_stamp(row["chart_market_times"][interval]) for row in rows)
            state = _availability(
                actual,
                cutoff,
                interval,
                provider_tier,
            )
            interval_states[interval] = dict(
                market_time=actual.isoformat(),
                published_at=min(_stamp(row["generated_at"]) for row in rows).isoformat(),
                **state,
            )
        rank = {"READY": 0, "STALE": 1, "EXPIRED": 2, "UNAVAILABLE": 3}
        status = max(interval_states.values(), key=lambda state: rank[state["status"]])["status"]
        stale_intervals = [
            interval for interval, state in interval_states.items()
            if state["status"] != "READY"
        ]
        stale_times = [
            _stamp(interval_states[interval]["market_time"])
            for interval in stale_intervals
        ]
        return dict(
            status=status,
            checked_at=cutoff.isoformat(),
            max_serveable_stale_sessions=max(
                state["max_serveable_stale_sessions"] for state in interval_states.values()
            ),
            staleness_sessions=max(state["staleness_sessions"] for state in interval_states.values()),
            last_market_time=max(
                _stamp(state["market_time"]) for state in interval_states.values()
            ).isoformat(),
            oldest_stale_market_time=min(stale_times).isoformat() if stale_times else None,
            stale_intervals=stale_intervals,
            pipeline_active=False,
            active_intervals=[],
            active_runs=[],
            intervals=interval_states,
            source=TICKER_WORKSPACE_VERSION,
            ticker_count=len(tickers),
            serving_latest_available=True,
            retained_setup_generated_at=min(
                _stamp(row["generated_at"]) for row in rows
            ).isoformat(),
        )

    def _split_summary_workspaces(self, cursor, cohort_id, named, found, cutoff):
        """r203: the summary's workspace list resolved with the members published by their parts: a member not stored
        in full resolves when its fast part (id derived from the page id) is in the catalog and the page id rebuilt
        from the fast part's manifest digest and the member's page digest is the member's id (the digest is bound to
        the page id, so no body is read). Returns the resolved list in the summary's order (by ticker)."""
        from .ticker_page_split import TICKER_PAGE_FAST_VERSION, fast_snapshot_id, page_snapshot_id

        resolved = {(item["ticker"], item["snapshot_id"]): item for item in found}
        missing = [item for item in named if (item["ticker"], str(item["snapshot_id"])) not in resolved]
        if not missing:
            return found
        parts = {str(fast_snapshot_id(item["snapshot_id"])): item for item in missing}
        cursor.execute(
            "SELECT snapshot.snapshot_key AS ticker, snapshot.snapshot_id, snapshot.manifest_sha256 "
            "FROM " + SNAPSHOT_IDENTITY_RELATION + " WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s "
            "AND snapshot.snapshot_id=ANY(%s::uuid[]) AND snapshot.generated_at<=%s ORDER BY snapshot.snapshot_key",
            (str(cohort_id), TICKER_PAGE_FAST_VERSION, sorted(parts), cutoff),
        )
        for row in cursor.fetchall():
            item = parts.get(str(row["snapshot_id"]))
            if (item is not None and row["ticker"] == item["ticker"]
                    and str(page_snapshot_id(cohort_id, item["ticker"], row["manifest_sha256"],
                                             item["payload_sha256"])) == str(item["snapshot_id"])):
                resolved[(item["ticker"], str(item["snapshot_id"]))] = dict(
                    ticker=item["ticker"], snapshot_id=str(item["snapshot_id"]), payload_sha256=item["payload_sha256"])
        return [value for _key, value in sorted(resolved.items(), key=lambda pair: pair[0][0])]

    def _composed_members(self, cursor, cohort_id, pages, cutoff):
        """r203: page id -> (composed payload, page manifest) for pages published by their parts, read in two
        statements (their fast parts, then the slow parts not in `_slow_cache`), each checked as `_load_snapshot`
        checks one. A page whose parts are missing or do not compose is left out."""
        from .ticker_page_split import TICKER_PAGE_FAST_VERSION, TICKER_PAGE_SLOW_VERSION, fast_snapshot_id

        if not pages:
            return {}
        by_part = {str(fast_snapshot_id(page_id)): (ticker, str(page_id)) for ticker, page_id in pages}
        cursor.execute(_FAST_PARTS_SQL, (str(cohort_id), TICKER_PAGE_FAST_VERSION, sorted(by_part), cutoff))
        fast_rows, headers = {}, {}
        for row in cursor.fetchall():
            ticker, page_id = by_part.get(str(row["snapshot_id"]), (None, None))
            if page_id is None:
                continue
            try:
                headers[page_id] = _split_header(row, page_id, symbol=ticker)
            except _PartsUnavailable:
                continue
            fast_rows[page_id] = (ticker, row)
        wanted = {}
        for page_id, (ticker, fast_row) in fast_rows.items():
            key = (str(cohort_id), ticker, str(headers[page_id]["slow_snapshot_id"]))
            if self._slow_cache.get(key) is None:
                wanted[key[2]] = (ticker, headers[page_id], fast_row["payload"])
        if wanted:
            cursor.execute(_SLOW_PART_SQL, (sorted(wanted), str(cohort_id), TICKER_PAGE_SLOW_VERSION, cutoff))
            for row in cursor.fetchall():
                ticker, header, fast_payload = wanted.get(str(row["snapshot_id"]), (None, None, None))
                if ticker is None:
                    continue
                try:
                    slow = _verified_slow_part(row, str(row["snapshot_id"]), cohort_id=cohort_id, symbol=ticker,
                                               header=header, fast_payload=fast_payload)
                except _PartsUnavailable:
                    continue
                self._slow_cache.put((str(cohort_id), ticker, slow.snapshot_id), slow)
        composed = {}
        for page_id, (ticker, row) in fast_rows.items():
            try:
                slow = self._slow_part(cursor, headers[page_id], cohort_id=cohort_id, symbol=ticker, cutoff=cutoff,
                                       fast_payload=row["payload"])
                payload, _digest = _composed_payload(row, slow, headers[page_id], page_id, cohort_id=cohort_id,
                                                     symbol=ticker)
            except _PartsUnavailable as error:
                self._split_reads.note("UNAVAILABLE", ticker=ticker, page=page_id, reason=error.reason)
                continue
            composed[page_id] = (payload, row["source_manifest"])
        return composed

    def _split_summary_members(self, cursor, cohort_id, workspaces, members, cutoff, running_close):
        """r203: the member rows of `workspace_publication` (ticker, multi, evidence, quote, reference) for the
        summary's members that are not stored in full, from their composed pages (summary order)."""
        present = {item["ticker"] for item in members}
        pages = [(item["ticker"], str(item["snapshot_id"])) for item in workspaces if item["ticker"] not in present]
        composed = self._composed_members(cursor, cohort_id, pages, cutoff)
        rows = []
        for ticker, page_id in pages:
            if page_id not in composed:
                continue
            payload, manifest = composed[page_id]
            row = dict(ticker=ticker, multi=payload["multi"],
                       evidence=payload.get("evidence_index", payload.get("evidence")))
            if running_close:
                row["quote"] = payload["quote"]
            row["reference"] = manifest["reference"]
            rows.append(row)
        return rows

    def _summary_snapshot(self, cursor, *, cutoff, cohort_id, snapshot_id, snapshot_type, read_mode="current"):
        if read_mode not in {"current", "retained"}:
            raise ValueError("Unsupported ticker read mode")
        if cohort_id is None:
            raise ValueError("Realtime ticker workspace summary requires an explicit cohort")
        selected = str(snapshot_id) if snapshot_id is not None else None
        current_release = None
        if selected is None:
            if read_mode == "retained":
                entries = self._latest_release_entries(
                    cursor,
                    cohort_id,
                    (snapshot_type,),
                    "PLATFORM",
                    cutoff,
                )
                entry = entries[0] if entries else None
            else:
                current_release = self._release(cursor, cohort_id)
                entry = current_release.entry(snapshot_type, "PLATFORM") if current_release is not None else None
            if entry is None:
                raise TickerPublicationUnavailable("Ticker Workspace summary has no stored publication for this cohort")
            selected = str(entry["snapshot_id"])
        cursor.execute(
            "SELECT snapshot.*, "
            "manifest.manifest_id AS cohort_manifest_id,"
            "manifest.manifest_sha256 AS cohort_manifest_sha256,"
            "history_binding.binding_sha256 AS history_binding_sha256 "
            "FROM " + SNAPSHOT_RELATION + " "
            "JOIN rt.cohorts AS cohort ON cohort.cohort_id=snapshot.cohort_id "
            "JOIN rt.subscription_manifests AS manifest ON manifest.manifest_id=cohort.manifest_id "
            "LEFT JOIN rt.cohort_history_bindings AS history_binding "
            "ON history_binding.target_cohort_id=cohort.cohort_id "
            "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_key='PLATFORM' "
            "AND snapshot.generated_at<=%s AND cohort.created_at<=%s AND cohort.effective_at<=%s "
            "AND manifest.created_at<=%s AND snapshot.snapshot_id=%s",
            (str(cohort_id), snapshot_type, cutoff, cutoff, cutoff, cutoff, selected),
        )
        row = cursor.fetchone()
        if row is None or row["payload"] is None:
            raise TickerPublicationUnavailable("Ticker Workspace summary has no stored publication for this cohort")
        if snapshot_id is not None and str(row["snapshot_id"]) != str(snapshot_id):
            raise ValueError("Ticker summary does not match the requested snapshot")
        self_contained = row.get("snapshot_class") == "SESSION_CLOSE"
        manifest, payload = row["source_manifest"], row["payload"]
        source_cutoff = publication_source_cutoff(row["generated_at"], manifest.get("reconstruction"),
            session_date=row.get("session_date"))
        expected_source_manifest_sha256, continuity_rows = (
            source_manifest_identity_cursor(
            cursor,
            manifest,
            manifest_id=row.get("cohort_manifest_id"),
            cohort_manifest_sha256=row["cohort_manifest_sha256"],
            history_binding_sha256=row["history_binding_sha256"],
            cutoff=source_cutoff,
            )
        )
        if (
            canonical_sha256(manifest) != row["source_manifest_sha256"]
            or canonical_sha256(payload) != row["payload_sha256"]
            or manifest["version"] != snapshot_type or payload["version"] != snapshot_type
            or str(manifest["cohort_id"]) != str(cohort_id)
            or str(payload["cohort_id"]) != str(cohort_id)
            or manifest["source_manifest_sha256"]
            != expected_source_manifest_sha256
            or manifest["provider_tier"] != row["provider_tier"]
            or manifest["source_generation"] != row["source_generation"]
            or payload["provider_fetch_performed"] is not False
            or payload["execution_permission"] is not False
            or payload.get("reconstruction") != manifest.get("reconstruction")
        ):
            raise ValueError("Ticker Workspace summary identity/checksum drift")
        # The manifest is a constant-size head; the member lists live in the payload and must match it.
        require_member_set(manifest["reference_set"], reference_set(payload["references"]),
                           name="Ticker Workspace summary references")
        require_member_set(manifest["workspace_set"], workspace_set(payload["workspaces"]),
                           name="Ticker Workspace summary workspaces")
        if not self_contained:
            # A hot summary names its workspaces by id and payload digest, so they are resolved;
            # a session-close summary keeps those digests and never resolves a workspace.
            cursor.execute(
                "SELECT snapshot.snapshot_key AS ticker, snapshot.snapshot_id, snapshot.payload_sha256 "
                "FROM " + SNAPSHOT_IDENTITY_RELATION + " WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s "
                "AND snapshot.snapshot_id=ANY(%s::uuid[]) AND snapshot.generated_at<=%s ORDER BY snapshot.snapshot_key",
                (str(cohort_id), TICKER_WORKSPACE_VERSION,
                 [item["snapshot_id"] for item in payload["workspaces"]], cutoff),
            )
            workspaces = [dict(ticker=item["ticker"], snapshot_id=str(item["snapshot_id"]),
                               payload_sha256=item["payload_sha256"]) for item in cursor.fetchall()]
            if workspaces != payload["workspaces"]:
                # r203: members published by their parts resolve through their fast parts.
                workspaces = self._split_summary_workspaces(cursor, cohort_id, payload["workspaces"], workspaces,
                                                            cutoff)
            if workspaces != payload["workspaces"]:
                raise TickerPublicationUnavailable("Ticker Workspace summary is behind current ticker publications")
            if current_release is not None and read_mode != "retained" and sorted(
                (entry["snapshot_key"], str(entry["snapshot_id"]))
                for entry in current_release.entries_of(TICKER_WORKSPACE_VERSION)
            ) != sorted((item["ticker"], str(item["snapshot_id"])) for item in payload["workspaces"]):
                raise TickerPublicationUnavailable("Ticker Workspace summary is behind current ticker publications")
        ids = [str(reference["security_id"]) for reference in payload["references"]]
        reference_cutoff = source_cutoff if read_mode == "retained" else cutoff
        if continuity_rows is None:
            cursor.execute(
                "SELECT security_id, ticker, revision_id, payload_sha256 FROM ref.security_revisions "
                "WHERE security_id=ANY(%s::uuid[]) AND effective_from<=%s "
                "AND (effective_to IS NULL OR effective_to>%s) AND observed_at<=%s "
                "ORDER BY ticker, revision_id",
                (ids, reference_cutoff, reference_cutoff, reference_cutoff),
            )
            current_references = [
                dict(item) for item in cursor.fetchall()
            ]
        else:
            current_references = [
                dict(
                    security_id=item["security_id"],
                    ticker=item["ticker"],
                    revision_id=item["revision_id"],
                    payload_sha256=item["payload_sha256"],
                )
                for item in continuity_rows
            ]
        expected_references = sorted(payload["references"], key=lambda item: (item["ticker"], str(item["security_revision_id"])))
        if not self_contained and not _reference_set_matches(expected_references, current_references):
            raise TickerPublicationUnavailable("Ticker Workspace summary reference identity changed; republish required")
        if read_mode == "retained":
            cursor.execute(
                "SELECT security_id, ticker, revision_id, payload_sha256 FROM ref.security_revisions "
                "WHERE security_id=ANY(%s::uuid[]) AND effective_from<=%s "
                "AND (effective_to IS NULL OR effective_to>%s) AND observed_at<=%s "
                "ORDER BY ticker, revision_id",
                (ids, cutoff, cutoff, cutoff),
            )
            reference_current = _reference_set_matches(expected_references, cursor.fetchall())
        until = action_evidence_until(source_cutoff, cutoff, read_mode)
        cursor.execute(
            "SELECT " + corporate_action_drift_sql() + " AS action_drift",
            corporate_action_drift_params(ids, source_cutoff, until),
        )
        action_drift = cursor.fetchone()["action_drift"]
        if action_drift and read_mode != "retained" and not self_contained:
            raise TickerPublicationUnavailable("Ticker Workspace summary action evidence changed; republish required")
        if read_mode == "retained":
            row = dict(row, _retained_read_state=_retained_read_state(reference_current, action_drift))
        return row

    def workspace_publication(self, *, available_by, cohort_id=None, snapshot_id=None, read_mode="current", session_date=None):
        cutoff = _utc(available_by, "available_by")
        closing_view = read_mode == "session_close" or session_date is not None
        if closing_view:
            if session_date is not None:
                selected = date.fromisoformat(session_date)
                if str(selected) != session_date or not exchange_calendars.get_calendar("XNYS").is_session(session_date):
                    raise ValueError("All Tickers closing date must be an ISO XNYS trading session")
            if snapshot_id is None:
                sessions = self.workspace_closing_sessions(available_by=cutoff, cohort_id=cohort_id)
                target = session_date or _latest_closing_session(sessions)
                snapshot_id = sessions["snapshots"].get(target)
                if snapshot_id is None:
                    raise TickerPublicationUnavailable("No saved All Tickers closing publication for the requested session")
        with self._cursor() as cursor:
            self._begin(cursor)
            row = self._summary_snapshot(cursor, cutoff=cutoff, cohort_id=cohort_id,
                                         snapshot_id=snapshot_id, snapshot_type=TICKER_WORKSPACE_SUMMARY_VERSION,
                                         read_mode="retained" if closing_view else read_mode)
            manifest, payload = row["source_manifest"], row["payload"]
            if closing_view:
                close = exchange_calendars.get_calendar("XNYS").session_close(payload["session"]).to_pydatetime()
                if (row.get("snapshot_class") != "SESSION_CLOSE" or str(row["session_date"]) != payload["session"]
                        or session_date is not None and payload["session"] != session_date
                        or not _stamp(payload["market_time"]) == close <= row["generated_at"] <= cutoff
                        or _stamp(payload["setup"]["market_time"]) != close
                        or any(item["date"] != payload["session"] for item in payload["overview"])):
                    raise TickerPublicationUnavailable("All Tickers publication does not match the selected session close")
            workspaces = payload["workspaces"]
            # Nov 25: rows written with REALTIME_V2_SUMMARY_RUNNING_CLOSE=ON while the session runs carry `bar_date`.
            running_close = row.get("snapshot_class") != "SESSION_CLOSE" and _carries_running_close(payload)
            price_market_time = None
            if row.get("snapshot_class") == "SESSION_CLOSE":
                setup_evidence_refs = deepcopy(payload.get("setup_evidence_refs", {}))
                require_member_set(manifest.get("setup_evidence_set", mapping_identity({})),
                                   mapping_identity(setup_evidence_refs),
                                   name="Ticker Workspace summary setup evidence")
            else:
                # Dec 1 (r202, REALTIME_V2_API_READ_CACHE_V2=ON): the member part below depends only on the summary
                # (its workspace list) - the evidence it names is immutable and durable before the summary published -
                # so it is kept per summary snapshot and digest. `_summary_snapshot` above still checks the summary's
                # identity, references and corporate actions on every read.
                member_key = (str(cohort_id), str(row["snapshot_id"]), row["payload_sha256"], running_close)
                # r204: with the page split switch DUAL / ON, one reader at a time composes a new summary's member part
                # (147 pages); readers that arrive meanwhile (All Tickers, Market Board, Stocks Research, ...) wait for
                # it and take it from the member cache. OFF: no lock, as before.
                single_flight = (getattr(self, "_read_cache_v2", False)
                                 and getattr(self, "_page_split_mode", "OFF") != "OFF")
                with (self._summary_member_lock(member_key) if single_flight else nullcontext()):
                    kept = (self._summary_member_cache.get(member_key)
                            if getattr(self, "_read_cache_v2", False) else None)
                    if kept is not None:
                        setup_evidence_refs, price_market_time = deepcopy(kept[0]), kept[1]
                    else:
                        cursor.execute(
                            "SELECT snapshot.snapshot_key AS ticker, snapshot.payload->'multi' AS multi, "
                            "COALESCE(snapshot.payload->'evidence_index', snapshot.payload->'evidence') AS evidence, "
                            + ("snapshot.payload->'quote' AS quote, " if running_close else "") +
                            "snapshot.source_manifest->'reference' AS reference "
                            "FROM " + SNAPSHOT_RELATION + " "
                            "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_id=ANY(%s::uuid[])",
                            (str(cohort_id), TICKER_WORKSPACE_VERSION, [item["snapshot_id"] for item in workspaces]),
                        )
                        members = cursor.fetchall()
                        if len(members) != len(workspaces):
                            # r203: members published by their parts are composed (their slow parts cached).
                            members = list(members) + self._split_summary_members(
                                cursor, cohort_id, workspaces, members, cutoff, running_close)
                            order = {item["ticker"]: index for index, item in enumerate(workspaces)}
                            members.sort(key=lambda item: order.get(item["ticker"], len(order)))  # the summary's order
                        if len(members) != len(workspaces):
                            raise ValueError("Ticker summary member evidence is missing")
                        setup_evidence_refs = {item["ticker"]: _release_setup_refs(
                            cursor, item, cohort_id=cohort_id, security_id=item["reference"]["security_id"], cutoff=cutoff,
                            frames=("1d",),
                        )["1d"] for item in members}
                        if running_close:
                            price_market_time = _running_close_market_time(payload, members)
                        if getattr(self, "_read_cache_v2", False):
                            self._summary_member_cache.put(member_key, (deepcopy(setup_evidence_refs), price_market_time))
        read_state = row.get("_retained_read_state")
        availability_interval = (
            "1d"
            if row.get("snapshot_class") == "SESSION_CLOSE"
            else "5m"
        )
        # The publication's clock is the market time of the prices its rows show: the 1d chart's (the completed
        # session) as before, or, for running-close rows, the oldest member quote they took their close from.
        market_time = payload["market_time"] if price_market_time is None else price_market_time
        state = _read_availability(
            market_time,
            cutoff,
            availability_interval,
            read_state,
            row["provider_tier"],
        )
        publication = dict(
            cohort_id=str(cohort_id),
            snapshot_id=str(row["snapshot_id"]), payload_sha256=row["payload_sha256"],
            status=state["status"], session=payload["session"],
            market_time=market_time, generated_at=payload["generated_at"],
            read_at=cutoff.isoformat(), expected_market_time=state["expected_market_time"],
            scope_note="Retained Ticker Workspace summary; Dashboard-only scanner fields are unavailable.",
            price_basis="ADJUSTED_DAILY_WITH_RETAINED_QUOTE",
            missing_producers=payload["missing_producers"],
            strategy_ticker_available=False,
        )
        if price_market_time is not None:
            # Only close (and what is measured from it) is live: open / high / low / volume are still the completed
            # session's, named here as on the rows.
            publication.update(
                bar_date=min(item["bar_date"] for item in payload["overview"]),
                daily_market_time=payload["market_time"],
            )
        if read_state is not None:
            publication.update(read_state)
            publication["current_data_available"] = read_state["current_data_available"] and state["status"] == "READY"
        if closing_view:
            publication["read_mode"] = "SESSION_CLOSE"
        if payload.get("reconstruction") is not None:
            publication["reconstruction"] = deepcopy(payload["reconstruction"])
        setup = deepcopy(payload["setup"])
        setup.update(is_fresh=state["status"] == "READY",
                     staleness_sessions=state["staleness_sessions"], publication=publication)
        overview = deepcopy(payload["overview"])
        for row in overview:
            # Nov 26: a stored summary keeps the sector it was built with; read it with the hand-checked overrides
            # (research/gics_sectors.py) so a corrected name is right on every page before the next publication.
            if "sector" in row:
                row["sector"] = effective_sector(row.get("ticker"), row["sector"])
        return dict(overview=overview, setup=setup, publication=publication,
                    workspaces=deepcopy(payload["workspaces"]), setup_evidence_refs=setup_evidence_refs)

    SUMMARY_FALLBACK_DEPTH = 36  # earlier summaries looked at: three hours of five-minute windows

    def summary_member_fallback(self, *, available_by, cohort_id, summary):
        """Nov 28 (P1-2, market_board.MEMBER_FALLBACK_SWITCH): the members a retained summary names unavailable,
        each with its row from the newest earlier summary of the same cohort and session that has it (newest
        first, at most SUMMARY_FALLBACK_DEPTH, each verified by its stored payload and manifest digests). Returns
        None when the summary lacks no member, else {"rows": ticker -> {row, reason, as_of (that summary's cutoff),
        summary_snapshot_id, workspace_snapshot_id}, "missing": members found in none}."""
        cutoff = _utc(available_by, "available_by")
        publication = summary["publication"]
        present = {row["ticker"] for row in summary["overview"]}
        with self._cursor() as cursor:
            self._begin(cursor)
            cursor.execute(
                "SELECT snapshot.payload->'unavailable_members' AS missing, snapshot.generated_at "
                "FROM " + SNAPSHOT_RELATION + " WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s "
                "AND snapshot.snapshot_key='PLATFORM' AND snapshot.snapshot_id=%s",
                (str(cohort_id), TICKER_WORKSPACE_SUMMARY_VERSION, str(publication["snapshot_id"])),
            )
            head = cursor.fetchone()
            missing = sorted(set((head or {}).get("missing") or ()) - present)
            if not missing:
                return None
            cursor.execute(
                "SELECT snapshot.snapshot_id FROM " + SNAPSHOT_IDENTITY_RELATION + " WHERE snapshot.cohort_id=%s "
                "AND snapshot.snapshot_type=%s AND snapshot.snapshot_key='PLATFORM' AND snapshot.session_date=%s "
                "AND snapshot.generated_at<%s AND snapshot.generated_at<=%s "
                "ORDER BY snapshot.generated_at DESC, snapshot.snapshot_id LIMIT %s",
                (str(cohort_id), TICKER_WORKSPACE_SUMMARY_VERSION, publication["session"], head["generated_at"],
                 cutoff, self.SUMMARY_FALLBACK_DEPTH),
            )
            earlier = [str(row["snapshot_id"]) for row in cursor.fetchall()]
            rows, wanted = {}, set(missing)
            for snapshot_id in earlier:
                if not wanted:
                    break
                cursor.execute(
                    "SELECT snapshot.payload, snapshot.source_manifest, snapshot.payload_sha256, "
                    "snapshot.source_manifest_sha256 FROM " + SNAPSHOT_RELATION + " WHERE snapshot.snapshot_id=%s",
                    (snapshot_id,),
                )
                found = cursor.fetchone()
                if found is None or found["payload"] is None:
                    continue
                payload = found["payload"]
                if (canonical_sha256(payload) != found["payload_sha256"]
                        or canonical_sha256(found["source_manifest"]) != found["source_manifest_sha256"]
                        or payload.get("version") != TICKER_WORKSPACE_SUMMARY_VERSION
                        or str(payload.get("cohort_id")) != str(cohort_id)
                        or payload.get("session") != publication["session"]):
                    logging.getLogger(__name__).warning("Summary %s skipped for the member fallback: digest drift",
                                                        snapshot_id)
                    continue
                workspaces = {item["ticker"]: item for item in payload["workspaces"]}
                for row in payload["overview"]:
                    ticker = row["ticker"]
                    if ticker not in wanted or ticker not in workspaces:
                        continue
                    row = deepcopy(row)
                    if "sector" in row:
                        row["sector"] = effective_sector(ticker, row["sector"])
                    rows[ticker] = dict(
                        row=row, reason="NOT_IN_PUBLICATION", as_of=payload["generated_at"],
                        summary_snapshot_id=snapshot_id,
                        workspace_snapshot_id=str(workspaces[ticker]["snapshot_id"]),
                    )
                    wanted.discard(ticker)
        return dict(rows=rows, missing=sorted(wanted))

    def scan_patterns(self, *, interval, limit, available_by, cohort_id=None, snapshot_id=None, read_mode="current", session_date=None):
        if interval not in PATTERN_WATCH_INTERVALS:
            raise ValueError("Unsupported Pattern Watch interval")
        if not 1 <= limit <= 1500:
            raise ValueError("Pattern Watch limit must be within [1, 1500]")
        cutoff = _utc(available_by, "available_by")
        closing_view = read_mode == "session_close" or session_date is not None
        if closing_view:
            if session_date is not None:
                selected = date.fromisoformat(session_date)
                if str(selected) != session_date or not exchange_calendars.get_calendar("XNYS").is_session(session_date):
                    raise ValueError("Pattern Watch closing date must be an ISO XNYS trading session")
            if snapshot_id is None:
                sessions = self.pattern_closing_sessions(available_by=cutoff, cohort_id=cohort_id)
                target = session_date or _latest_closing_session(sessions)
                snapshot_id = sessions["snapshots"].get(target)
                if snapshot_id is None:
                    raise TickerPublicationUnavailable("No saved Pattern Watch closing publication for the requested session")
        with self._cursor() as cursor:
            self._begin(cursor)
            row = self._summary_snapshot(cursor, cutoff=cutoff, cohort_id=cohort_id,
                                         snapshot_id=snapshot_id, snapshot_type=PATTERN_WATCH_PUBLICATION_VERSION,
                                         read_mode="retained" if closing_view else read_mode)
            if closing_view and (row.get("snapshot_class") != "SESSION_CLOSE"
                    or session_date is not None and str(row["session_date"]) != session_date):
                raise TickerPublicationUnavailable("Pattern Watch publication does not match the selected session close")
            view = row["payload"]["views"].get(interval)
            if view is None or view["status"] != "COMPLETE":
                raise TickerPublicationUnavailable(f"Pattern Watch {interval} has no complete stored interval publication")
            if closing_view:
                close = exchange_calendars.get_calendar("XNYS").session_close(str(row["session_date"])).to_pydatetime()
                if not _stamp(view["market_time"]) <= close <= row["generated_at"] <= cutoff:
                    raise TickerPublicationUnavailable("Pattern Watch clocks extend beyond the selected session close")
            read_state = row.get("_retained_read_state")
            state = _read_availability(
                view["market_time"],
                cutoff,
                interval,
                read_state,
                row["provider_tier"],
            )
            for reference in row["payload"]["references"]:
                if view["evidence_storage"] == "RELEASE_ONLY" or row.get("snapshot_class") == "SESSION_CLOSE":
                    continue
                refs = view["analysis_refs"].get(reference["ticker"], ())
                if sum(item["evidence_type"] == EvidenceType.FEATURE_SNAPSHOT.value for item in refs) != 1:
                    raise ValueError("Pattern Watch completed analysis receipt is missing")
                resolve_release_evidence_refs_cursor(cursor, tuple(EvidenceRef(
                    UUID(item["cohort_id"]), UUID(item["evidence_id"]), EvidenceType(item["evidence_type"]),
                    _stamp(item["market_time"]), item["payload_sha256"],
                ) for item in refs), security_id=UUID(str(reference["security_id"])), known_by=cutoff)
        result = deepcopy(view)
        result["results"] = result["results"][:limit]
        forming_view = (row["payload"].get("forming_views") or {}).get(interval)
        if forming_view is not None:
            # Nov 23: REALTIME_V2_PATTERN_WATCH_FORMING_BAR=ON - the same frame measured with today's developing bar,
            # beside (never instead of) the completed-bar rows.
            result["forming_bar_view"] = deepcopy(forming_view)
        result.update(status=state["status"], read_source=PATTERN_WATCH_PUBLICATION_VERSION,
                      provider_fetch_performed=False, publication=dict(
                          cohort_id=str(cohort_id), snapshot_id=str(row["snapshot_id"]),
                          source_generation=row["source_generation"], generated_at=row["generated_at"].isoformat(),
                          market_time=view["market_time"], read_at=cutoff.isoformat(), status=state["status"],
                          workspaces=deepcopy(row["payload"]["workspaces"]),
                      ))
        if read_state is not None:
            result["publication"].update(read_state)
            result["publication"]["current_data_available"] = read_state["current_data_available"] and state["status"] == "READY"
        if closing_view:
            result["publication"].update(session=str(row["session_date"]), read_mode="SESSION_CLOSE")
        if row["payload"].get("reconstruction") is not None:
            result["publication"]["reconstruction"] = deepcopy(row["payload"]["reconstruction"])
        return result

    def _snapshot_identity(self, symbol, cutoff, cohort_id, snapshot_id=None, read_mode="current", *, strict_snapshot=False):
        identity, cohort, read_state, notice, _representation = self._snapshot_identity_ex(
            symbol, cutoff, cohort_id, snapshot_id, read_mode, strict_snapshot=strict_snapshot)
        return identity, cohort, read_state, notice

    def _pinned_part(self, cursor, selected):
        """r203: a pinned page id that is not in the catalog may be a page published by its parts: its fast part."""
        from .ticker_page_split import TICKER_PAGE_FAST_VERSION, fast_snapshot_id

        try:
            part_id = str(fast_snapshot_id(selected))
        except (TypeError, ValueError):
            return False
        cursor.execute(
            "SELECT snapshot_id, cohort_id, snapshot_type, snapshot_key FROM rt.snapshot_catalog "
            "WHERE snapshot_id=%s",
            (part_id,),
        )
        part = cursor.fetchone()
        return part is not None and part["snapshot_type"] == TICKER_PAGE_FAST_VERSION

    def _snapshot_identity_ex(self, symbol, cutoff, cohort_id, snapshot_id=None, read_mode="current", *,
                              strict_snapshot=False):
        """`_snapshot_identity` plus the page's representation (r203: FULL, or SPLIT for a page published by its
        parts - the identity is the page's either way)."""
        from .ticker_page_split import (
            REPRESENTATION_FULL, REPRESENTATION_SPLIT, TICKER_PAGE_FAST_VERSION, entry_representation,
            fast_snapshot_id,
        )

        representation = REPRESENTATION_FULL
        with self._cursor() as cursor:
            self._begin(cursor)
            if cohort_id is None:
                active = _active_cohort(cursor, cutoff)
                if active is None:
                    raise TickerPublicationUnavailable("Ticker active cohort is unavailable")
                cohort_id = UUID(str(active["cohort_id"]))
            notice = None
            selected = str(snapshot_id) if snapshot_id is not None else None
            if selected is not None:
                cursor.execute(
                    "SELECT snapshot_id, cohort_id, snapshot_type, snapshot_key FROM rt.snapshot_catalog "
                    "WHERE snapshot_id=%s",
                    (selected,),
                )
                pinned = cursor.fetchone()
                if pinned is None and self._pinned_part(cursor, selected):
                    pinned, representation = True, REPRESENTATION_SPLIT
                if pinned is None:
                    if strict_snapshot:
                        raise TickerPublicationUnavailable("Selected ticker closing snapshot is no longer retained; no current view was substituted")
                    # Per-ticker workspaces are hot-only; a pin that left the hot window reads the current view.
                    notice = dict(code="PINNED_WORKSPACE_EXPIRED", message=PINNED_WORKSPACE_NOTICE,
                                  requested_snapshot_id=selected)
                    selected = None
            if selected is None:
                if read_mode == "retained":
                    entries = self._latest_release_entries(
                        cursor,
                        cohort_id,
                        (TICKER_WORKSPACE_VERSION,),
                        symbol,
                        cutoff,
                    )
                    entry = entries[0] if entries else None
                else:
                    release = self._release(cursor, cohort_id)
                    entry = release.entry(TICKER_WORKSPACE_VERSION, symbol) if release is not None else None
                if entry is None:
                    raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
                selected = str(entry["snapshot_id"])
                representation = entry_representation(entry)
            split = representation == REPRESENTATION_SPLIT
            statement = _snapshot_identity_statement(read_mode, split=split)
            parameters = (str(cohort_id), TICKER_PAGE_FAST_VERSION if split else TICKER_WORKSPACE_VERSION, symbol,
                          cutoff, cutoff, cutoff, cutoff)
            if read_mode == "current":
                parameters += (cutoff,)
            parameters += (str(fast_snapshot_id(selected)) if split else selected,)
            cursor.execute(statement, parameters)
            row = cursor.fetchone()
            if row is None:
                raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
            if str(row["snapshot_id"]) != selected:
                raise ValueError("Ticker publication does not match the requested snapshot")
            reference = row["reference"]
            source_cutoff = publication_source_cutoff(row["generated_at"], row.get("reconstruction"),
                session_date=row.get("session_date"), market_time=row.get("market_time"))
            continuity_manifest = {
                "cohort_id": str(cohort_id),
                "identity_continuity_sha256": row.get(
                    "manifest_identity_continuity_sha256"
                ),
                "known_by": row.get("manifest_known_by"),
                "history_scope_chain": row.get(
                    "manifest_history_scope_chain"
                ) or (),
            }
            expected_source_manifest_sha256, continuity_rows = (
                source_manifest_identity_cursor(
                    cursor,
                    continuity_manifest,
                    manifest_id=row.get("cohort_manifest_id"),
                    cohort_manifest_sha256=row[
                        "cohort_manifest_sha256"
                    ],
                    history_binding_sha256=row[
                        "history_binding_sha256"
                    ],
                    cutoff=source_cutoff,
                )
            )
            if (
                row["manifest_version"] != TICKER_WORKSPACE_VERSION
                or reference["ticker"] != symbol
                or row["manifest_cohort_sha256"]
                != expected_source_manifest_sha256
                or row["manifest_history_binding_sha256"]
                != row["history_binding_sha256"]
                or str(row["manifest_cohort_id"]) != str(cohort_id)
                or row["manifest_provider_tier"] != row["provider_tier"]
                or row["manifest_source_generation"] != row["source_generation"]
            ):
                raise ValueError("Ticker stored publication identity drift")
            reference_cutoff = source_cutoff if read_mode == "retained" else cutoff
            if continuity_rows is None:
                cursor.execute(
                    "SELECT revision_id, payload_sha256 FROM ref.security_revisions "
                    "WHERE security_id=%s AND ticker=%s AND effective_from<=%s "
                    "AND (effective_to IS NULL OR effective_to>%s) AND observed_at<=%s "
                    "ORDER BY effective_from DESC, observed_at DESC, revision_id",
                    (str(reference["security_id"]), symbol, reference_cutoff, reference_cutoff, reference_cutoff),
                )
                references = cursor.fetchall()
            else:
                references = tuple(
                    continuity
                    for continuity in continuity_rows
                    if continuity["ticker"] == symbol
                )
            if not _reference_matches(reference, references):
                raise TickerPublicationUnavailable("Ticker reference identity changed; republish required")
            if read_mode == "retained":
                cursor.execute(
                    "SELECT revision_id, payload_sha256 FROM ref.security_revisions "
                    "WHERE security_id=%s AND ticker=%s AND effective_from<=%s "
                    "AND (effective_to IS NULL OR effective_to>%s) AND observed_at<=%s "
                    "ORDER BY effective_from DESC, observed_at DESC, revision_id",
                    (str(reference["security_id"]), symbol, cutoff, cutoff, cutoff),
                )
                reference_current = _reference_matches(reference, cursor.fetchall())
            until = action_evidence_until(source_cutoff, cutoff, read_mode)
            cursor.execute(
                "SELECT " + corporate_action_drift_sql(single=True) + " AS action_drift",
                corporate_action_drift_params(str(reference["security_id"]), source_cutoff, until),
            )
            action_drift = cursor.fetchone()["action_drift"]
            if action_drift and read_mode != "retained":
                raise TickerPublicationUnavailable("Ticker action evidence changed; republish required")
        identity = (
            str(row["snapshot_id"]), row["source_manifest_sha256"], row["payload_sha256"],
        )
        read_state = _retained_read_state(reference_current, action_drift) if read_mode == "retained" else None
        return identity, UUID(str(cohort_id)), read_state, notice, representation

    def _store_quote(self, ticker, quote, cutoff):
        """G78/B20 (Nov 6): during a running session, the ticker's current price from the Equity store.

        A publication's quote falls back to the previous close whenever its intraday history is incomplete (a missed
        window leaves a 5-minute hole for the day), which left every page without today's price. Returns the latest
        final RTH 5-minute close recorded by `cutoff`, dated today, with the change from the stored quote's close;
        None outside a running session or when nothing newer is stored."""
        calendar = exchange_calendars.get_calendar("XNYS")
        running = _running_session(calendar, cutoff)
        if running is None or str(quote["trade_date"]) >= running:
            return None
        with self._cursor() as cursor:
            self._begin(cursor)
            if self._quote_by_instrument:
                # Same rows, found through the instrument index and the session's own partition: the ticker filter
                # alone has no index and reads every partition (Nov 23: ~3 s of a read slot per quote).
                cursor.execute(STORE_QUOTE_BY_INSTRUMENT_SQL, (ticker, ticker, running, cutoff, cutoff, running))
            else:
                cursor.execute(STORE_QUOTE_SQL, (ticker, running, cutoff, cutoff))
            row = cursor.fetchone()
        if row is None:
            return None
        return _store_quote_value(quote, row, running)

    def _live_1m_quote(self, answer, chart_source, cutoff):
        """Dec 1 (r202, REALTIME_V2_API_LIVE_1M_QUOTES=ON): `answer` (the publication's quote or its 5m_store answer)
        or, when newer, the running session's newest final 1-minute close of the workspace's instrument
        (`_live_1m_quote_value`). None keeps `answer`: outside a running session, for a non-Advanced publication, or
        when no newer bar is stored."""
        running = _running_session(exchange_calendars.get_calendar("XNYS"), cutoff)
        if running is None or chart_source.get("provider_tier") != "MASSIVE_ADVANCED":
            return None
        bounds = _session_bounds(running)
        with self._cursor() as cursor:
            self._begin(cursor)
            cursor.execute(LIVE_1M_SQL, ([int(chart_source["instrument_id"])], running, bounds[0], cutoff, cutoff))
            row = cursor.fetchone()
        return _live_1m_quote_value(answer, row, running, bounds)

    def _snapshot(self, ticker, cutoff, cohort_id, snapshot_id=None, read_mode="current", *, strict_snapshot=False):
        symbol = ticker.strip().upper()
        if not _TICKER_PATTERN.fullmatch(symbol):
            raise ValueError("Invalid ticker workspace symbol")
        identity, resolved_cohort_id, read_state, notice, representation = self._snapshot_identity_ex(
            symbol, cutoff, cohort_id, snapshot_id, read_mode, strict_snapshot=strict_snapshot)
        cache_key = (str(resolved_cohort_id), symbol, identity[0])
        cached = self._snapshot_cache.get(cache_key)
        if cached is None or cached[0] != identity:
            with self._load_lock(cache_key[:2]):
                cached = self._snapshot_cache.get(cache_key)
                if cached is None or cached[0] != identity:
                    # r203: a page is cached by its id and digests whichever representation loaded it (byte-equal).
                    split = {} if representation == "FULL" else {"representation": representation}
                    cached = (identity, self._load_snapshot(
                        symbol, cutoff, resolved_cohort_id, UUID(identity[0]), read_mode, **split))
                    self._snapshot_cache.put(cache_key, cached)
        result = _with_retained_state(cached[1], read_state)
        return dict(result, _pin_notice=notice) if notice is not None else result

    @staticmethod
    def _page_row_statement(read_mode, snapshot_type, cohort_id, symbol, cutoff, snapshot_id):
        """`_load_snapshot`'s row statement and parameters (r203: also for a page's fast part, by its type and id)."""
        statement = (
            "SELECT snapshot.*, "
            "manifest.manifest_id AS cohort_manifest_id,"
            "manifest.manifest_sha256 AS cohort_manifest_sha256,"
            "history_binding.binding_sha256 "
            "AS history_binding_sha256 "
            "FROM " + SNAPSHOT_RELATION + " "
            "JOIN rt.cohorts AS cohort ON cohort.cohort_id=snapshot.cohort_id "
            "JOIN rt.subscription_manifests AS manifest ON manifest.manifest_id=cohort.manifest_id "
            "LEFT JOIN rt.cohort_history_bindings AS history_binding "
            "ON history_binding.target_cohort_id=cohort.cohort_id "
            + (_CURRENT_SCREENING_JOIN if read_mode == "current" else "") +
            "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_key=%s "
            "AND snapshot.generated_at<=%s AND cohort.created_at<=%s AND cohort.effective_at<=%s "
            "AND manifest.created_at<=%s "
        )
        parameters = (str(cohort_id), snapshot_type, symbol, cutoff, cutoff, cutoff, cutoff)
        if read_mode == "current":
            statement += "AND screening.generated_at<=%s AND snapshot.provider_tier=screening.provider_tier "
            parameters += (cutoff,)
        statement += "AND snapshot.snapshot_id=%s"
        return statement, (*parameters, str(snapshot_id))

    def _full_page_row(self, cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode):
        cursor.execute(*self._page_row_statement(read_mode, TICKER_WORKSPACE_VERSION, cohort_id, symbol, cutoff,
                                                 snapshot_id))
        row = cursor.fetchone()
        if row is None or row["payload"] is None:
            raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
        if str(row["snapshot_id"]) != str(snapshot_id):
            raise ValueError("Ticker payload does not match its selected snapshot")
        return row

    def _slow_part(self, cursor, header, *, cohort_id, symbol, cutoff, fast_payload=None):
        """The verified slow part a fast header names, from `_slow_cache` or read (one statement)."""
        from .ticker_page_split import TICKER_PAGE_SLOW_VERSION

        slow_id = str(header["slow_snapshot_id"])
        key = (str(cohort_id), symbol, slow_id)
        slow = self._slow_cache.get(key)
        if slow is None:
            cursor.execute(_SLOW_PART_SQL, ([slow_id], str(cohort_id), TICKER_PAGE_SLOW_VERSION, cutoff))
            slow = _verified_slow_part(cursor.fetchone(), slow_id, cohort_id=cohort_id, symbol=symbol, header=header,
                                       fast_payload=fast_payload)
            self._slow_cache.put(key, slow)
        elif (slow.payload_sha256, slow.manifest_sha256) != (header.get("slow_payload_sha256"),
                                                            header.get("slow_manifest_sha256")):
            raise _PartsUnavailable("SLOW_MISMATCH")
        elif slow.generated_at > cutoff:
            raise _PartsUnavailable("SLOW_AFTER_CUTOFF")
        return slow

    def _composed_page_row(self, cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode):
        """(row, slow part): the page row composed from its parts, shaped like `_full_page_row`'s (the fast part's
        catalog and cohort columns, the page id, payload and digest). Raises _PartsUnavailable."""
        from .ticker_page_split import TICKER_PAGE_FAST_VERSION, fast_snapshot_id

        cursor.execute(*self._page_row_statement(read_mode, TICKER_PAGE_FAST_VERSION, cohort_id, symbol, cutoff,
                                                 fast_snapshot_id(snapshot_id)))
        fast = cursor.fetchone()
        header = _split_header(fast, snapshot_id, symbol=symbol)
        slow = self._slow_part(cursor, header, cohort_id=cohort_id, symbol=symbol, cutoff=cutoff,
                               fast_payload=fast["payload"])
        payload, digest = _composed_payload(fast, slow, header, snapshot_id, cohort_id=cohort_id, symbol=symbol)
        row = dict(fast, snapshot_id=str(snapshot_id), snapshot_type=TICKER_WORKSPACE_VERSION, payload=payload,
                   payload_sha256=digest)
        return row, slow

    def _page_row(self, cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode, representation):
        """(row, slow part or None). SPLIT: composed from the parts, else the page is unavailable. FULL: the stored
        page; with the switch ON the parts are tried first and any missing / mismatching part falls back to it."""
        if representation == "SPLIT":
            try:
                return self._composed_page_row(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode)
            except _PartsUnavailable as error:
                self._split_reads.note("UNAVAILABLE", ticker=symbol, page=snapshot_id, reason=error.reason)
                raise TickerPublicationUnavailable(
                    "Ticker Workspace page parts are not available for this publication") from None
        if getattr(self, "_page_split_mode", "OFF") == "ON":
            try:
                with _read_savepoint(cursor):
                    composed = self._composed_page_row(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode)
            except _PartsUnavailable as error:
                if error.reason == "FAST_MISSING":  # a page the writer stored in full only
                    self._split_reads.note("FULL")
                else:
                    self._split_reads.note("FULL_FALLBACK", ticker=symbol, page=snapshot_id, reason=error.reason)
            except Exception as error:  # noqa: BLE001 - the stored full page answers
                self._split_reads.note("FULL_FALLBACK", ticker=symbol, page=snapshot_id,
                                       reason=f"ERROR:{type(error).__name__}")
            else:
                self._split_reads.note("COMPOSED")
                return composed
        return self._full_page_row(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode), None

    def _split_shadow(self, cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode, row):
        """DUAL: compose the page from its parts beside the full page just loaded and log whether the two are
        byte-equal (jsonb order). Never changes the answer; a page without a fast part is not logged."""
        import json

        try:
            with _read_savepoint(cursor):
                composed, slow = self._composed_page_row(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode)
        except _PartsUnavailable as error:
            if error.reason != "FAST_MISSING":
                logging.getLogger(__name__).warning(
                    "ticker_page_split_shadow ticker=%s page=%s slow=None equal=false reason=%s",
                    symbol, snapshot_id, error.reason)
            return
        except Exception as error:  # noqa: BLE001
            logging.getLogger(__name__).warning(
                "ticker_page_split_shadow ticker=%s page=%s slow=None equal=false reason=ERROR:%s",
                symbol, snapshot_id, type(error).__name__)
            return
        equal = (json.dumps(composed["payload"], separators=(",", ":"))
                 == json.dumps(row["payload"], separators=(",", ":"))
                 and composed["payload_sha256"] == row["payload_sha256"]
                 and composed["source_manifest_sha256"] == row["source_manifest_sha256"])
        logging.getLogger(__name__).warning(
            "ticker_page_split_shadow ticker=%s page=%s slow=%s equal=%s reason=%s", symbol, snapshot_id,
            slow.snapshot_id, "true" if equal else "false", "OK" if equal else "BYTES_DIFFER")

    def _slow_evidence_refs(self, cursor, slow, manifest, payload, *, cohort_id, security_id, cutoff):
        """`_release_setup_refs` (+ `_verified_evidence_bodies`) of a composed page: the evidence the slow part pins
        is resolved and its bodies verified on the first load of a page composed from it, then kept with the slow
        part; each page rebuilds its own mapping (its `published_at` is a fast field)."""
        if slow.evidence_digests is None:
            refs, _metrics = _embedded_setup_refs(payload, cohort_id=cohort_id)
            resolved = resolve_release_evidence_refs_cursor(
                cursor, tuple(refs.values()), security_id=UUID(str(security_id)), known_by=cutoff,
            )
            digests = {str(ref.evidence_id): resolved[ref.evidence_id].payload_sha256 for ref in refs.values()}
            if "chart_refs" in payload:
                _verified_evidence_bodies(cursor, manifest, payload, cohort_id=cohort_id, cutoff=cutoff)
            slow.evidence_digests = digests
        refs, metrics = _embedded_setup_refs(payload, cohort_id=cohort_id)
        return {frame: _setup_ref_mapping(ref, slow.evidence_digests[str(ref.evidence_id)], metrics[frame])
                for frame, ref in refs.items()}

    def _load_snapshot(self, symbol, cutoff, cohort_id, snapshot_id, read_mode="current", representation="FULL"):
        with self._cursor() as cursor:
            self._begin(cursor)
            row, slow = self._page_row(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode, representation)
            manifest, payload = row["source_manifest"], row["payload"]
            source_cutoff = publication_source_cutoff(row["generated_at"], manifest.get("reconstruction"),
                session_date=row.get("session_date"), market_time=payload["quote"]["as_of"])
            expected_source_manifest_sha256, continuity_rows = (
                self._manifest_identity(
                    cursor,
                    manifest,
                    manifest_id=row.get("cohort_manifest_id"),
                    cohort_manifest_sha256=row[
                        "cohort_manifest_sha256"
                    ],
                    history_binding_sha256=row[
                        "history_binding_sha256"
                    ],
                    cutoff=source_cutoff,
                )
            )
            if (
                canonical_sha256(manifest) != row["source_manifest_sha256"]
                # r204: a composed page's digest was just computed from this same object (`_composed_payload`,
                # checked against the fast part's header and the page id); a stored page is hashed as before.
                or (slow is None and canonical_sha256(payload) != row["payload_sha256"])
                or manifest["version"] != TICKER_WORKSPACE_VERSION or payload["version"] != TICKER_WORKSPACE_VERSION
                or payload["ticker"] != symbol or manifest["reference"]["ticker"] != symbol
                or manifest["source_manifest_sha256"]
                != expected_source_manifest_sha256
                or str(manifest["cohort_id"]) != str(cohort_id)
                or manifest["provider_tier"] != row["provider_tier"]
                or manifest["source_generation"] != row["source_generation"]
                or payload["provider_fetch_performed"] is not False or payload["execution_permission"] is not False
                or payload.get("reconstruction") != manifest.get("reconstruction")
            ):
                raise ValueError("Ticker stored publication identity/checksum drift")
            reference = manifest["reference"]
            reference_cutoff = source_cutoff if read_mode == "retained" else cutoff
            if continuity_rows is None:
                cursor.execute(
                    "SELECT revision_id, payload_sha256 FROM ref.security_revisions "
                    "WHERE security_id=%s AND ticker=%s AND effective_from<=%s "
                    "AND (effective_to IS NULL OR effective_to>%s) AND observed_at<=%s "
                    "ORDER BY effective_from DESC, observed_at DESC, revision_id",
                    (str(reference["security_id"]), symbol, reference_cutoff, reference_cutoff, reference_cutoff),
                )
                references = cursor.fetchall()
            else:
                references = tuple(
                    continuity
                    for continuity in continuity_rows
                    if continuity["ticker"] == symbol
                )
            if not _reference_matches(reference, references):
                raise TickerPublicationUnavailable("Ticker reference identity changed; republish required")
            until = action_evidence_until(source_cutoff, cutoff, read_mode)
            cursor.execute(
                "SELECT " + corporate_action_drift_sql(single=True) + " AS action_drift",
                corporate_action_drift_params(str(reference["security_id"]), source_cutoff, until),
            )
            if cursor.fetchone()["action_drift"] and read_mode != "retained":
                raise TickerPublicationUnavailable("Ticker action evidence changed; republish required")
            if slow is None:
                evidence_refs = _release_setup_refs(cursor, payload, cohort_id=cohort_id,
                                                    security_id=reference["security_id"], cutoff=cutoff)
                if "chart_refs" in payload:
                    _verified_evidence_bodies(cursor, manifest, payload, cohort_id=cohort_id, cutoff=cutoff)
                if getattr(self, "_page_split_mode", "OFF") == "DUAL":  # r203: the composed page beside this one
                    self._split_shadow(cursor, symbol, cutoff, cohort_id, snapshot_id, read_mode, row)
            else:  # r203: a composed page; its slow part's evidence is verified once
                evidence_refs = self._slow_evidence_refs(cursor, slow, manifest, payload, cohort_id=cohort_id,
                                                         security_id=reference["security_id"], cutoff=cutoff)
        result = deepcopy(payload)
        result["_chart_source"] = _chart_source(
            manifest,
            cohort_id=cohort_id,
            snapshot_id=snapshot_id,
        )
        result["evidence_refs"] = evidence_refs
        result["context"]["cohort"].update(
            snapshot_id=str(row["snapshot_id"]), payload_sha256=row["payload_sha256"],
        )
        return result

    def raw_five_minute_bars(self, ticker, *, available_by, cohort_id, start):
        """Nov 30 (user, Market Board index band): the final RTH 5-minute bars (raw prices) of one ticker with
        `start <= bar_start` known at `available_by`, as chart-like points (time = bar start, open, close). The stored
        5-minute chart keeps about ten sessions; the band needs fourteen. The instrument is the current workspace
        publication's, as the forming-bar read takes it."""
        from .equity_bar_repository import load_known_bar_revisions_cursor

        cutoff = _utc(available_by, "available_by")
        payload = self._snapshot(ticker, cutoff, cohort_id, None, "current", strict_snapshot=False)
        instrument_id = int(payload["_chart_source"]["instrument_id"])
        with self._cursor() as cursor:
            self._begin(cursor)
            loaded = load_known_bar_revisions_cursor(
                cursor, instrument_ids=(instrument_id,), interval="5m", basis="RAW_UNADJUSTED", known_by=cutoff,
                start=_utc(start, "start"), end=cutoff, scopes=("RTH",))
        return [dict(time=int(row["bar_start"].timestamp()), open=float(row["open_price"]),
                     close=float(row["close_price"]))
                for row in loaded.get(instrument_id, ()) if row["is_final"]]

    def read(self, ticker, contract, *, available_by, cohort_id=None, interval="1d", period="1y", report_limit=12,
             days_forward=30, snapshot_id=None, read_mode="current", session_date=None):
        cutoff = _utc(available_by, "available_by")
        if read_mode not in {"current", "retained", "session_close"}:
            raise ValueError("Unsupported ticker read mode")
        if contract == "patterns" and interval not in PATTERN_WATCH_INTERVALS:
            raise ValueError("Pattern Watch supports only 30m, 1h, 1d, 1wk and 1mo")
        if contract == "sessions":
            return self.closing_sessions(ticker, available_by=cutoff, cohort_id=cohort_id)
        if session_date is not None:
            if contract != "publication":
                raise ValueError("Ticker date selection resolves through the workspace publication")
            selected = date.fromisoformat(session_date)
            if str(selected) != session_date or not exchange_calendars.get_calendar("XNYS").is_session(session_date):
                raise ValueError("Ticker closing date must be an ISO XNYS trading session")
            if snapshot_id is None:
                sessions = self.closing_sessions(ticker, available_by=cutoff, cohort_id=cohort_id)
                snapshot_id = sessions["snapshots"].get(session_date)
                if snapshot_id is None:
                    raise TickerPublicationUnavailable("No retained ticker closing view for the requested session")
            read_mode = "session_close"
        closing_view = read_mode == "session_close"
        if closing_view and contract == "publication" and snapshot_id is None:
            sessions = self.closing_sessions(ticker, available_by=cutoff, cohort_id=cohort_id)
            target = _latest_closing_session(sessions)
            if target is None:
                raise TickerPublicationUnavailable("No retained ticker closing view is available")
            snapshot_id = sessions["snapshots"][target]
        if closing_view and (snapshot_id is None or cohort_id is None):
            raise ValueError("Ticker closing reads require an explicit cohort and snapshot")
        if snapshot_id is not None and cohort_id is None:
            raise ValueError("Pinned ticker reads require an explicit cohort")
        payload = self._snapshot(ticker, cutoff, cohort_id, snapshot_id,
            "retained" if closing_view else read_mode, strict_snapshot=closing_view)
        if closing_view:
            quote = payload["quote"]
            calendar = exchange_calendars.get_calendar("XNYS")
            if (quote["source"] not in {"daily", "5m"} or not calendar.is_session(quote["trade_date"])
                    or _stamp(quote["as_of"]) != calendar.session_close(quote["trade_date"]).to_pydatetime()
                    or session_date is not None and quote["trade_date"] != session_date):
                raise TickerPublicationUnavailable("Ticker publication does not match the selected session close")
        read_state = payload.get("_retained_read_state")
        provider_tier = payload["_chart_source"]["provider_tier"]
        if contract == "forming":
            # Nov 12 (user): the chart's developing bar, built at read time from stored final bars; display only.
            from .ticker_forming_bar import FORMING_INTERVALS, load_forming_bar_cursor, xnys_sessions

            if interval not in FORMING_INTERVALS:
                raise ValueError("Forming bars cover 5m, 15m, 30m, 1h, 1d, 1wk and 1mo")
            if closing_view:  # a past session's closing view has no developing bar
                return dict(interval=interval, status="NONE", reason="CLOSING_VIEW", point=None)
            with self._cursor() as cursor:
                self._begin(cursor)
                return load_forming_bar_cursor(
                    cursor, instrument_id=int(payload["_chart_source"]["instrument_id"]), interval=interval,
                    now=cutoff, sessions=xnys_sessions,
                )
        if contract == "publication":
            context = payload["context"]["cohort"]
            quote = payload["quote"]
            quote_interval = "5m" if quote["source"] == "5m" else "1d"
            state = _read_availability(
                quote["as_of"],
                cutoff,
                quote_interval,
                read_state,
                provider_tier,
            )
            serving = deepcopy(read_state) if read_state is not None else {}
            if serving:
                serving["current_data_available"] = serving["current_data_available"] and state["status"] == "READY"
                if _availability(
                    quote["as_of"],
                    cutoff,
                    quote_interval,
                    provider_tier,
                )["status"] != "READY":
                    serving["section_warnings"]["market"] = "Market data is not current; displaying the retained publication."
            publication = dict(
                cohort_id=str(cohort_id or context.get("cohort_id")), snapshot_id=context["snapshot_id"],
                payload_sha256=context["payload_sha256"], ticker=payload["ticker"],
                market_time=payload["quote"]["as_of"],
                generated_at=payload["multi"]["as_of"], read_at=cutoff.isoformat(),
                evidence_refs=deepcopy(payload["evidence_refs"]), **state, **serving)
            notice = payload.get("_pin_notice")
            if notice is not None:
                publication.update(notice=notice["message"], notice_code=notice["code"],
                                   requested_snapshot_id=notice["requested_snapshot_id"])
            if closing_view:
                publication.update(read_mode="SESSION_CLOSE", session=quote["trade_date"])
            if payload.get("reconstruction") is not None:
                publication["reconstruction"] = deepcopy(payload["reconstruction"])
            return publication
        if contract == "profile":
            result = deepcopy(payload["profile"])
            result["fundamental_reports"] = result["fundamental_reports"][:report_limit]
            security = result.get("security")
            if isinstance(security, dict) and "sector" in security:  # Nov 26: read with the sector overrides
                security["sector"] = effective_sector(security.get("ticker") or ticker, security["sector"])
            return result
        if contract == "calendar":
            result = deepcopy(payload["calendar"])
            horizon = cutoff + timedelta(days=days_forward)
            result["data"]["events"] = [
                row for row in result["data"]["events"]
                if _stamp(row["scheduled_time"]) <= horizon
            ]
            return result
        if contract in {"chart", "patterns", "channel"}:
            by_reference = contract == "chart" and "chart_refs" in payload
            values = payload["chart_refs"] if by_reference else payload[
                {"chart": "charts", "patterns": "patterns", "channel": "channels"}[contract]]
            gap_group = None
            if interval not in values:
                # Nov 28 (P1-2): REALTIME_V2_API_CHART_GAP_FALLBACK (ticker_chart_gaps); OFF refuses as before.
                gap_group = self._gap_fallback(payload, interval) if by_reference else None
                if gap_group is None:
                    raise TickerPublicationUnavailable(payload["missing_producers"].get(f"chart:{interval}", "RETAINED_INTERVAL_UNAVAILABLE"))
            _read_availability(
                payload["chart_market_times"][interval] if gap_group is None
                else payload["_chart_source"]["bar_lineage"]["groups"][gap_group]["last_bar_end"],
                cutoff,
                interval,
                read_state,
                provider_tier,
            )
            if gap_group is not None:
                result = self._gap_chart(payload, interval, gap_group)
            else:
                result = self._chart(payload, interval) if by_reference else values[interval]
            if contract == "patterns":
                # Nov 23 (user): the price at the window cutoff beside the completed-bar analysis (additive keys;
                # `last_close` keeps its meaning). Built from the same workspace, never stored.
                live = live_fields(None, payload, interval)
                return dict(result, **live) if live else result
            if contract != "chart":
                return result
            return _chart_period(result, period, cutoff)
        if contract == "quote":
            quote = payload["quote"]
            _read_availability(
                quote["as_of"],
                cutoff,
                "5m" if quote["source"] == "5m" else "1d",
                read_state,
                provider_tier,
            )
            if not closing_view:
                try:
                    stored = self._store_quote(payload["ticker"], quote, cutoff)
                except Exception:  # noqa: BLE001 - degrade to the publication's own quote, never fail the read
                    logging.getLogger(__name__).warning("Equity store quote unavailable for %s", payload["ticker"])
                    stored = None
                if getattr(self, "_live_1m_quotes", False):
                    # Dec 1 (r202): the newer of that answer and the newest final 1m bar; any failure keeps it.
                    try:
                        live = self._live_1m_quote(stored if stored is not None else quote,
                                                   payload["_chart_source"], cutoff)
                    except Exception:  # noqa: BLE001
                        logging.getLogger(__name__).warning("Equity 1m quote unavailable for %s", payload["ticker"])
                        live = None
                    if live is not None:
                        return live
                if stored is not None:
                    return stored
            return quote
        if contract == "multi":
            result = deepcopy(payload["multi"])
            for frame in tuple(result["setups"]):
                metrics = result["setup_read_metrics"][frame]
                metrics.update(_read_availability(
                    metrics["market_time"],
                    cutoff,
                    frame,
                    read_state,
                    provider_tier,
                ))
            if set(result["setups"]) != set(payload["multi"]["setup_sources"]):
                raise ValueError("Ticker setup source identity drift")
            return result
        if contract == "cross_patterns":
            for frame in payload["patterns"]:
                if frame in PATTERN_WATCH_INTERVALS:
                    _read_availability(
                        payload["chart_market_times"][frame],
                        cutoff,
                        frame,
                        read_state,
                        provider_tier,
                    )
            result = deepcopy(payload["cross_patterns"])
            result["results"] = [row for row in result["results"] if row["interval"] in PATTERN_WATCH_INTERVALS]
            for row in result["results"]:
                # Nov 23 (user): the cross-frame rows carry the live price and the distances from it (additive).
                if "last_price" not in row:
                    row.update(live_fields(row, payload, row["interval"]))
            result["matched_tickers"] = 1 if result["results"] else 0
            result["cross_frame"] = summarize_cross_frame_patterns(result["results"])
            result["missing_intervals"] = [frame for frame in result.get("missing_intervals", ()) if frame in PATTERN_WATCH_INTERVALS]
            result.update(pattern_policy=PATTERN_WATCH_POLICY, retired_intervals=list(RETIRED_PATTERN_WATCH_INTERVALS))
            return result
        if contract == "context":
            result = deepcopy(payload["context"])
            # G102 R88 (Nov 16): the cohort clock is the window's cutoff while the session runs; checked against the
            # 1d watermark (the previous close) it was always "ahead" and every in-session context read was refused.
            # Check the publication's own quote, with the quote's interval, as the publication contract does.
            quote = payload["quote"]
            state = _read_availability(
                quote["as_of"],
                cutoff,
                "5m" if quote["source"] == "5m" else "1d",
                read_state,
                provider_tier,
            )
            result["cohort"]["status"] = result["status"] = state["status"]
            if result["rows"][0]["daily"]["status"] == "READY":
                result["rows"][0]["daily"]["status"] = state["status"]
            for frame, value in result["rows"][0]["frames"].items():
                if value["status"] == "READY":
                    try:
                        value["status"] = _read_availability(
                            value["market_time"],
                            cutoff,
                            frame,
                            read_state,
                            provider_tier,
                        )["status"]
                    except TickerPublicationUnavailable as error:
                        value.update(status="UNAVAILABLE", reason=str(error), trend=None, momentum=None, close=None)
            return result
        raise ValueError("Unsupported ticker stored contract")
