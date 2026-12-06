from __future__ import annotations

import contextlib
import contextvars
import time
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, UUID, uuid5

from .confirmed_empty_minutes import (
    INPUT_GATE_POLL_SECONDS,
    MAX_MEMBER_HOLE_MEMBERS,
    confirmed_empty_minutes_enabled,
    input_gate_empty_minute_wait_seconds,
)
from .contracts import canonical_sha256
from .database_access import RealtimeDatabaseRole
# r207 iso2 E3 (REALTIME_V2_TICKER_SET_ASIDE; OFF = r206 exactly): a member whose minute has neither a bar nor a
# confirmed-empty record is set aside for the window instead of the window failing for every member.
from .equity_ticker_set_aside import (
    EQUITY_TICKER_SET_ASIDE_DEGRADED,
    remember_tickers,
    repeated_window_members,
    report_window_set_aside,
    report_window_systemic,
    ticker_set_aside_mode,
    within_valve,
)
from .runner_environment import RunnerEnvironment
from .stage_database_v2 import V2StageDatabase
from .stage_orchestrator import StageContext, StageOutcome, StageRunner


ADVANCED_INPUT_NOT_READY = "ADVANCED_INPUT_NOT_READY"
# r207 iso2 E3: while the gate stage still waits for a member minute's record it reads strictly (no set-aside); every
# other caller (the gate after its wait, the materialize stage's recomputation) applies the window's set-aside.
_GATE_STRICT: contextvars.ContextVar[bool] = contextvars.ContextVar("advanced_input_gate_strict", default=False)


@contextlib.contextmanager
def _strict_gate():
    token = _GATE_STRICT.set(True)
    try:
        yield
    finally:
        _GATE_STRICT.reset(token)


class AdvancedInputGateMissingMinutes(ValueError):
    """The gate's coverage check failed on member minutes that have neither a bar nor a confirmed-empty record.
    A ValueError with the old message, so every caller behaves as before; `missing` = (instrument_id, start)."""

    def __init__(self, missing):
        super().__init__("Advanced input gate lacks exact stream/repair bar coverage")
        self.missing = tuple(sorted(missing))


def _gate_minute_coverage_cursor(cursor, plan, window):
    """The gate's member-minute read (its first part, unchanged): the Advanced scope, the exact AM members, their final
    RTH 1m bars of the window visible at its release, and (confirmed-empty rule on, holes only) the provider-confirmed
    empty minutes. Returns (scope, members, bars, expected_keys, present_keys, confirmed_empty)."""
    window_start = window.cutoff - timedelta(minutes=5)
    visibility_at = getattr(
        window,
        "release_at",
        getattr(window, "deadline", window.cutoff),
    )
    cursor.execute(
        "SELECT cohort.manifest_id,manifest.stock_count,"
        "profile.provider_tier "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest USING(manifest_id) "
        "JOIN rt.capability_profiles AS profile USING(profile_id) "
        "WHERE cohort.cohort_id=%s AND profile.status='PASS' "
        "AND profile.expires_at>%s",
        (str(plan.cohort_id), window.cutoff),
    )
    scope = cursor.fetchone()
    if (
        scope is None
        or int(scope[1]) <= 0
        or scope[2] != "MASSIVE_ADVANCED"
    ):
        raise ValueError(
            "Advanced input gate requires an Advanced cohort"
        )
    cursor.execute(
        "SELECT member.instrument_id "
        "FROM rt.subscription_members AS member "
        "JOIN rt.instruments AS instrument USING(instrument_id) "
        "WHERE member.manifest_id=%s AND member.channel='AM' "
        "AND instrument.asset_class='EQUITY' "
        "ORDER BY member.instrument_id",
        (str(scope[0]),),
    )
    members = tuple(int(row[0]) for row in cursor.fetchall())
    if len(members) != int(scope[1]) or len(set(members)) != len(members):
        raise ValueError(
            "Advanced input gate AM membership is not exact"
        )
    cursor.execute(
        "SELECT DISTINCT ON ("
        "revision.instrument_id,revision.bar_start"
        ") revision.instrument_id,revision.bar_start,"
        "revision.bar_end,revision.bar_revision_id,"
        "revision.payload_sha256,"
        "revision.source_kind,revision.quality_codes,"
        "revision.journal_generation,revision.stream_session_id,"
        "revision.source_offset,revision.ingestion_segment_id "
        "FROM rt.bar_revisions AS revision "
        "WHERE revision.cohort_id=%s "
        "AND revision.provider_tier='MASSIVE_ADVANCED' "
        "AND revision.instrument_id=ANY(%s) "
        "AND revision.interval='1m' "
        "AND revision.adjustment_basis='RAW_UNADJUSTED' "
        "AND revision.session_scope='RTH' "
        "AND revision.session_date=%s "
        "AND revision.is_final "
        "AND revision.bar_start>=%s AND revision.bar_end<=%s "
        "AND revision.created_at<=%s "
        "ORDER BY revision.instrument_id,revision.bar_start,"
        "revision.observed_at DESC,revision.created_at DESC,"
        "revision.bar_revision_id DESC",
        (
            str(plan.cohort_id),
            list(members),
            window_start.date(),
            window_start,
            window.cutoff,
            visibility_at,
        ),
    )
    bars = tuple(cursor.fetchall())
    expected_starts = tuple(
        window_start + timedelta(minutes=index)
        for index in range(5)
    )
    expected_keys = {
        (instrument_id, bar_start)
        for instrument_id in members
        for bar_start in expected_starts
    }
    present_keys = {(int(row[0]), row[1]) for row in bars}
    confirmed_empty = ()
    if confirmed_empty_minutes_enabled() and present_keys < expected_keys:
        # Universe sizing 3.3: a member minute without a trade, recorded by the gap repair as provider-confirmed
        # empty on a REPAIRED gap, counts as covered; the plan is checked once the ingress plan is known below.
        missing_keys = expected_keys - present_keys
        cursor.execute(
            "SELECT gap.instrument_id,empty_start,gap.plan_id::text "
            "FROM rt.stream_gaps AS gap "
            "CROSS JOIN LATERAL unnest(gap.provider_confirmed_empty_starts) AS empty_start "
            "WHERE gap.instrument_id=ANY(%s) AND gap.recovery_status='REPAIRED' "
            "AND gap.gap_start<%s AND gap.gap_end>%s "
            "AND empty_start>=%s AND empty_start<%s",
            (list(members), window.cutoff, window_start, window_start, window.cutoff),
        )
        confirmed_empty = tuple(sorted({
            (int(row[0]), row[1], str(row[2]))
            for row in cursor.fetchall()
            if (int(row[0]), row[1]) in missing_keys
        }))
    return scope, members, bars, expected_keys, present_keys, confirmed_empty


def _is_session_close_work(context, session_close_work: bool | None) -> bool:
    """Use the split run's explicit identity when supplied; legacy callers retain the close-cutoff fallback."""
    if session_close_work is not None:
        return bool(session_close_work)
    import exchange_calendars

    calendar = exchange_calendars.get_calendar("XNYS")
    close = calendar.session_close(str(context.plan.session_date)).to_pydatetime()
    return context.window.cutoff == close


def _window_set_aside(context, members, holes, *, session_close_work: bool | None = None) -> dict[int, tuple]:
    """r207 iso2 E3: {member: its missing minutes} to set aside for this window, or {} (OFF, the gate stage still
    waiting, the session close window, or systemic: more than max(1, n // 5) members or every member, reported
    once). Never raises."""
    try:
        mode = ticker_set_aside_mode()
        if _GATE_STRICT.get() or mode == "OFF" or _is_session_close_work(context, session_close_work):
            return {}
        holed: dict[int, list] = {}
        for instrument_id, start in holes:
            holed.setdefault(int(instrument_id), []).append(start)
        if not within_valve(len(holed), len(members)):
            report_window_systemic(window_id=getattr(context.window, "window_id", None),
                                   cutoff=context.window.cutoff, members=holed, member_count=len(members),
                                   mode=mode)
            return {}
        normalized = {member: tuple(sorted(starts)) for member, starts in sorted(holed.items())}
        if mode == "RECORD":
            report_window_set_aside(
                window_id=getattr(context.window, "window_id", None),
                cutoff=context.window.cutoff,
                members=normalized,
                member_count=len(members),
                mode="RECORD",
            )
            return {}
        repeated = repeated_window_members(
            window_id=getattr(context.window, "window_id", None),
            cutoff=context.window.cutoff,
            members=normalized,
        )
        if repeated:
            report_window_systemic(
                window_id=getattr(context.window, "window_id", None),
                cutoff=context.window.cutoff,
                members=repeated,
                member_count=len(members),
                action="REPEATED_REFUSED",
            )
            return {}
        return normalized
    except Exception:  # noqa: BLE001 - not proven: the gate blocks as before
        return {}


def _member_tickers_cursor(cursor, instrument_ids) -> dict[int, str]:
    """Ticker labels of set-aside members for the line and faults (read only when something is set aside)."""
    try:
        cursor.execute(
            "SELECT DISTINCT ON (instrument.instrument_id) instrument.instrument_id,reference.ticker "
            "FROM rt.instruments AS instrument JOIN ref.security_revisions AS reference USING(security_id) "
            "WHERE instrument.instrument_id=ANY(%s) "
            "ORDER BY instrument.instrument_id,reference.observed_at DESC,reference.revision_id DESC",
            (list(instrument_ids),),
        )
        return {int(row[0]): str(row[1]) for row in cursor.fetchall()}
    except Exception:  # noqa: BLE001 - a label never changes the work
        return {}


def advanced_input_gate_identity(
    database: V2StageDatabase,
    context: StageContext,
    *,
    session_close_work: bool = False,
) -> str:
    plan, window = context.plan, context.window
    window_start = window.cutoff - timedelta(minutes=5)
    with database.transaction(read_only=True) as cursor:
        (
            scope, members, bars, expected_keys, present_keys, confirmed_empty,
        ) = _gate_minute_coverage_cursor(cursor, plan, window)
        covered_keys = {(instrument_id, start) for instrument_id, start, _plan in confirmed_empty}
        set_aside: dict[int, tuple] = {}
        if expected_keys - present_keys - covered_keys:
            # r207 iso2 E3 (REALTIME_V2_TICKER_SET_ASIDE): within the valve, the holed members' missing minutes are no
            # longer required for this window (named in the identity below); every other check is unchanged. OFF,
            # the gate stage's wait, or systemic: raises as before.
            set_aside = _window_set_aside(
                context,
                members,
                expected_keys - present_keys - covered_keys,
                session_close_work=session_close_work,
            )
            if not set_aside:
                raise AdvancedInputGateMissingMinutes(expected_keys - present_keys - covered_keys)
            expected_keys = expected_keys - {
                (member, start) for member, starts in set_aside.items() for start in starts
            }
        if (
            len(bars) + len(covered_keys) != len(expected_keys)
            or present_keys | covered_keys != expected_keys
            or present_keys & covered_keys
            or any(
                not (
                    (
                        row[5] == "REALTIME_STREAM"
                        and row[7] is not None
                        and row[8] is not None
                        and row[9] is not None
                        and int(row[9]) > 0
                        and row[10] is None
                    )
                    or (
                        row[5] == "NATIVE_REST"
                        and "EXPLICIT_ADVANCED_REST_REPAIR_V1"
                        in tuple(row[6] or ())
                        and row[7] is None
                        and row[8] is None
                        and row[9] is None
                        and row[10] is not None
                    )
                )
                for row in bars
            )
        ):
            raise ValueError(
                "Advanced input gate lacks exact stream/repair bar coverage"
            )
        stream_bars = tuple(
            row for row in bars if row[5] == "REALTIME_STREAM"
        )
        if not stream_bars:
            raise ValueError(
                "Advanced input gate lacks fenced stream lineage"
            )
        session_ids = tuple(
            sorted({str(row[8]) for row in stream_bars})
        )
        cursor.execute(
            "SELECT session_id,journal_generation,owner_epoch,status,"
            "subscribed_at,ended_at,event_time_watermark,"
            "received_byte_count,decoded_byte_ceiling,"
            "advanced_ingress_plan_id "
            "FROM rt.stream_sessions "
            "WHERE manifest_id=%s AND feed='STOCKS' "
            "AND session_id=ANY(%s::uuid[]) "
            "ORDER BY owner_epoch,started_at,session_id",
            (str(scope[0]), list(session_ids)),
        )
        sessions = tuple(cursor.fetchall())
        sessions_by_id = {str(row[0]): row for row in sessions}
        lineage = {
            (str(row[8]), str(row[7]))
            for row in stream_bars
        }
        if (
            len(sessions_by_id) != len(session_ids)
            or {
                (str(row[0]), str(row[1]))
                for row in sessions
            }
            != lineage
            or any(
                row[3]
                not in {"LIVE", "STOPPING", "STOPPED", "FAILED"}
                or row[4] is None
                or row[4] >= window.cutoff
                or row[6] is None
                or int(row[7]) > int(row[8])
                or row[9] is None
                for row in sessions
            )
        ):
            raise ValueError(
                "Advanced input gate lacks fenced stream finality"
            )
        ingress_plan_ids = {str(row[9]) for row in sessions}
        if len(ingress_plan_ids) != 1:
            raise ValueError(
                "Advanced input gate spans multiple ingress plans"
            )
        ingress_plan_id = next(iter(ingress_plan_ids))
        if any(plan_id != ingress_plan_id for _instrument, _start, plan_id in confirmed_empty):
            raise ValueError(
                "Advanced input gate confirmed empty minutes belong to another plan"
            )
        maxima = {}
        for row in stream_bars:
            key = (str(row[8]), str(row[7]))
            prior = maxima.get(key)
            candidate = (int(row[9]), row[2])
            maxima[key] = (
                candidate
                if prior is None
                else (max(prior[0], candidate[0]), max(prior[1], candidate[1]))
            )
        generations = tuple(
            sorted({generation for _session, generation in lineage})
        )
        cursor.execute(
            "SELECT journal_generation,stream_session_id,owner_epoch,"
            "plan_id,status,shard_ids,shard_map_sha256 "
            "FROM rt.advanced_journal_registry "
            "WHERE journal_generation=ANY(%s::uuid[]) "
            "ORDER BY owner_epoch,journal_generation",
            (list(generations),),
        )
        journals = tuple(cursor.fetchall())
        journals_by_generation = {str(row[0]): row for row in journals}
        if (
            len(journals_by_generation) != len(generations)
            or any(
                str(row[4]) not in {"WRITING", "DRAINING", "DRAINED"}
                or str(row[3]) != ingress_plan_id
                or (str(row[1]), str(row[0])) not in lineage
                or int(row[2])
                != int(sessions_by_id[str(row[1])][2])
                for row in journals
            )
        ):
            raise ValueError(
                "Advanced input gate journal lineage is unsafe"
            )
        cursor.execute(
            "SELECT checkpoint.journal_generation,"
            "checkpoint.owner_epoch,checkpoint.committed_offset,"
            "convert_from(checkpoint.state_payload,'UTF8')::jsonb"
            "->>'stream_session_id',"
            "(convert_from(checkpoint.state_payload,'UTF8')::jsonb"
            "->>'event_time_watermark')::timestamptz,"
            "checkpoint.shard_id,checkpoint.shard_map_sha256,"
            "checkpoint.checkpoint_id,checkpoint.state_hash "
            "FROM rt.consumer_checkpoints AS checkpoint "
            "WHERE checkpoint.cohort_id=%s "
            "AND checkpoint.journal_generation=ANY(%s::uuid[]) "
            # B1/G93 (Nov 6): only the stream bridge's checkpoints; detector shadow lanes share the journal.
            "AND checkpoint.consumer_name='advanced-equity-am-v1' "
            "ORDER BY checkpoint.journal_generation,checkpoint.shard_id",
            (
                str(plan.cohort_id),
                list(generations),
            ),
        )
        checkpoints = tuple(cursor.fetchall())
        checkpoints_by_generation = {
            generation: tuple(
                row for row in checkpoints if str(row[0]) == generation
            )
            for generation in generations
        }
        checkpoint_evidence = []
        for session_id, generation in lineage:
            own_session = sessions_by_id[session_id]
            journal = journals_by_generation[generation]
            own_checkpoints = checkpoints_by_generation[generation]
            maximum_offset, maximum_bar_end = maxima[
                (session_id, generation)
            ]
            if (
                tuple(int(value) for value in journal[5])
                != tuple(int(row[5]) for row in own_checkpoints)
                or not own_checkpoints
                or any(
                    int(row[1]) != int(own_session[2])
                    or int(row[2]) < maximum_offset
                    or str(row[3]) != session_id
                    or row[4] < maximum_bar_end
                    or str(row[6]) != str(journal[6])
                    for row in own_checkpoints
                )
            ):
                raise ValueError(
                    "Advanced input gate checkpoint coverage is incomplete"
                )
            checkpoint_evidence.extend(
                (
                    generation,
                    int(own_session[2]),
                    maximum_offset,
                    session_id,
                    maximum_bar_end,
                    int(row[5]),
                    str(journal[6]),
                )
                for row in own_checkpoints
            )
        repair_segments = tuple(
            sorted({str(row[10]) for row in bars if row[10] is not None})
        )
        repair_evidence = ()
        if repair_segments:
            cursor.execute(
                "SELECT batch.acquisition_batch_id,request.request_id,"
                "request.state,request.cohort_id,gap.plan_id,"
                "gap.recovery_status,gap.repair_status "
                "FROM rt.acquisition_batches AS batch "
                "JOIN rt.provider_request_ledger AS request "
                "ON request.request_id=batch.request_id "
                "JOIN rt.stream_gaps AS gap "
                "ON gap.repair_reference=request.request_id "
                "WHERE batch.acquisition_batch_id=ANY(%s::uuid[]) "
                "ORDER BY batch.acquisition_batch_id",
                (list(repair_segments),),
            )
            repair_evidence = tuple(cursor.fetchall())
            if (
                {str(row[0]) for row in repair_evidence}
                != set(repair_segments)
                or any(
                    row[2] != "COMPLETE"
                    or str(row[3]) != str(plan.cohort_id)
                    or str(row[4]) != ingress_plan_id
                    or row[5] not in {"REPAIRED", "WAIVED"}
                    or row[6] not in {"VERIFIED", "REPAIRED"}
                    for row in repair_evidence
                )
            ):
                raise ValueError(
                    "Advanced input gate repair authorization is incomplete"
                )
        cursor.execute(
            "SELECT count(*) FROM rt.stream_gaps "
            "WHERE plan_id=%s "
            "AND gap_start<%s AND COALESCE(gap_end,%s)>%s "
            "AND recovery_status NOT IN ('REPAIRED','WAIVED')",
            (
                ingress_plan_id,
                window.cutoff,
                window.cutoff,
                window_start,
            ),
        )
        if int(cursor.fetchone()[0]) != 0:
            raise ValueError(
                "Advanced input gate has an unresolved overlapping gap"
            )
        tickers = _member_tickers_cursor(cursor, set_aside) if set_aside else {}
    digest = canonical_sha256(
        {
            "contract": "advanced-equity-input-gate-v1",
            "cohort_id": plan.cohort_id,
            "window_start": window_start,
            "cutoff": window.cutoff,
            "members": members,
            "ingress_plan_id": ingress_plan_id,
            "sessions": tuple(
                (
                    str(row[0]),
                    str(row[1]),
                    int(row[2]),
                    row[4],
                    str(row[9]),
                )
                for row in sessions
            ),
            "journals": tuple(
                (
                    str(row[0]),
                    str(row[1]),
                    int(row[2]),
                    str(row[3]),
                    tuple(int(value) for value in row[5]),
                    str(row[6]),
                )
                for row in journals
            ),
            "checkpoints": tuple(sorted(checkpoint_evidence)),
            "repair_evidence": repair_evidence,
            "overlapping_gap_verdict": "CLEAR",
            "bars": bars,
            # Only present when a member minute was provider-confirmed empty, so other windows keep their identity.
            **({
                "provider_confirmed_empty": tuple(
                    (instrument_id, start) for instrument_id, start, _plan in confirmed_empty
                ),
            } if confirmed_empty else {}),
            # r207 iso2 E3: only present when members were set aside for this window (their missing minutes), so every
            # other window keeps its identity byte for byte.
            **({
                "set_aside_members": tuple(
                    (member, starts) for member, starts in sorted(set_aside.items())
                ),
            } if set_aside else {}),
        }
    )
    # r207 iso2 E3: the window's line and faults (once per window and member set), and MEMBER_RECOVERED for a member an
    # earlier window set aside. Strict reads (the gate stage's wait) report nothing.
    if not _GATE_STRICT.get() and ticker_set_aside_mode() == "ON":
        report_window_set_aside(window_id=getattr(window, "window_id", None), cutoff=window.cutoff,
                                members=set_aside, member_count=len(members), tickers=tickers)
        remember_tickers(tickers)
    return digest


def five_minute_set_aside_instruments(
    database,
    context,
    *,
    session_close_work: bool | None = None,
) -> frozenset[int]:
    """r207 iso2 E3: the members the window's 5m finalization leaves out because the input gate set them aside (their
    missing minute has no bar and no confirmed-empty record, so no 5m bar may be derived for them from this window).
    OFF, a Developer / non-gated window, the session close window, or nothing holed: frozenset() (finalization
    exactly as before). Once the window's finalizer barrier exists its universe is kept (a later attempt never
    changes it). Never raises: an unproven read leaves the list as before."""
    try:
        if ticker_set_aside_mode() != "ON":
            return frozenset()
        plan, window = context.plan, context.window
        if (
            getattr(plan, "stage_catalog_version", "stages_v1") != "stages_v3"
            or getattr(window, "provider_tier", None) != "MASSIVE_ADVANCED"
            or _is_session_close_work(context, session_close_work)
        ):
            return frozenset()
        barrier_id = uuid5(NAMESPACE_URL, f"stockscreener:equity-5m-finalizer:{window.window_id}")
        with database.transaction(read_only=True) as cursor:
            cursor.execute(
                "SELECT member_key FROM rt.job_barrier_members WHERE barrier_id=%s",
                (str(barrier_id),),
            )
            opened = tuple(cursor.fetchall())
            if opened:
                kept = {
                    int(str(row[0]).split(":")[1])
                    for row in opened
                    if str(row[0]).startswith("instrument:")
                }
                cursor.execute(
                    "SELECT member.instrument_id FROM rt.cohorts AS cohort "
                    "JOIN rt.subscription_members AS member USING (manifest_id) "
                    "JOIN rt.instruments AS instrument USING (instrument_id) "
                    "WHERE cohort.cohort_id=%s AND instrument.asset_class='EQUITY' "
                    "AND member.channel='AM'",
                    (str(plan.cohort_id),),
                )
                return frozenset(int(row[0]) for row in cursor.fetchall()) - kept
            (
                _scope, members, _bars, expected_keys, present_keys, confirmed_empty,
            ) = _gate_minute_coverage_cursor(cursor, plan, window)
        covered_keys = {(instrument_id, start) for instrument_id, start, _plan in confirmed_empty}
        holes = expected_keys - present_keys - covered_keys
        if not holes:
            return frozenset()
        holed = {int(instrument_id) for instrument_id, _start in holes}
        if not within_valve(len(holed), len(members)):
            return frozenset()
        return frozenset(holed)
    except Exception:  # noqa: BLE001 - not proven: finalization as before
        return frozenset()


def _gate_identity_waiting_for_empty_minutes(
    database,
    context,
    *,
    session_close_work: bool = False,
    clock=None,
    sleep=time.sleep,
) -> str:
    """Nov 24 (REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS; unset = one read, as before). When the only defect
    is a minute that at most MAX_MEMBER_HOLE_MEMBERS members lack, the controller's repair is about to record it
    provider-confirmed empty (or store the bar): read again until it has, the wait is over or the window's deadline
    is near. Every other failure raises at once."""
    clock = clock or (lambda: datetime.now(UTC))
    wait = input_gate_empty_minute_wait_seconds()
    until = None
    while True:
        try:
            # r207 iso2 E3: the waiting reads are strict (no set-aside), so the wait keeps its chance to see the record.
            with _strict_gate():
                return advanced_input_gate_identity(
                    database,
                    context,
                    session_close_work=session_close_work,
                )
        except AdvancedInputGateMissingMinutes as error:
            if wait is None or len({instrument_id for instrument_id, _start in error.missing}) > MAX_MEMBER_HOLE_MEMBERS:
                return _gate_identity_after_wait(
                    database,
                    context,
                    error,
                    session_close_work=session_close_work,
                )
            now = clock()
            if until is None:
                until = now + timedelta(seconds=wait)
                deadline = getattr(context.window, "deadline", None)
                if deadline is not None:
                    until = min(until, deadline - timedelta(seconds=2 * INPUT_GATE_POLL_SECONDS))
            if now >= until:
                return _gate_identity_after_wait(
                    database,
                    context,
                    error,
                    session_close_work=session_close_work,
                )
            sleep(INPUT_GATE_POLL_SECONDS)


def _gate_identity_after_wait(
    database,
    context,
    error: AdvancedInputGateMissingMinutes,
    *,
    session_close_work: bool = False,
) -> str:
    """r207 iso2 E3: where the gate blocked before (no wait, too many members to wait for, or the wait is over). OFF:
    raises the same error. ON: one more read that sets the holed members aside within the valve (it raises the same
    error when the holes are systemic)."""
    if ticker_set_aside_mode() == "OFF":
        raise error
    return advanced_input_gate_identity(
        database,
        context,
        session_close_work=session_close_work,
    )


def advanced_equity_input_gate_runner(
    environment: RunnerEnvironment,
) -> StageRunner:
    def run(context: StageContext) -> StageOutcome:
        database = V2StageDatabase(
            context,
            RealtimeDatabaseRole.COMPUTE,
        )
        try:
            session_close_work = bool(
                environment is not None and environment.session_close_work
            )
            identity = _gate_identity_waiting_for_empty_minutes(
                database,
                context,
                session_close_work=session_close_work,
            )
        except ValueError:
            return StageOutcome.blocked(ADVANCED_INPUT_NOT_READY)
        set_aside = five_minute_set_aside_instruments(
            database,
            context,
            session_close_work=session_close_work,
        )
        return StageOutcome.complete(
            degraded=(EQUITY_TICKER_SET_ASIDE_DEGRADED,) if set_aside else (),
            evidence_ref=identity,
        )

    return run
