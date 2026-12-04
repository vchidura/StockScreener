"""Bind materialized live Equity intervals to the frozen Options session."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

from requests import RequestException, Timeout

from options.data.polygon_http import PolygonHttpResponse, SingleAttemptPolygonHttpTransport
from .acquisition_ledger import (
    ProviderRequestCompletion, ProviderRequestOutcome, ProviderRequestReservation,
    ProviderRequestState, RequestCompleteness, finish_provider_request_cursor,
    load_recorded_provider_request_cursor,
    load_raw_payload_cursor, persist_raw_payload_cursor, PriceBasis, ProviderRequestLane,
)
from . import advanced_options_breadth as breadth_capture
from .advanced_options_control_plane import ADVANCED_OPTIONS_REST_LANES
from .advanced_options_p8_production import (
    _P8ProductionCapture, p8_options_cycle_cutoff_from_capture,
)
from .advanced_options_p8_runtime import build_p8_downstream_binding
from .advanced_options_p8_selection_source import (
    MassiveAdvancedOptionsExactContractSource, combine_exact_contract_captures,
)
from .advanced_options_quiet_contracts import quiet_contract_count
from .advanced_options_session_state import PostgresContinuousSessionStateRepository
from .advanced_options_control_plane import load_advanced_options_equity_input_binding_cursor
from .contracts import canonical_sha256
from .database_access_v2 import APP_ROLE
from .provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
    MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
    ProviderBudgetScope, reserve_coordinated_provider_request_cursor,
)
from .universe_limits import max_option_contracts_per_connection


UTC = timezone.utc
RESPONSE_BYTE_CEILING = 2_000_000
ACCOUNTED_RESPONSE_BYTE_CEILING = RESPONSE_BYTE_CEILING + 1
CONTRACTS_PER_REQUEST = 250
ATTEMPTS_PER_INTERVAL = 3
SESSION_REQUEST_CEILING = 78 * ATTEMPTS_PER_INTERVAL


class _RecordedTransport:
    def __init__(self, delegate=None, response=None):
        self.delegate = delegate
        self.response = response

    def get(self, url, params):
        if self.delegate is not None:
            self.response = self.delegate.get(url, params)
        if self.response is None:
            raise RuntimeError("Options snapshot response is unavailable")
        return self.response

    @property
    def body(self):
        return (
            self.response.body if self.response is not None
            else getattr(self.delegate, "response_body", b"")
        )

    @property
    def http_status(self):
        return (
            self.response.status_code if self.response is not None
            else getattr(self.delegate, "http_status", None)
        )

    @property
    def response_bytes(self):
        return (
            len(self.response.body) if self.response is not None
            else getattr(self.delegate, "response_bytes", 0)
        )


def _contract_batches(tickers):
    if (
        not 1 <= len(tickers) <= max_option_contracts_per_connection()
        or len(set(tickers)) != len(tickers)
        or tuple(sorted(tickers)) != tuple(tickers)
    ):
        raise ValueError("Options scheduler frozen membership is invalid")
    return tuple(
        tickers[offset:offset + CONTRACTS_PER_REQUEST]
        for offset in range(0, len(tickers), CONTRACTS_PER_REQUEST)
    )


def _scheduler_budget(acquisition, authorization_reference):
    request_ceiling = SESSION_REQUEST_CEILING * len(
        _contract_batches(acquisition.contract_tickers)
    )
    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED",
        session_date=acquisition.authority.session_date,
        authorization_reference=authorization_reference,
        provider_authorization_reference=authorization_reference,
        expected_cost="bounded frozen-contract snapshots for live E intervals",
        request_ceiling=request_ceiling,
        decoded_byte_ceiling=request_ceiling * ACCOUNTED_RESPONSE_BYTE_CEILING,
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=ADVANCED_OPTIONS_REST_LANES,
        authorized_until=acquisition.authority.acquisition_stop,
    )


def _finish_capture_request(
    provider, *, request_id, transport, started, completed, receipt,
    capture=None, error=None,
):
    status = transport.http_status
    outcome = (
        ProviderRequestOutcome.OK if error is None
        else ProviderRequestOutcome.HTTP_429 if status == 429
        else ProviderRequestOutcome.HTTP_ERROR if status is not None and status != 200
        else ProviderRequestOutcome.TIMEOUT if isinstance(error, Timeout)
        else ProviderRequestOutcome.HTTP_ERROR if isinstance(error, RequestException)
        else ProviderRequestOutcome.INVALID
    )
    with provider.transaction(APP_ROLE) as unit:
        payload_id = (
            persist_raw_payload_cursor(
                unit.cursor, transport.body, arrived_at=completed, request_id=request_id,
            ) if transport.body else None
        )
        finish_provider_request_cursor(
            unit.cursor, request_id,
            ProviderRequestCompletion(
                state=ProviderRequestState.COMPLETE if error is None else ProviderRequestState.FAILED,
                started_at=started, completed_at=completed, outcome=outcome,
                http_status=status, response_bytes=transport.response_bytes,
                row_count=None if capture is None else len(capture.selection.contracts),
                pages_fetched=int(status is not None),
                requested_from=receipt[1],
                requested_to=None if capture is None else capture.selection.reviewed_at,
                payload_id=payload_id, price_basis=PriceBasis.NOT_APPLICABLE,
                completeness=(
                    RequestCompleteness.COMPLETE if error is None
                    else RequestCompleteness.INCOMPLETE
                ),
                failure_code=None if error is None else type(error).__name__[:96],
            ),
        )


def _capture(
    provider, *, state, receipt, budget, api_key, clock, transport_factory, deadline, stale_retry=None,
    snapshot_degrade=None,
):
    """`stale_retry`: G102 R107 (`advanced_options_stale_snapshot_wait.StaleSnapshotRetryWait`), None when
    REALTIME_V3_STALE_SNAPSHOT_RETRY_WAIT is OFF: then a stale attempt goes to the next one at once, as before.
    `snapshot_degrade`: G102 R106 (`advanced_options_snapshot_underlying_degrade.SnapshotUnderlyingDegradeRecord`),
    None when REALTIME_V3_SNAPSHOT_UNDERLYING_DEGRADE is OFF; RECORD only logs each attempt's decision next to what the
    per-underlying rule would give (it never raises, calls no clock and changes nothing here)."""
    acquisition = state.load_acquisition_binding()
    batches = _contract_batches(acquisition.contract_tickers)
    stale_waits = []
    for attempt in range(ATTEMPTS_PER_INTERVAL):
        captures = []
        replayed = True
        for batch_index, tickers in enumerate(batches):
            started = clock()
            if started >= deadline:
                raise Timeout("Options snapshot interval deadline expired")
            suffix = "" if len(batches) == 1 else f":batch:{batch_index}"
            request_id = uuid5(
                NAMESPACE_URL,
                f"continuous-options:{acquisition.authority.authorization_id}:"
                f"{receipt[0]}:{attempt}{suffix}",
            )
            reservation = ProviderRequestReservation(
                request_id=request_id, account_alias=budget.account_alias,
                lane=ProviderRequestLane.OPTIONS_ALIGNMENT,
                endpoint_class="OPTIONS_UNIFIED_SNAPSHOT",
                request_sha256=canonical_sha256({
                    "receipt_id": receipt[0], "contracts": tickers, "attempt": attempt,
                }),
                reserved_at=started, cohort_id=acquisition.authority.cohort_id,
            )
            with provider.transaction(APP_ROLE) as unit:
                admission = reserve_coordinated_provider_request_cursor(
                    unit.cursor, budget, reservation,
                    reserved_response_bytes=ACCOUNTED_RESPONSE_BYTE_CEILING,
                    account_wide=True,
                )
                recorded = (
                    None if admission.newly_reserved
                    else load_recorded_provider_request_cursor(unit.cursor, request_id)
                )
                body = (
                    load_raw_payload_cursor(unit.cursor, recorded.completion.payload_id)
                    if recorded is not None
                    and recorded.completion.state is ProviderRequestState.COMPLETE
                    and recorded.completion.completeness is RequestCompleteness.COMPLETE
                    and recorded.completion.payload_id is not None
                    else None
                )
            if not admission.newly_reserved and body is None:
                if recorded is not None and recorded.completion.state is ProviderRequestState.FAILED:
                    break
                raise RuntimeError("Options snapshot has an ambiguous prior reservation")
            observed = started if recorded is None else recorded.completion.requested_to
            if observed is None:
                raise ValueError("Options snapshot replay lacks its original selection clock")
            replayed = replayed and recorded is not None
            transport = _RecordedTransport(
                delegate=(
                    transport_factory(
                        api_key, maximum_response_bytes=RESPONSE_BYTE_CEILING,
                        deadline=deadline, clock=clock,
                    ) if body is None else None
                ),
                response=None if body is None else PolygonHttpResponse(200, body),
            )
            try:
                if clock() >= deadline:
                    raise Timeout("Options snapshot interval deadline expired")
                capture = MassiveAdvancedOptionsExactContractSource(
                    transport, clock=clock if recorded is None else lambda: observed,
                    maximum_decoded_bytes=RESPONSE_BYTE_CEILING,
                ).capture(
                    contract_tickers=tickers, reviewed_at=observed,
                    session_date=acquisition.authority.session_date,
                )
                if clock() >= deadline:
                    raise Timeout("Options snapshot interval deadline expired")
            except (RequestException, RuntimeError, TypeError, ValueError) as error:
                if recorded is None:
                    _finish_capture_request(
                        provider, request_id=request_id, transport=transport,
                        started=started, completed=clock(), receipt=receipt, error=error,
                    )
                raise
            if recorded is None:
                _finish_capture_request(
                    provider, request_id=request_id, transport=transport,
                    started=started, completed=clock(), receipt=receipt, capture=capture,
                )
            captures.append(capture)
        else:
            if min(item.selection.valid_until for item in captures) > max(
                clock(), *(item.selection.reviewed_at for item in captures)
            ):
                combined = combine_exact_contract_captures(
                    tuple(captures), contract_tickers=acquisition.contract_tickers,
                )
                if snapshot_degrade is not None:
                    snapshot_degrade.observe(
                        receipt=receipt, attempt=attempt, captures=tuple(captures), fresh_today=True,
                        stop=acquisition.authority.acquisition_stop,
                    )
                if stale_retry is not None and stale_waits:
                    stale_retry.recovered(receipt=receipt, attempt=attempt, waits=stale_waits, capture=combined)
                return combined
            if snapshot_degrade is not None:
                snapshot_degrade.observe(
                    receipt=receipt, attempt=attempt, captures=tuple(captures), fresh_today=False,
                    stop=acquisition.authority.acquisition_stop,
                )
            if stale_retry is not None and attempt + 1 < ATTEMPTS_PER_INTERVAL:
                # G102 R107 ON: a stale answer (not a request error, which raised above) waits before the next attempt,
                # bounded to end DEADLINE_MARGIN before this window's snapshot deadline.
                stale_waits.append(stale_retry.after_stale(
                    receipt=receipt, attempt=attempt, attempts=ATTEMPTS_PER_INTERVAL, captures=tuple(captures),
                    replayed=replayed, clock=clock, deadline=deadline,
                ))
    raise OptionsSnapshotStale("Options snapshot interval retry budget exhausted")


class OptionsSnapshotStale(RuntimeError):
    """G74: every attempt for this Equity window failed, or returned a snapshot already past its validity (a quiet
    contract). The request ids are fixed per window, so retrying (or restarting) replays the same recorded answers: the
    outcome cannot change until the next Equity window. The cycle reports a labelled skip instead of crashing."""


STALE_SNAPSHOT_SKIPPED = "SNAPSHOT_STALE_SKIPPED"
WAITING_AFTER_STALE_SNAPSHOT = "WAITING_AFTER_STALE_SNAPSHOT"


def run_continuous_options_schedule_cycle(
    provider, *, session_date, api_key,
    clock=lambda: datetime.now(UTC),
    transport_factory=SingleAttemptPolygonHttpTransport,
    skipped_receipts=frozenset(),
    levels=None,
    oi_change=None,
    uscan=None,
    vskew=None,
    stale_retry=None,
    snapshot_degrade=None,
    vcrush=None,
    broad_scan=None,
    session_binding=None,
):
    """`session_binding`: r207 bind (`options_session_binding.SessionBindingScheduler`, REALTIME_V3_OPTIONS_SESSION_BINDING
    RECORD or ON), None when OFF and then not passed on (the inner call is the same as before).
    `broad_scan`: the G106 RB recorder (`options_broad_scan.start_broad_scan`: versioned chain observations, the
    broad candidate selector and the targeted REST trade pass; the service always passes it since switch batch 2), None
    (a caller without it) and then not passed on.
    `snapshot_degrade`: the G102 R106 per-underlying snapshot record
    (`advanced_options_snapshot_underlying_degrade.start_snapshot_underlying_degrade`), None when its switch is OFF.
    `skipped_receipts`: Equity INPUT_READY receipt ids this process already skipped as stale (G74); the cycle
    waits for the next Equity window instead of replaying them. `levels`: the G106 levels recorder
    (`advanced_options_levels.start_options_levels`; the service always passes it since switch batch 2), None (a caller
    without it). The AL10 slot rotation and I-LEVEL lanes are retired (switch batch 2). `oi_change`: the G106 D8
    matched open interest change recorder (`advanced_options_oi_change.start_oi_change`), None when the switch is OFF.
    `uscan` / `vskew`: the G106 D17 U-SCAN and D12 V-SKEW observation recorders (`advanced_options_uscan.start_uscan`,
    `advanced_options_vskew.start_vskew`), None when their switch is OFF. `stale_retry`: the G102 R107 wait after a
    stale snapshot attempt (`advanced_options_stale_snapshot_wait.StaleSnapshotRetryWait`), None when its switch is
    OFF. `vcrush`: the G106 V-CRUSH strategy recorder (`advanced_options_vcrush.start_vcrush`), None when its switch is
    OFF, and then not passed on (the inner call is the same as before)."""
    with provider.transaction(APP_ROLE) as unit:
        unit.cursor.execute(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))",
            (f"advanced-options-continuous-scheduler:{session_date}",),
        )
        if not unit.cursor.fetchone()[0]:
            return {"status": "SCHEDULER_BUSY"}
        return _run_schedule_cycle(
            provider, session_date=session_date, api_key=api_key,
            clock=clock, transport_factory=transport_factory,
            skipped_receipts=frozenset(skipped_receipts), levels=levels,
            oi_change=oi_change, uscan=uscan, vskew=vskew,
            **({} if stale_retry is None else {"stale_retry": stale_retry}),
            **({} if snapshot_degrade is None else {"snapshot_degrade": snapshot_degrade}),
            **({} if vcrush is None else {"vcrush": vcrush}),
            **({} if broad_scan is None else {"broad_scan": broad_scan}),
            **({} if session_binding is None else {"session_binding": session_binding}),
        )


def _stale_skip(receipt, reason):
    return {
        "status": STALE_SNAPSHOT_SKIPPED, "equity_receipt_id": receipt[0],
        "equity_cutoff": receipt[1].isoformat(), "reason": reason,
    }


def _run_schedule_cycle(
    provider, *, session_date, api_key, clock, transport_factory, skipped_receipts=frozenset(),
    levels=None, oi_change=None, uscan=None, vskew=None, stale_retry=None, snapshot_degrade=None, vcrush=None,
    broad_scan=None, session_binding=None,
):
    from scripts.run_advanced_options_v3_production import _authorize_window

    checked = clock()
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT desired_cohort_id::text FROM rt.advanced_options_continuous_sessions "
            "WHERE session_date=%s AND prepared_at<=%s AND decision_stop>%s",
            (session_date, checked, checked),
        )
        session_row = unit.cursor.fetchone()
        if session_row is None:
            return {"status": "WAITING_FOR_SESSION"}
        unit.cursor.execute(
            "SELECT receipt.receipt_id::text,receipt.cutoff,receipt.created_at,"
            "receipt.input_sha256 FROM rt.cycle_receipts AS receipt "
            "JOIN rt.window_runs AS window_run USING(window_id) "
            "WHERE receipt.cohort_id=%s AND receipt.receipt_kind='INPUT_READY' "
            "AND window_run.state='COMPLETE' AND receipt.cutoff<=%s "
            "AND receipt.cutoff>%s "
            "AND EXISTS (SELECT 1 FROM rt.stage_runs AS stage "
            "WHERE stage.window_id=receipt.window_id "
            "AND stage.stage_id='EQUITY_MATERIALIZE' AND stage.state='COMPLETE') "
            "ORDER BY receipt.cutoff DESC,receipt.created_at DESC LIMIT 1",
            (session_row[0], checked, checked - timedelta(seconds=300)),
        )
        receipt = unit.cursor.fetchone()
    opening = None
    if session_binding is not None:
        # r207 bind: once per session, before the first attach: RECORD logs the would-be opening breadth pass, ON runs it
        # (only with no Equity receipt waiting and with a deadline before the next one can come: it never delays a
        # window). The hook never raises.
        opening = session_binding.opening(
            provider, session_date=session_date, checked=checked, receipt_waiting=receipt is not None,
            run_breadth=lambda deadline: _opening_breadth(
                provider, session_date=session_date, api_key=api_key, clock=clock,
                transport_factory=transport_factory, until=deadline,
            ),
        )
    if receipt is None:
        if opening is not None:
            return {"status": "WAITING_FOR_MATERIALIZED_E", "opening_breadth": opening}
        return {"status": "WAITING_FOR_MATERIALIZED_E"}
    state = PostgresContinuousSessionStateRepository(provider, session_date=session_date)
    package = state.load_package()
    bundle = state.load_bundle_document()
    session = state.load_preopen_session_binding(bundle)
    bindings = state.load_downstream_bindings(session)
    if any(item.finalized_cutoff == receipt[1] for item in bindings):
        return {"status": "ALREADY_ATTACHED", "equity_cutoff": receipt[1].isoformat()}
    if bindings and bindings[-1].finalized_cutoff > receipt[1]:
        raise ValueError("Options scheduler cannot regress its Equity cutoff")
    if receipt[0] in skipped_receipts:
        return {"status": WAITING_AFTER_STALE_SNAPSHOT, "equity_cutoff": receipt[1].isoformat()}
    acquisition = state.load_acquisition_binding()
    deadline = min(
        receipt[1] + timedelta(seconds=300), acquisition.authority.acquisition_stop,
    )
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        unit.cursor.execute(
            "SELECT options_cutoff FROM rt.advanced_options_window_cycle_authorizations "
            "WHERE session_authorization_id=%s AND equity_receipt_id=%s",
            (str(acquisition.authority.authorization_id), receipt[0]),
        )
        authorized_cutoffs = tuple(row[0] for row in unit.cursor.fetchall())
    if authorized_cutoffs:
        deadline = min(deadline, *authorized_cutoffs)
    budget = _scheduler_budget(acquisition, package["authorization_reference"])
    capture_started = None if session_binding is None or bindings else clock()  # r207 bind: first window only
    try:
        capture = _capture(
            provider, state=state, receipt=receipt, budget=budget, api_key=api_key,
            clock=clock, transport_factory=transport_factory, deadline=deadline,
            **({} if stale_retry is None else {"stale_retry": stale_retry}),
            **({} if snapshot_degrade is None else {"snapshot_degrade": snapshot_degrade}),
        )
    except OptionsSnapshotStale:
        if snapshot_degrade is not None:
            # G102 R106 RECORD: one line saying whether the per-underlying rule would have avoided this skip.
            snapshot_degrade.skipped(receipt=receipt, reason="OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED")
        return _stale_skip(receipt, "OPTIONS_SNAPSHOT_RETRY_BUDGET_EXHAUSTED")
    except Timeout:
        # R63 open item (Nov 13): past this Equity window's snapshot deadline the outcome cannot change (the
        # request ids are fixed per window), so it is a labelled skip, not an exception that ends the scheduler.
        # A provider timeout before the deadline still raises: the next cycle retries the window.
        if clock() >= deadline:
            return _stale_skip(receipt, "OPTIONS_SNAPSHOT_DEADLINE_EXPIRED")
        raise
    observed = capture.selection.reviewed_at
    options_cutoff = min(
        p8_options_cycle_cutoff_from_capture(
            capture, checked_at=observed, stop=acquisition.authority.acquisition_stop,
        ),
        receipt[1] + timedelta(seconds=300),
    )
    first_window = None
    early_cutoff = None
    if capture_started is not None:
        # r207 bind, the session's first window only: RECORD logs OPTIONS_FIRST_WINDOW_RECORD (today's O is kept); ON
        # authorizes O1 = min(O, capture review + 30 s) when the residents were live before this capture.
        chosen, first_window = session_binding.first_window_cutoff(
            provider, journal_generation=acquisition.authority.journal_generation,
            capture_started=capture_started, observed=observed, options_cutoff=options_cutoff, now=clock(),
            authorized_cutoffs=authorized_cutoffs,
        )
        if chosen < options_cutoff:
            options_cutoff = early_cutoff = chosen
    if options_cutoff <= clock():
        # Deterministic for this Equity window as well: the next one gets a fresh capture.
        return _stale_skip(receipt, "OPTIONS_E_O_DEADLINE_MISSED")
    reference = f"{package['authorization_reference']}:E:{receipt[1].isoformat()}"
    authorized = _authorize_window(
        SimpleNamespace(
            window_key=f"E:{receipt[1].isoformat()}",
            options_cutoff=options_cutoff,
            window_deadline=min(
                options_cutoff + timedelta(seconds=300),
                acquisition.authority.acquisition_stop,
            ),
            equity_receipt_id=UUID(receipt[0]),
            authorization_reference=reference,
            publication_authorization_reference=f"{reference}:PUBLICATION",
            activity_evidence_sha256=capture.evidence["selection_sha256"],
        ),
        state=state, provider=provider, prepared_at=observed,
    )
    target_window_id = UUID(authorized["window_id"])
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        equity_input = load_advanced_options_equity_input_binding_cursor(
            unit.cursor, target_window_id,
        )
    factory = _P8ProductionCapture(provider, package, None, False)
    binding = factory.bind_continuous_selection(
        session_state=state, capture=capture, equity_input=equity_input,
        budget=budget, checked_at=observed,
        **({} if early_cutoff is None else {"options_cutoff_ceiling": early_cutoff}),
    )
    # Discovery is current evidence only; frozen prior OI comes from activation.
    with provider.transaction(APP_ROLE) as unit:
        factory.persist_selection_cursor(unit.cursor, binding, persist_open_interest=False)
    previous = None if not bindings else bindings[-1]
    downstream = build_p8_downstream_binding(
        session_binding=session,
        sequence=1 if previous is None else previous.sequence + 1,
        previous_binding_sha256=None if previous is None else previous.binding_sha256,
        target_window_id=target_window_id, equity_receipt_id=UUID(receipt[0]),
        equity_input_sha256=receipt[3], finalized_cutoff=receipt[1],
        receipt_created_at=receipt[2], options_cutoff=options_cutoff,
        history_binding_sha256=binding.history.binding_sha256,
        equity_binding_sha256=equity_input.binding_sha256,
        options_activity_evidence_sha256=capture.evidence["selection_sha256"],
        window_cycle_authorization_sha256=authorized["window_cycle_authorization_sha256"],
        publication_authorization_reference=authorized["publication_authorization_reference"],
        production_binding=factory.production_binding_payload,
    )
    state.attach_downstream_binding(session, downstream)
    breadth = _capture_breadth(
        provider, package=package, acquisition=acquisition, equity_cutoff=receipt[1], api_key=api_key,
        clock=clock, transport_factory=transport_factory,
        **({} if broad_scan is None else {"observer": broad_scan.observe_capture}),
    )
    result = {
        "status": "ATTACHED", "window_id": str(target_window_id),
        "equity_cutoff": receipt[1].isoformat(), "options_cutoff": options_cutoff.isoformat(),
        "contracts": len(acquisition.contract_tickers), "sequence": downstream.sequence,
        "quiet_contracts": quiet_contract_count(
            ((row.underlyer, row.option_type, row.market_data_time) for row in capture.selection.selected),
            valid_until=capture.selection.valid_until,
            maximum_age=timedelta(seconds=capture.selection.policy.maximum_snapshot_age_seconds),
        ),
        "breadth": breadth,
    }
    if first_window is not None:
        result["first_window"] = first_window  # r207 bind (RECORD / ON)
    if levels is not None:
        recorded = _record_levels(
            levels, provider, acquisition=acquisition, equity_cutoff=receipt[1], window_id=target_window_id,
            breadth=breadth,
        )
        if recorded is not None:
            result["levels"] = recorded
    if oi_change is not None:
        changed = _record_oi_change(
            oi_change, provider, acquisition=acquisition, equity_cutoff=receipt[1], window_id=target_window_id,
            breadth=breadth,
        )
        if changed is not None:
            result["oi_change"] = changed
    if uscan is not None:
        observed = _record_uscan(
            uscan, provider, acquisition=acquisition, equity_cutoff=receipt[1], window_id=target_window_id,
            breadth=breadth,
        )
        if observed is not None:
            result["uscan"] = observed
    if vskew is not None:
        skewed = _record_vskew(
            vskew, provider, acquisition=acquisition, equity_cutoff=receipt[1], window_id=target_window_id,
            breadth=breadth,
        )
        if skewed is not None:
            result["vskew"] = skewed
    if vcrush is not None:
        crushed = _record_vcrush(
            vcrush, provider, acquisition=acquisition, equity_cutoff=receipt[1], window_id=target_window_id,
            breadth=breadth,
        )
        if crushed is not None:
            result["vcrush"] = crushed
    if broad_scan is not None:
        scanned = _record_broad_scan(
            broad_scan, provider, package=package, acquisition=acquisition, equity_cutoff=receipt[1],
            window_id=target_window_id, api_key=api_key, clock=clock, transport_factory=transport_factory,
            **_signal_context(broad_scan, binding=binding, receipt=receipt, options_cutoff=options_cutoff),
        )
        if scanned is not None:
            result["broad_scan"] = scanned
    return result


def _signal_context(recorder, *, binding, receipt, options_cutoff):
    """G106 RB9: what the broad scan's STOCK_SIGNAL route reads the window role's OS inputs with (the Equity receipt,
    the Options cutoff as the decision time, the history binding's source cohort, the security ids and the Options
    underlyings). Nothing is built or passed when that route is off (the call is the one before)."""
    if getattr(recorder, "signal_route", None) is None:
        return {}
    try:
        return {"signal_context": {
            "equity_receipt_id": str(receipt[0]), "decision_at": options_cutoff,
            "history_source_cohort_id": binding.history.source_cohort_id,
            "security_ids": dict(binding.enrollment.equity_plan.security_ids),
            "underlyings": tuple(binding.enrollment.control_plane.universe.option_underlyings),
        }}
    except Exception as error:  # noqa: BLE001 - the route says why it requested nothing
        return {"signal_context": {"error": f"{type(error).__name__}: {str(error)[:160]}"}}


def _record_broad_scan(recorder, provider, *, package, acquisition, equity_cutoff, window_id, api_key, clock,
                       transport_factory, signal_context=None):
    """G106 RB (RECORD only): after the chain capture and the other lanes, store the window's versioned chain
    observations, select the broad candidates and fetch their trades (the targeted REST trade pass) and write the
    activity rows. It never changes the window and never fails the cycle. `signal_context`: the RB9
    signal route's inputs, None (and not passed on) when that route is off."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), cohort_id=acquisition.authority.cohort_id, clock=clock,
            rest_context={
                "api_key": api_key, "transport_factory": transport_factory,
                "cohort_id": acquisition.authority.cohort_id,
                "authorization_reference": str(package["authorization_reference"]),
                "authorized_until": acquisition.authority.acquisition_stop,
            },
            **({} if signal_context is None else {"signal_context": signal_context}),
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _record_levels(recorder, provider, *, acquisition, equity_cutoff, window_id, breadth):
    """G106 levels (RECORD only): after the chain capture, dealer gamma and delta levels per name from the capture just
    stored (one short read-only transaction on the pool's other connection), logged. It never changes the window and
    never fails the cycle."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), breadth=breadth,
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _record_oi_change(recorder, provider, *, acquisition, equity_cutoff, window_id, breadth):
    """G106 D8 / G102 R51 (RECORD only): once per session, after the first chain capture, the watched contracts' open
    interest against the previous session's close snapshot (one short read-only transaction), logged. It never changes
    the window and never fails the cycle; None on the session's other windows."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), watched=acquisition.contract_tickers, breadth=breadth,
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _record_uscan(recorder, provider, *, acquisition, equity_cutoff, window_id, breadth):
    """G106 D17 U-SCAN (RECORD only): after the chain capture and the other lanes, the unusual-activity observations of
    the whole captured chain (one short read-only transaction), logged with the watched flag and a would-promote flag
    that nothing acts on. It never changes the window and never fails the cycle."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), watched=acquisition.contract_tickers, breadth=breadth,
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _record_vskew(recorder, provider, *, acquisition, equity_cutoff, window_id, breadth):
    """G106 D12 V-SKEW (RECORD only): the 7 / 30 day 25-delta put-call skew per name from the capture just stored,
    against the name's daily history (one short read-only transaction; the session's first window also reads the
    history), logged. It never changes the window and never fails the cycle."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), breadth=breadth,
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _record_vcrush(recorder, provider, *, acquisition, equity_cutoff, window_id, breadth):
    """G106 V-CRUSH (RECORD only): per name the ATM IV against HV20 / HV30, its own closing history and SPY, the
    option volume against its daily average and the earnings dates, from the capture just stored (one short read-only
    transaction; the session's first window also reads the session context), logged with a candidate iron condor. It
    never changes the window and never fails the cycle."""
    try:
        return recorder.record_window(
            provider, session_date=acquisition.authority.session_date, equity_cutoff=equity_cutoff,
            window_id=str(window_id), breadth=breadth,
        )
    except Exception as error:  # noqa: BLE001 - the recorder never raises; this only guards the call itself
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


BREADTH_SECONDS = 150


def _breadth_spots(provider, underlyings, available_before):
    from .advanced_options_p8_production import _PostgresSelectionSpots

    spots = _PostgresSelectionSpots(provider, UUID(int=1))
    try:
        return dict(spots.load_spots(underlyings=underlyings, available_before=available_before))
    except Exception:  # noqa: BLE001 - one missing spot only drops that underlying
        found = {}
        for underlying in underlyings:
            try:
                found.update(spots.load_spots(underlyings=(underlying,), available_before=available_before))
            except Exception:  # noqa: BLE001
                continue
        return found


def _capture_breadth(provider, *, package, acquisition, equity_cutoff, api_key, clock, transport_factory,
                     observer=None, until=None):
    """G75: the option chain beside the stream, after the window is attached, so it never delays or decides it.
    `observer`: the G106 RB versioned observations (None when OFF: the capture call is the same as before)."""
    try:
        underlyings = tuple(sorted({
            str(ticker).strip().upper() for ticker in (package.get("cohort") or {}).get("underlyings") or ()
        }))
        if not underlyings:
            return {"status": "NO_UNDERLYINGS"}
        deadline = min(clock() + timedelta(seconds=BREADTH_SECONDS), acquisition.authority.acquisition_stop)
        if until is not None:  # r207 bind: the opening pass ends before the next Equity receipt can come
            deadline = min(deadline, until)
        if deadline <= clock():
            return {"status": "AFTER_ACQUISITION_STOP"}
        spots = _breadth_spots(provider, underlyings, clock())
        transport = transport_factory(
            api_key, maximum_response_bytes=breadth_capture.RESPONSE_BYTE_CEILING, deadline=deadline, clock=clock,
        )
        return breadth_capture.capture_options_breadth(
            provider, session_date=acquisition.authority.session_date, underlyings=underlyings, spots=spots,
            equity_cutoff=equity_cutoff, cohort_id=acquisition.authority.cohort_id,
            authorization_reference=str(package["authorization_reference"]),
            authorized_until=acquisition.authority.acquisition_stop, transport=transport, deadline=deadline,
            clock=clock, **({} if observer is None else {"observer": observer}),
        )
    except Exception as error:  # noqa: BLE001 - breadth is display and detector input, never a window gate
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}


def _opening_breadth(provider, *, session_date, api_key, clock, transport_factory, until=None):
    """r207 bind ON (design 2.5): one breadth pass at activation, keyed by the session open (equity_cutoff = the open,
    before every Equity window's cutoff), so Screener / Exposure are live ~4 minutes before the first attach. Skipped
    when rows for that key exist (a scheduler restart). Same capture, budget and failure isolation as every pass."""
    try:
        from options.calendar import OptionExchangeCalendar

        state = PostgresContinuousSessionStateRepository(provider, session_date=session_date)
        package = state.load_package()
        acquisition = state.load_acquisition_binding()
        opened = OptionExchangeCalendar().session_open(acquisition.authority.session_date)
        with provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT count(*) FROM rt.option_breadth_captures WHERE session_date=%s AND equity_cutoff=%s",
                (acquisition.authority.session_date, opened),
            )
            existing = int(unit.cursor.fetchone()[0])
        if existing:
            return {"status": "SKIPPED_ALREADY_CAPTURED", "equity_cutoff": opened.isoformat(), "rows": existing}
    except Exception as error:  # noqa: BLE001 - never a window gate
        return {"status": "FAILED", "reason": f"{type(error).__name__}: {str(error)[:160]}"}
    result = _capture_breadth(
        provider, package=package, acquisition=acquisition, equity_cutoff=opened, api_key=api_key, clock=clock,
        transport_factory=transport_factory, until=until,
    )
    return {"equity_cutoff": opened.isoformat(), **(result if isinstance(result, dict) else {"result": result})}
