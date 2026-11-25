"""G106 RB5: contract activity as an OS participation input (REALTIME_V3_OS_ACTIVITY_INPUT OFF / RECORD / ON)."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

from realtime import advanced_options_activity_input as activity
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_os_participation import (
    OSParticipationPrint, contract_participation, evaluate_os_participation, os_participation_policy,
)

UTC = timezone.utc
SESSION = date(2026, 11, 24)
CUTOFF = datetime(2026, 11, 24, 18, 0, tzinfo=UTC)
SETTING = activity.OS_ACTIVITY_INPUT_SETTING
QUOTE_ONLY = "O:NVDA261125C00155000"      # bound, trades not streamed
BROAD = "O:NVDA261204C00160000"           # outside the bound set
STREAMED = "O:NVDA261218C00150000"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    monkeypatch.delenv(SETTING, raising=False)
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()
    activity._WINDOW.update(key=None, read=None, document=None)
    yield
    os_participation_policy.cache_clear()
    o1_liquidity_floor_policy.cache_clear()


def _row(ticker, *, minutes=3, volume=6000, oi=1000, state="SNAPSHOT", kind="call", w30=400, premium="80000"):
    return {"contract_ticker": ticker, "underlying": "NVDA", "contract_type": kind, "batch_sequence": 7,
            "coverage_state": "COMPLETE",
            "latest_trade_at": None if minutes is None else CUTOFF - timedelta(minutes=minutes),
            "window_30m_volume": w30, "window_30m_premium": Decimal(premium), "day_volume": volume,
            "day_volume_state": state, "open_interest": oi, "sources": ["QUOTE_ONLY_TOP_UP"],
            "capabilities": ["CHAIN_SNAPSHOT", "STREAM_QUOTES", "REST_TRADES"]}


def _stream(ticker, minutes, *, volume, oi=1000):
    return OSParticipationPrint(
        contract_ticker=ticker, underlyer="NVDA", call_put="C", event_time=CUTOFF - timedelta(minutes=minutes),
        size=50, premium=Decimal("20000"), side_class="AT_OR_ABOVE_ASK", multi_leg=False, day_volume=volume,
        open_interest=oi, side_confidence="HIGH")


def _signal(direction=1, detector="OS2"):
    return SimpleNamespace(detector_id=detector, signal_id=UUID(int=11), underlyer="NVDA", direction=direction,
                           market_time=CUTOFF - timedelta(minutes=5), valid_until=CUTOFF + timedelta(minutes=25),
                           levels=None)


NOT_PINNED = "NOT_PINNED"


def _ids(count):
    return [str(UUID(int=100 + index)) for index in range(count)]


class _Cursor:
    """Answers the module's statements in order: SHOW, set_config, the window's stored selection, the rows,
    set_config. `head` = (batches selected, newest sequence, newest fetch_to), or NOT_PINNED for no stored row."""

    def __init__(self, head, rows, *, fail=False):
        self.head, self.rows, self.fail, self.statements, self.current = head, rows, fail, [], None
        self.parameters = []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        self.parameters.append(params)
        if self.fail and "option_activity_selections" in sql:
            raise RuntimeError('relation "rt.option_activity_selections" does not exist')
        if sql.startswith("SHOW"):
            self.current = [("30s",)]
        elif "FROM rt.option_activity_selections" in sql:
            self.current = [] if self.head == NOT_PINNED else [
                (_ids(self.head[0]), self.head[1], self.head[2], CUTOFF - timedelta(seconds=5), CUTOFF)]
        elif "DISTINCT ON" in sql:
            self.current = [tuple(row[name] for name in activity._ROW_COLUMNS) for row in self.rows]
        else:
            self.current = [(None,)]

    def fetchone(self):
        return self.current[0] if self.current else None

    def fetchall(self):
        return self.current


def _plan():
    return SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(cohort_id=UUID(int=5), session_date=SESSION))


def _evaluate(packageable=frozenset({QUOTE_ONLY, STREAMED})):
    policy = os_participation_policy()
    return lambda view, rows: evaluate_os_participation(
        view, rows, cutoff=CUTOFF, policy=policy, packageable=lambda ticker: ticker in packageable)


def _signals():
    return {"OS1": [], "OS2": [(_signal(), True)]}


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), ("record", "RECORD"), (" On ", "ON")])
def test_the_switch(raw, expected):
    assert activity.os_activity_input_mode({} if raw is None else {SETTING: raw}).value == expected


def test_an_invalid_value_is_refused():
    with pytest.raises(ValueError):
        activity.os_activity_input_mode({SETTING: "YES"})


# ---- rows and the merge -----------------------------------------------------------------------------------------------

def test_an_activity_row_is_a_direction_free_participation_row():
    built, reason = activity.participation_from_activity(_row(QUOTE_ONLY), CUTOFF)
    assert reason is None and (built.underlyer, built.call_put, built.day_volume, built.open_interest) == (
        "NVDA", "C", 6000, 1000)
    assert built.latest_print_at == CUTOFF - timedelta(minutes=3) and built.ratio == Decimal(6)
    # REST volume is unclassified: it can never satisfy the ask-side alternative or FLOW20.
    assert (built.flow_volume, built.unclassified_volume, built.ask_volume, built.bid_volume) == (400, 400, 0, 0)
    assert built.ask_premium == built.bid_premium == Decimal(0) and built.flow_premium == Decimal("80000")
    for row, why in ((_row(QUOTE_ONLY, minutes=None), "NO_TRADE"), (_row(QUOTE_ONLY, minutes=-1), "TRADE_AFTER_CUTOFF"),
                     (_row(QUOTE_ONLY, state="STALE_PRIOR_SESSION"), "DAY_VOLUME_UNKNOWN"),
                     (_row(QUOTE_ONLY, state="UNKNOWN", volume=None), "DAY_VOLUME_UNKNOWN")):
        assert activity.participation_from_activity(row, CUTOFF) == (None, why)


def test_the_merge_adds_unseen_contracts_and_refreshes_a_stream_row_only_when_the_activity_is_newer():
    stream = contract_participation([_stream(STREAMED, 2, volume=900), _stream(QUOTE_ONLY, 130, volume=1200)], CUTOFF)
    merged, how, skipped = activity.merge_participation(stream, {
        QUOTE_ONLY: _row(QUOTE_ONLY, minutes=3, volume=6000),           # the stream's last print is 130 min old
        STREAMED: _row(STREAMED, minutes=10, volume=950),               # the stream is newer: untouched
        BROAD: _row(BROAD, minutes=4, volume=4000, oi=500),
        "O:NVDA261204P00140000": _row("O:NVDA261204P00140000", minutes=None),
    }, CUTOFF)
    assert how == {QUOTE_ONLY: "STREAM_REFRESHED", BROAD: "ACTIVITY"}
    assert skipped == {"NO_TRADE": 1, "STREAM_NEWER": 1}
    refreshed = merged[QUOTE_ONLY]
    assert (refreshed.day_volume, refreshed.latest_print_at) == (6000, CUTOFF - timedelta(minutes=3))
    assert refreshed.ask_volume == 50 and refreshed.ask_premium == Decimal("20000")    # the stream's side evidence
    assert merged[STREAMED] is stream[STREAMED] and merged[BROAD].unclassified_volume == 400
    assert set(stream) == {STREAMED, QUOTE_ONLY}                        # the input is not changed


# ---- the read ---------------------------------------------------------------------------------------------------------

def test_the_read_takes_batches_committed_before_the_cutoff_and_restores_the_timeout():
    cursor = _Cursor((4, 7, CUTOFF - timedelta(minutes=2)), [_row(QUOTE_ONLY)])
    read = activity.read_activity_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["NVDA"])
    assert read.status == "OK" and list(read.rows) == [QUOTE_ONLY]
    assert read.manifest["batches"] == 4 and read.manifest["newest_sequence"] == 7
    assert read.manifest["freeze_at"] == (CUTOFF - timedelta(seconds=5)).isoformat()
    assert read.identity == ("OS_ACTIVITY_INPUT", activity.POLICY_SHA256, read.manifest["sha256"])
    assert cursor.statements[0] == "SAVEPOINT os_activity_input" and cursor.statements[-1].startswith("RELEASE")
    assert sum("set_config('statement_timeout'" in sql for sql in cursor.statements) == 2
    # The same cutoff and the same batches give the same identity (a replay).
    again = activity.read_activity_cursor(_Cursor((4, 7, CUTOFF - timedelta(minutes=2)), []), session_date=SESSION,
                                          cutoff=CUTOFF, underlyings=["NVDA"])
    assert again.manifest["sha256"] == read.manifest["sha256"]
    # The rows are read by the stored batch ids, never by a commit time.
    rows_at = next(index for index, sql in enumerate(cursor.statements) if "DISTINCT ON" in sql)
    assert cursor.parameters[rows_at] == (SESSION, _ids(4), ["NVDA"]) and "committed_at" not in cursor.statements[rows_at]
    assert read.manifest["pinned"] is True
    # Another selection (one batch more) is another identity.
    other = activity.read_activity_cursor(_Cursor((5, 8, CUTOFF - timedelta(minutes=2)), []), session_date=SESSION,
                                          cutoff=CUTOFF, underlyings=["NVDA"])
    assert other.manifest["sha256"] != read.manifest["sha256"]


def test_without_a_stored_selection_the_activity_is_unused():
    cursor = _Cursor(NOT_PINNED, [_row(QUOTE_ONLY)])
    read = activity.read_activity_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["NVDA"])
    assert (read.status, read.usable, read.rows, read.manifest["pinned"]) == ("NOT_PINNED", False, {}, False)
    assert not any("DISTINCT ON" in sql for sql in cursor.statements)


class _PinCursor:
    def __init__(self, store, fail=False):
        self.store, self.fail, self.current, self.rowcount, self.statements = store, fail, [], 0, []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        if self.fail:
            raise RuntimeError("permission denied for table option_activity_selections")
        if sql.startswith("INSERT INTO rt.option_activity_selections"):
            key = (params["session"], params["cohort"], params["cutoff"], params["consumer"])
            self.rowcount = int(key not in self.store)
            self.store.setdefault(key, params)
        elif "FROM rt.option_activity_selections" in sql:
            self.current = [("row",)] if tuple(params) in self.store else []
        else:
            self.current = [(None,)]

    def fetchone(self):
        return self.current[0] if self.current else None


class _PinProvider:
    def __init__(self, fail=False):
        self.store, self.fail, self.cursors, self.read_only = {}, fail, [], []

    def transaction(self, role, read_only=False, **_kwargs):
        from contextlib import contextmanager

        @contextmanager
        def unit():
            self.read_only.append(read_only)
            self.cursors.append(_PinCursor(self.store, self.fail))
            yield SimpleNamespace(cursor=self.cursors[-1])
        return unit()


def test_the_selection_is_stored_once_per_window_and_kept_by_every_later_assembly():
    provider = _PinProvider()
    assert activity.pin_window_selection(provider, _plan(), {}) == "OFF" and provider.cursors == []
    on = {SETTING: "ON"}
    assert activity.pin_window_selection(provider, _plan(), on) == "PINNED"
    stored = next(iter(provider.store.values()))
    assert stored["freeze"] == CUTOFF - timedelta(seconds=5) and stored["consumer"] == "OS_ACTIVITY_INPUT"
    insert = next(sql for sql in provider.cursors[-1].statements if sql.startswith("INSERT"))
    assert "committed_at<=%(freeze)s" in insert and "ON CONFLICT" in insert and "DO NOTHING" in insert
    # The second assembly, a restarted process or a replay: the stored row stays, nothing is selected again.
    assert activity.pin_window_selection(provider, _plan(), on) == "KEPT" and len(provider.store) == 1
    assert not any(sql.startswith("INSERT") for sql in provider.cursors[-1].statements)
    assert provider.read_only == [False, False]              # its own short write transaction
    # A failed write never raises; the read then reports NOT_PINNED with the reason.
    broken = _PinProvider(fail=True)
    assert activity.pin_window_selection(broken, _plan(), {SETTING: "RECORD"}) == "FAILED:RuntimeError"
    read = activity.read_activity_cursor(_Cursor(NOT_PINNED, []), session_date=SESSION, cutoff=CUTOFF,
                                         underlyings=["NVDA"], cohort_id=UUID(int=5))
    assert read.status == "NOT_PINNED" and "permission denied" in read.error


def test_no_batch_a_stale_batch_and_a_failed_read_are_statuses_never_errors():
    none = activity.read_activity_cursor(_Cursor((0, None, None), []), session_date=SESSION, cutoff=CUTOFF,
                                         underlyings=["NVDA"])
    assert (none.status, none.usable, none.rows) == ("NO_BATCH", False, {})
    stale_cursor = _Cursor((3, 5, CUTOFF - timedelta(minutes=16)), [_row(QUOTE_ONLY)])
    stale = activity.read_activity_cursor(stale_cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["NVDA"])
    assert stale.status == "STALE" and stale.rows == {}
    assert not any("DISTINCT ON" in sql for sql in stale_cursor.statements)        # the rows are not even read
    failed_cursor = _Cursor(None, [], fail=True)
    failed = activity.read_activity_cursor(failed_cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=["NVDA"])
    assert failed.status == "READ_FAILED:RuntimeError" and "does not exist" in failed.error
    assert failed_cursor.statements[-2:] == ["ROLLBACK TO SAVEPOINT os_activity_input",
                                             "RELEASE SAVEPOINT os_activity_input"]


# ---- the hook ---------------------------------------------------------------------------------------------------------

def test_off_reads_nothing_and_returns_the_same_rows():
    stream = contract_participation([_stream(STREAMED, 2, volume=900)], CUTOFF)
    cursor = _Cursor((4, 7, CUTOFF), [_row(QUOTE_ONLY)])
    rows, identity = activity.apply_os_activity_input(cursor, _plan(), stream, _signals(), evaluate=_evaluate(),
                                                      environ={})
    assert rows is stream and identity is None and cursor.statements == []
    assert activity.record_os_activity_input(cutoff=CUTOFF, environ={}) is None


def test_record_compares_and_leaves_the_lanes_alone_and_on_uses_the_merged_rows():
    # The stream's only candidate has ratio 0.9: the signal does not confirm today.
    stream = contract_participation([_stream(STREAMED, 2, volume=900)], CUTOFF)
    lines = []
    for mode in ("RECORD", "ON"):
        cursor = _Cursor((4, 7, CUTOFF - timedelta(minutes=2)), [_row(QUOTE_ONLY), _row(BROAD, volume=9000)])
        bound = lambda ticker: ticker != BROAD  # noqa: E731
        rows, identity = activity.apply_os_activity_input(
            cursor, _plan(), stream, _signals(), evaluate=_evaluate(), is_bound=bound, environ={SETTING: mode})
        # A second assembly of the same window reuses the read.
        statements = len(cursor.statements)
        again, identity_again = activity.apply_os_activity_input(
            cursor, _plan(), stream, _signals(), evaluate=_evaluate(), is_bound=bound, environ={SETTING: mode})
        assert len(cursor.statements) == statements and identity_again == identity
        if mode == "RECORD":
            assert rows is stream and identity is None
        else:
            # The broad contract is not bound: it cannot have a cutoff mark, so the lanes never see it.
            assert set(rows) == {STREAMED, QUOTE_ONLY} and identity[0] == "OS_ACTIVITY_INPUT"
            assert set(again) == set(rows)
        result = activity.record_os_activity_input(
            cutoff=CUTOFF, window_id="w", environ={SETTING: mode},
            emit=lambda event, document: lines.append((event, document)))
        assert result == {"status": "OK", "applied": mode == "ON", "confirmations_gained": 1,
                          "needs_stream_promotion": 0}
    (_event, record), (_event_on, on) = lines
    assert record["applied"] is False and on["applied"] is True
    assert record["merged"] == {"activity_only": 1, "stream_refreshed": 0} and record["signals_changed"] == 1
    assert (record["activity_rows_bound"], record["activity_rows_not_bound"]) == (1, 1)
    changed = record["signals"][0]
    assert changed["stream"]["contract"] is None and changed["stream"]["reasons"] == ["OSP_PARTICIPATION_BELOW_BASELINE"]
    # The bound quote-only contract confirms (6x) and can be packaged, although the broad one has the higher ratio.
    assert changed["merged"]["contract"] == QUOTE_ONLY and changed["merged"]["how"] == "ACTIVITY"
    assert changed["merged"]["packageable"] is True and changed["merged"]["candidates"] == 2
    assert record["needs_stream_promotion_count"] == 0             # the lanes confirmed: nothing is missed
    assert activity._WINDOW["key"] is None                                 # the window's state is cleared


def test_on_with_an_unusable_read_keeps_todays_rows_and_says_why():
    stream = contract_participation([_stream(STREAMED, 2, volume=900)], CUTOFF)
    lines = []
    for cursor, status in ((_Cursor((3, 5, CUTOFF - timedelta(minutes=20)), []), "STALE"),
                           (_Cursor(None, [], fail=True), "READ_FAILED:RuntimeError")):
        rows, identity = activity.apply_os_activity_input(
            cursor, _plan(), stream, _signals(), evaluate=_evaluate(), environ={SETTING: "ON"})
        assert rows is stream and identity is None
        activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                          emit=lambda event, document: lines.append(document))
        assert (lines[-1]["status"], lines[-1]["applied"], lines[-1]["confirmations_gained"]) == (status, False, 0)
        assert lines[-1]["needs_stream_promotion_count"] == 0


def test_no_live_signal_reads_nothing_and_a_broken_evaluation_never_raises():
    stream = contract_participation([_stream(STREAMED, 2, volume=900)], CUTOFF)
    cursor = _Cursor((4, 7, CUTOFF), [])
    rows, identity = activity.apply_os_activity_input(cursor, _plan(), stream, {"OS1": [], "OS2": []},
                                                      evaluate=_evaluate(), environ={SETTING: "ON"})
    assert rows is stream and identity is None and cursor.statements == []
    lines = []
    activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                      emit=lambda event, document: lines.append(document))
    assert lines[0]["status"] == "NO_LIVE_SIGNAL"
    cursor = _Cursor((4, 7, CUTOFF - timedelta(minutes=2)), [_row(QUOTE_ONLY)])
    rows, identity = activity.apply_os_activity_input(
        cursor, _plan(), stream, _signals(), evaluate=lambda *_a: 1 / 0, environ={SETTING: "ON"})
    assert rows is stream and identity is None
    activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                      emit=lambda event, document: lines.append(document))
    assert lines[1]["status"] == "FAILED:ZeroDivisionError"
    activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                      emit=lambda event, document: lines.append(document))
    assert lines[2]["status"] == "NO_ASSEMBLY"


# ---- the lane assembly itself (the loader), ON ------------------------------------------------------------------------

def test_the_lane_assembly_confirms_and_packages_a_quote_only_contract_from_activity(monkeypatch):
    """No stored stream print at all: today the signal has no candidate. With the activity row of a bound contract that
    has a cutoff mark, v2 confirms it, packages it at the mark, and the batches' identity joins the lane's identity."""
    from datetime import date as date_type
    from uuid import NAMESPACE_URL, uuid5

    import realtime.advanced_options_native_loader as loader
    import test_os_participation as base
    from realtime.advanced_options_native_adapters import AdvancedOSParticipationInvocation
    from realtime.advanced_options_os_participation import OSParticipationMode, os_participation_event_id
    from realtime.preflight import DetectorFamily

    invocation, lanes = base._lanes()
    signal = invocation.signal
    cutoff = base.CUTOFF
    call = f"O:{signal.underlyer}261120C00180000"
    contract = SimpleNamespace(instrument_id=9001, contract_id=101, catalog_version_id=7, contract_ticker=call,
                               call_put="C", strike=Decimal("180"), expiration=date_type(2026, 11, 20), multiplier=100)
    mark = SimpleNamespace(instrument_id=9001, bid=Decimal("1.0"), ask=Decimal("1.2"), mark=Decimal("1.1"),
                           market_time=cutoff - timedelta(milliseconds=300), evidence_id=uuid5(NAMESPACE_URL, "m"))
    vertical = SimpleNamespace(by_ticker={call: contract}, marks={9001: mark})
    monkeypatch.setattr(loader, "_os_participation_inputs",
                        lambda cursor, plan, captured: ({"OS1": [(signal, False)], "OS2": []}, (), vertical))
    monkeypatch.setattr(loader, "_packages_for_events", lambda cursor, **kwargs: {})
    row = {**_row(call, volume=1500, oi=300), "underlying": signal.underlyer,
           "latest_trade_at": cutoff - timedelta(minutes=4)}

    def assemble(mode):
        monkeypatch.setenv(SETTING, mode) if mode else monkeypatch.delenv(SETTING, raising=False)
        activity._WINDOW.update(key=None, read=None, document=None)
        cursor = _Cursor((2, 3, cutoff - timedelta(minutes=1)), [row])
        (os1, identity), _ = loader._apply_os_participation(cursor, base._plan(), OSParticipationMode.ON, lanes, {})
        return os1, identity, cursor

    off, off_identity, off_cursor = assemble(None)
    assert off.invocations[0].outcome.confirmed_contract is None and off.invocations[0].package is None
    assert not any("option_rest_trade_batches" in sql for sql in off_cursor.statements)
    record, record_identity, _cursor = assemble("RECORD")
    assert record.invocations[0].outcome.confirmed_contract is None and record_identity == off_identity
    on, on_identity, _cursor = assemble("ON")
    (v2,) = on.invocations
    assert isinstance(v2, AdvancedOSParticipationInvocation) and v2.outcome.confirmed_contract == call
    assert v2.event_id == os_participation_event_id("OS1", str(signal.signal_id), call)
    assert v2.package.legs[0].contract_ticker == call and v2.package.legs[0].entry_mark == Decimal("1.1")
    assert on_identity[-1][0] == "OS_ACTIVITY_INPUT" and on_identity[-1][1] == activity.POLICY_SHA256
    assert on_identity[:-1] != off_identity                      # the confirmed contract is in the lane's identity
    assert DetectorFamily.OS1 in lanes


# ---- the recorded limit: a broad contract confirms, no alert without its quotes on the stream -------------------------

def test_a_signal_only_a_broad_contract_would_confirm_is_recorded_as_needing_stream_promotion():
    """The stream's candidate is below the ratio and the only activity row that passes belongs to a contract outside
    the bound set. The lanes do not confirm (today's outcome, no alert); the line names the contract that would have."""
    stream = contract_participation([_stream(STREAMED, 2, volume=900)], CUTOFF)
    lines = []
    cursor = _Cursor((4, 7, CUTOFF - timedelta(minutes=2)), [_row(BROAD, volume=9000, oi=500)])
    rows, identity = activity.apply_os_activity_input(
        cursor, _plan(), stream, _signals(), evaluate=_evaluate(), is_bound=lambda ticker: ticker != BROAD,
        environ={SETTING: "ON"})
    assert set(rows) == {STREAMED} and identity[0] == "OS_ACTIVITY_INPUT"
    assert _evaluate()(SimpleNamespace(detector="OS2", signal_id="s", underlyer="NVDA", direction=1,
                                       market_time=CUTOFF, valid_until=CUTOFF, first_window=True, levels=None),
                       rows).confirmed_contract is None
    result = activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                               emit=lambda event, document: lines.append(document))
    assert result["needs_stream_promotion"] == 1 and result["confirmations_gained"] == 0
    (line,) = lines
    (missed,) = line["needs_stream_promotion"]
    assert missed["contract"] == BROAD and missed["ratio"] == 18.0 and missed["reason"] == "NOT_BOUND_NO_CUTOFF_MARK"
    assert missed["lane_reasons"] == ["OSP_PARTICIPATION_BELOW_BASELINE"] and missed["last_trade_age_s"] == 180.0
    assert (line["activity_rows_bound"], line["activity_rows_not_bound"]) == (0, 1) and line["signals_changed"] == 0


def test_broad_contracts_cannot_use_up_the_refills_tries_ahead_of_a_bound_contract():
    """Live has the expression refill ON: it tries the confirming contracts in ratio order, a limited number of times,
    for one with a cutoff mark. Six broad contracts with higher ratios than the bound one must not hide it."""
    from realtime.advanced_options_os_participation import OS_REFILL_MAX_TRIES, OSRefillMode

    policy = os_participation_policy()
    broad = [f"O:NVDA261204C0016{index}000" for index in range(OS_REFILL_MAX_TRIES + 1)]
    rows = [_row(ticker, volume=20000 + index, oi=500) for index, ticker in enumerate(broad)] + [_row(QUOTE_ONLY)]
    evaluate = lambda view, given: evaluate_os_participation(  # noqa: E731
        view, given, cutoff=CUTOFF, policy=policy, packageable=lambda ticker: ticker == QUOTE_ONLY,
        refill=OSRefillMode.ON)
    lines = []
    for bound, expected in ((lambda ticker: ticker == QUOTE_ONLY, QUOTE_ONLY), (lambda ticker: True, None)):
        activity._WINDOW.update(key=None, read=None, document=None)
        merged, _identity = activity.apply_os_activity_input(
            _Cursor((4, 7, CUTOFF - timedelta(minutes=2)), rows), _plan(), {}, _signals(), evaluate=evaluate,
            is_bound=bound, environ={SETTING: "ON"})
        from realtime.advanced_options_os_participation import signal_view

        outcome = evaluate(signal_view(_signal(), True), merged)
        assert (outcome.confirmed_contract if outcome.packageable else None) == expected
        activity.record_os_activity_input(cutoff=CUTOFF, environ={SETTING: "ON"},
                                          emit=lambda event, document: lines.append(document))
    # With the bound rule the alert is on the bound contract; without it the refill runs out of tries on broad ones.
    assert lines[0]["confirmations_gained"] == 1 and lines[0]["signals"][0]["merged"]["packageable"] is True
