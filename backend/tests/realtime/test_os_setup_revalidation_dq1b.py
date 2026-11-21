"""G106 DQ1b (Nov 21 2026): policy os_setup_revalidation_v2 on REALTIME_V3_OS_SETUP_REVALIDATION (G106 matrix 13.2).

(a) Incomplete later bars (missing within the 45-minute load, or stale) without a fresh spot are
    OSP_SETUP_INSUFFICIENT_HISTORY, never VALID. Fresh spot = market time within 300 s before the options cutoff.
(b) The first breach of a signal id persists for the session in the window process (bounded, cleared at a session
    change); a spot-only breach cannot become VALID again when the spot recovers. A restart loses it (stated, recorded).
(c) The spot's market time and age are in the setup block.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

import realtime.advanced_options_os_setup_revalidation as rv
from realtime.advanced_options_os_participation import EXTENDED_5M_BARS, OSParticipationMode, os_participation_documents
from realtime.advanced_options_os_setup_revalidation import (
    FIRST_INVALID_MEMO,
    FLAG_BARS_MISSING,
    FLAG_BARS_STALE,
    FLAG_MEMO_FULL,
    FLAG_SPOT_STALE,
    FLAG_SPOT_UNAVAILABLE,
    REASON_INSUFFICIENT_HISTORY,
    REASON_INVALIDATED_EARLIER,
    REASON_STOP_THROUGH_AT_CUTOFF,
    REASON_STOP_TOUCHED,
    FirstInvalidMemo,
    OSSetupRevalidationMode,
    check_signals,
    revalidate_setup,
    setup_window_counts,
    spot_times_from_rolling_state,
)
from test_os_setup_revalidation_dq1 import SESSION, T0, _bar, _setup_loader, _signal

UTC = timezone.utc
RECORD = OSSetupRevalidationMode.RECORD


@pytest.fixture(autouse=True)
def _clean_memo():
    FIRST_INVALID_MEMO.clear()
    yield
    FIRST_INVALID_MEMO.clear()


def at(minutes, seconds=0):
    return T0 + timedelta(minutes=minutes, seconds=seconds)


def check(signal, bars, *, equity, options=None, spot=None, spot_time=None, memo=None):
    """check_signals for one signal (the window's path), at Equity cutoff `equity` and options cutoff `options`."""
    options = options or equity
    result = check_signals([(signal, False)], {signal.underlyer: [(bar, None) for bar in bars]}, equity_cutoff=equity,
                           spots={} if spot is None else {signal.underlyer: spot},
                           spot_times={} if spot_time is None else {signal.underlyer: spot_time}, mode=RECORD,
                           options_cutoff=options, session_date=SESSION, memo=memo)
    return result[str(signal.signal_id)]


# --- (a) insufficient history ------------------------------------------------------------------------------------------

def test_13_2_repro_one_early_bar_two_missing_intervals_and_no_spot_is_not_valid():
    """The review's pure call: one early later bar, two missing intervals, no spot. v1: VALID with flags."""
    signal = _signal()
    early = [_bar(5, "100.5", "101", "100.8")]
    result = revalidate_setup(signal, [(bar, None) for bar in early], equity_cutoff=at(15), spot=None,
                              options_cutoff=at(15, 40))
    assert not result.valid and result.reasons == (REASON_INSUFFICIENT_HISTORY,)
    assert result.flags == (FLAG_BARS_MISSING, FLAG_BARS_STALE, FLAG_SPOT_UNAVAILABLE)
    assert (result.document["later_bars"], result.document["expected_bars"], result.document["expected_in_load"],
            result.document["later_bars_in_load"]) == (1, 3, 3, 1)


@pytest.mark.parametrize("age,fresh", [(0, True), (60, True), (300, True), (301, False), (900, False), (-5, False)])
def test_a_fresh_spot_stands_in_for_incomplete_bars_and_a_stale_or_future_one_does_not(age, fresh):
    signal = _signal()
    early = [(_bar(5, "100.5", "101", "100.8"), None)]
    options = at(15, 40)
    result = revalidate_setup(signal, early, equity_cutoff=at(15), spot="101.2", options_cutoff=options,
                              spot_time=options - timedelta(seconds=age))
    assert result.valid is fresh and result.document["spot_fresh"] is fresh
    assert result.document["spot_age_s"] == age
    if not fresh:
        assert result.reasons == (REASON_INSUFFICIENT_HISTORY,) and FLAG_SPOT_STALE in result.flags
    # A spot without a market time is not fresh either.
    timeless = revalidate_setup(signal, early, equity_cutoff=at(15), spot="101.2", options_cutoff=options)
    assert timeless.reasons == (REASON_INSUFFICIENT_HISTORY,) and FLAG_SPOT_STALE in timeless.flags
    assert timeless.document["spot_age_s"] is None and timeless.document["spot_market_time"] is None


def test_complete_bars_need_no_spot_and_a_breach_is_never_masked_by_insufficient_history():
    signal = _signal()
    full = [(_bar(minutes, "100.5", "101", "100.8"), None) for minutes in (5, 10, 15)]
    result = revalidate_setup(signal, full, equity_cutoff=at(15), spot=None, options_cutoff=at(15, 40))
    assert result.valid and result.flags == (FLAG_SPOT_UNAVAILABLE,)
    touched = revalidate_setup(signal, [(_bar(5, "99.9", "101", "100.2"), None)], equity_cutoff=at(15), spot=None,
                               options_cutoff=at(15, 40))
    assert touched.reasons == (REASON_STOP_TOUCHED,)  # a breach, not "insufficient"


def test_the_thresholds_are_the_windows_own():
    from realtime.advanced_options_underlying_snapshot import MAXIMUM_PRICE_AGE_SECONDS

    assert rv.SPOT_MAX_AGE_SECONDS == MAXIMUM_PRICE_AGE_SECONDS == 300  # the snapshot binding's own price age
    assert rv.LOADED_5M_BARS == EXTENDED_5M_BARS == 9  # the window's 5m load per underlying


def test_missing_is_judged_within_the_45_minute_load_and_stale_needs_the_bar_at_the_equity_cutoff():
    signal = _signal()
    # Two hours after the signal: the window holds the latest 9 bars; all 9 present = complete (no fresh spot needed).
    loaded = [(_bar(minutes, "100.5", "101", "100.8"), None) for minutes in range(80, 125, 5)]
    result = revalidate_setup(signal, loaded, equity_cutoff=at(120), spot=None, options_cutoff=at(120, 40))
    assert result.valid and result.document["expected_bars"] == 24 and result.document["expected_in_load"] == 9
    assert result.document["later_bars_in_load"] == 9 and FLAG_BARS_MISSING in result.flags  # v1's uncapped flag
    stale = revalidate_setup(signal, loaded[:-1], equity_cutoff=at(120), spot=None, options_cutoff=at(120, 40))
    assert stale.reasons == (REASON_INSUFFICIENT_HISTORY,) and FLAG_BARS_STALE in stale.flags


# --- (b) the first breach persists for the session ---------------------------------------------------------------------

def test_13_2_repro_spot_only_breach_then_recovery_stays_invalid_for_the_session():
    """The review's second pure call: a spot-only breach followed by a recovery before the next bar. v1: INVALID then
    VALID for the same signal; v2: INVALID, then INVALIDATED_EARLIER until the session ends."""
    signal = _signal()
    bars = [_bar(5, "100.5", "101", "100.8"), _bar(10, "100.6", "101.2", "101.0")]
    breach = check(signal, bars, equity=at(10), options=at(10, 40), spot="99.95", spot_time=at(10, 30))
    assert breach.reasons == (REASON_STOP_THROUGH_AT_CUTOFF,)
    assert breach.document["first_invalid"] == {"cutoff": at(10, 40).isoformat(),
                                                "reasons": [REASON_STOP_THROUGH_AT_CUTOFF]}
    # The stateless rule at the next window (same bars, spot back above the stop) would say VALID ...
    stateless = revalidate_setup(signal, [(bar, None) for bar in bars], equity_cutoff=at(10), spot="101.1",
                                 options_cutoff=at(13, 40), spot_time=at(13, 30))
    assert stateless.valid
    # ... the window's check keeps the first breach: before the next bar, and after it.
    recovered = check(signal, bars, equity=at(10), options=at(13, 40), spot="101.1", spot_time=at(13, 30))
    assert not recovered.valid and recovered.reasons == (REASON_INVALIDATED_EARLIER,)
    assert recovered.document["valid"] is False and recovered.document["reasons"] == [REASON_INVALIDATED_EARLIER]
    assert recovered.document["first_invalid"]["cutoff"] == at(10, 40).isoformat()
    later = check(signal, [*bars, _bar(15, "100.9", "101.5", "101.4")], equity=at(15), options=at(15, 40),
                  spot="101.4", spot_time=at(15, 30))
    assert later.reasons == (REASON_INVALIDATED_EARLIER,)
    # Re-entry needs a new signal id.
    fresh = check(_signal(sid="sig-b", market_time=at(10)), [_bar(15, "100.9", "101.5", "101.4")], equity=at(15),
                  options=at(15, 40), spot="101.4", spot_time=at(15, 30))
    assert fresh.valid


def test_the_three_assemblies_of_a_window_agree_and_an_earlier_cutoff_is_not_rewritten():
    signal = _signal()
    bars = [_bar(5, "100.5", "101", "100.8"), _bar(10, "100.6", "101.2", "101.0")]
    early = check(signal, bars[:1], equity=at(5), options=at(5, 40), spot="100.9", spot_time=at(5, 30))
    runs = [check(signal, bars, equity=at(10), options=at(10, 40), spot="99.95", spot_time=at(10, 30))
            for _assembly in range(3)]
    assert early.valid and len({(row.valid, row.reasons, tuple(row.flags)) for row in runs}) == 1
    # A re-run of the earlier window (before the breach) is decided as it was.
    again = check(signal, bars[:1], equity=at(5), options=at(5, 40), spot="100.9", spot_time=at(5, 30))
    assert again.valid and "first_invalid" not in again.document


def test_a_bar_touch_stays_known_after_its_bar_leaves_the_45_minute_load():
    signal = _signal()
    touch = _bar(5, "99.9", "101", "100.6")
    assert check(signal, [touch], equity=at(5), options=at(5, 40), spot="100.7",
                 spot_time=at(5, 30)).reasons == (REASON_STOP_TOUCHED,)
    window = [_bar(minutes, "100.5", "101.5", "101.0") for minutes in range(20, 65, 5)]  # the load an hour later
    later = check(signal, window, equity=at(60), options=at(60, 40), spot="101.0", spot_time=at(60, 30))
    assert later.reasons == (REASON_INVALIDATED_EARLIER,)
    assert later.document["first_invalid"]["reasons"] == [REASON_STOP_TOUCHED]


def test_restart_loses_the_memory_and_the_line_shows_when_it_began():
    """The limitation: the memory lives in the window process. A new process (deploy, crash, container restart) starts
    empty: the recovered spot-only breach is VALID again, and `since` / `process_started_at` show the restart."""
    signal = _signal()
    bars = [_bar(5, "100.5", "101", "100.8"), _bar(10, "100.6", "101.2", "101.0")]
    clock = iter([at(0), at(10, 41), at(12), at(13, 41)])
    before = FirstInvalidMemo(clock=lambda: next(clock))
    assert check(signal, bars, equity=at(10), options=at(10, 40), spot="99.95", spot_time=at(10, 30),
                 memo=before).reasons == (REASON_STOP_THROUGH_AT_CUTOFF,)
    assert before.state()["since"] == at(10, 41).isoformat() and before.state()["entries"] == 1
    after = FirstInvalidMemo(clock=lambda: next(clock))  # the restarted process
    result = check(signal, bars, equity=at(10), options=at(13, 40), spot="101.1", spot_time=at(13, 30), memo=after)
    assert result.valid  # the breach before the restart is no longer known
    state = after.state()
    assert state["process_started_at"] == at(12).isoformat() and state["since"] == at(13, 41).isoformat()
    assert state["entries"] == 0 and state["scope"] == "PER_PROCESS"
    assert "lost_on" in rv.OS_SETUP_REVALIDATION_POLICY_DOCUMENT["first_invalidation"]


def test_the_memory_is_bounded_and_cleared_at_a_session_change():
    memo = FirstInvalidMemo(bound=2)
    bars = [_bar(5, "100.5", "101", "100.8")]
    for sid in ("s1", "s2", "s3"):
        result = check(_signal(sid=sid), bars, equity=at(5), options=at(5, 40), spot="99.9", spot_time=at(5, 30),
                       memo=memo)
        assert result.reasons == (REASON_STOP_THROUGH_AT_CUTOFF,)
    assert FLAG_MEMO_FULL in result.flags and "first_invalid" not in result.document
    assert memo.state()["entries"] == 2 and memo.state()["full_skips"] == 1
    # The one it could not keep is decided by its own observations later (recorded as MEMO_FULL at the breach).
    assert check(_signal(sid="s3"), bars, equity=at(5), options=at(8, 40), spot="101", spot_time=at(8, 30),
                 memo=memo).valid
    # A new session clears it.
    next_day = SimpleNamespace(**{**vars(_signal(sid="s1")), "session_date": date(2026, 11, 17)})
    memo.apply(date(2026, 11, 17), "s1", at(1440), revalidate_setup(next_day, [], equity_cutoff=at(1440), spot=None))
    assert memo.state()["session"] == "2026-11-17" and memo.state()["entries"] == 0


# --- (c) the spot's time and age ---------------------------------------------------------------------------------------

def test_spot_times_come_from_the_rolling_state_tick_the_spot_comes_from():
    snapshot = SimpleNamespace(ticker="nvda", evidence=SimpleNamespace(price=Decimal("101.2"), market_time=at(10, 5)),
                               trade=None, quote=None)
    trade = SimpleNamespace(ticker="AAPL", evidence=None, trade=SimpleNamespace(price=Decimal("230"), event_at=at(9)),
                            quote=SimpleNamespace(event_at=at(9, 30)))
    quote = SimpleNamespace(ticker="AMD", evidence=None, trade=None, quote=SimpleNamespace(event_at=at(8)))
    nothing = SimpleNamespace(ticker="MU", evidence=None, trade=None, quote=None)
    times = spot_times_from_rolling_state(SimpleNamespace(underlying_ticks=(snapshot, trade, quote, nothing)))
    assert times == {"NVDA": at(10, 5), "AAPL": at(9), "AMD": at(8)}
    assert spot_times_from_rolling_state(None) == {} and spot_times_from_rolling_state(SimpleNamespace()) == {}


def test_the_window_line_carries_the_memory_state():
    signal = _signal()
    check(signal, [_bar(5, "100.5", "101", "100.8")], equity=at(5), options=at(5, 40), spot="99.9",
          spot_time=at(5, 30))
    outcome = SimpleNamespace(setup={"valid": False, "reasons": [REASON_STOP_THROUGH_AT_CUTOFF], "flags": []})
    block = setup_window_counts([outcome], "RECORD")
    assert block["policy"] == "os_setup_revalidation_v2" and block["memo"]["entries"] == 1
    assert block["memo"]["session"] == str(SESSION) and block["memo"]["bound"] == 5000


# --- the loader ---------------------------------------------------------------------------------------------------------

def test_the_loader_records_the_spot_time_and_keeps_a_spot_only_breach_invalid_at_the_next_window(monkeypatch):
    """ON: a spot through the stop at one window, back above it at the next: the next window gives the signal no
    expression (INVALIDATED_EARLIER), where v1 confirmed it again."""
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False, spot="99.95")
    spot_at = plan.cutoff - timedelta(seconds=20)
    monkeypatch.setattr(rv, "spot_times_from_rolling_state", lambda rolling: {sig.underlyer.upper(): spot_at})
    (first, _), _ = apply(OSParticipationMode.ON, "ON")
    assert first.invocations[0].outcome.reasons == (REASON_STOP_THROUGH_AT_CUTOFF,)
    setup = first.record.outcomes[0].setup
    assert setup["spot_market_time"] == spot_at.isoformat() and setup["spot_age_s"] == 20.0 and setup["spot_fresh"]
    _lines, window = os_participation_documents(first.record, {})
    assert window["setup"]["memo"]["entries"] == 1
    # The next window: the same signal and plan, the spot back above the stop, the options cutoff 5 minutes later.
    import realtime.advanced_options_native_loader as loader

    original = loader._os_participation_inputs

    def recovered_inputs(cursor, plan, captured):
        signals, prints, vertical, bars = original(cursor, plan, captured)
        return signals, prints, SimpleNamespace(**{**vars(vertical), "spots": {sig.underlyer: Decimal("101.0")}}), bars

    monkeypatch.setattr(loader, "_os_participation_inputs", recovered_inputs)
    plan.cutoff = plan.cutoff + timedelta(minutes=5)
    (recovered, _), _ = apply(OSParticipationMode.ON, "ON")
    (v2,) = recovered.invocations
    assert v2.outcome.confirmed_contract is None and v2.package is None
    assert v2.outcome.reasons == (REASON_INVALIDATED_EARLIER,)
    assert recovered.record.outcomes[0].setup["first_invalid"]["reasons"] == [REASON_STOP_THROUGH_AT_CUTOFF]
    FIRST_INVALID_MEMO.clear()  # what v1 (and a restarted process) would do: the setup is VALID again
    (again, _), _ = apply(OSParticipationMode.ON, "ON")
    assert again.record.outcomes[0].setup["valid"] is True
    assert REASON_INVALIDATED_EARLIER not in again.invocations[0].outcome.reasons


def test_no_new_database_statement_in_any_mode(monkeypatch):
    """The budget's first rule: the check reads nothing of its own (bars and spot are the window's)."""
    import realtime.advanced_options_native_loader as loader
    from test_os_participation import _Cursor, _lanes

    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False, spot="99.95")
    _invocation, lanes = _lanes()
    statements = {}
    for mode in (None, "OFF", "RECORD", "ON"):
        if mode is None:
            monkeypatch.delenv(rv.OS_SETUP_REVALIDATION_SETTING, raising=False)
        else:
            monkeypatch.setenv(rv.OS_SETUP_REVALIDATION_SETTING, mode)
        cursor = _Cursor()
        loader._apply_os_participation(cursor, plan, OSParticipationMode.ON, lanes, {})
        statements[mode] = cursor.statements
    assert statements[None] == statements["OFF"] == statements["RECORD"] == statements["ON"]


def test_off_computes_no_spot_time(monkeypatch):
    def forbidden(_rolling):
        raise AssertionError("OFF must not compute spot times")

    monkeypatch.setattr(rv, "spot_times_from_rolling_state", forbidden)
    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False)
    (unset, unset_id), _ = apply(OSParticipationMode.ON)
    (off, off_id), _ = apply(OSParticipationMode.ON, "OFF")
    assert unset == off and unset_id == off_id and unset.invocations[0].outcome.setup is None
    assert FIRST_INVALID_MEMO.state()["entries"] == 0 and FIRST_INVALID_MEMO.state()["session"] is None
