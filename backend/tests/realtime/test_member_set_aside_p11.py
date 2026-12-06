"""P1-1 (fix session Nov 28 2026): one quiet Options name no longer holds every name.

(a) REALTIME_V3_OPEN_SET_ASIDE on the lifecycle: short retries for NO_USABLE_CONTRACTS after the open, a name still
without usable contracts at open + N min set aside for the day, dependent rows woken on completion (Nov 27: DELL held
the Options session to 14:44:46).
(b) REALTIME_V3_WINDOW_SET_ASIDE on the window: a name refused as not aligned alone, at the barrier, for the short wait
is UNAVAILABLE for that window and the others complete (Nov 27: BAC E:16:55, WMT E:17:25 / 17:40 / 17:45 lost).
OFF is today in both; RECORD only prints; R106 (REALTIME_V3_UNDERLYING_DEGRADE) is never turned on by either.
"""
from __future__ import annotations

import inspect
import json
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from realtime import advanced_options_member_set_aside as aside
from realtime import advanced_options_underlying_degrade as degrade
from realtime.advanced_options_member_set_aside import (
    MEMBER_RECOVERED,
    MEMBER_SET_ASIDE,
    NOT_ALIGNED,
    OPEN_SET_ASIDE_MINUTES_SETTING,
    OPEN_SET_ASIDE_SETTING,
    PRICE_SKEW,
    WINDOW_SET_ASIDE_EVENT,
    WINDOW_SET_ASIDE_SETTING,
    WINDOW_SET_ASIDE_WAIT_SETTING,
    begin_window_attempt,
    not_aligned_names,
    observe_window_block,
    open_set_aside_cursor,
    open_set_aside_minutes,
    open_set_aside_mode,
    open_short_retry_at,
    report_window_set_aside,
    wake_dependents_cursor,
    window_set_aside_mode,
    window_set_aside_tickers,
    window_set_aside_wait_seconds,
)
from realtime.advanced_options_rolling_producer import (
    OPTION_EVENT_UNDERLYING_NOT_ALIGNED,
    AdvancedOptionsRollingPreflightBlocked,
    _result,
)
from realtime.advanced_options_rolling_state import OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT
from realtime.advanced_options_underlying_degrade import (
    OPTION_UNDERLYING_UNAVAILABLE,
    UNDERLYING_DEGRADE_SETTING,
    report_window_degraded,
    window_unavailable_underlyers,
)
from realtime.advanced_options_underlying_snapshot import (
    ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT,
    UnderlyingSnapshotBinding,
    UnderlyingSnapshotPrice,
    UnderlyingSnapshotTick,
)
from tests.realtime import test_advanced_options_rolling_producer as producer
from tests.realtime.test_underlying_degrade_r106_window import (
    _amzn_out,
    _assemble,
    _mark_fixture,
    _marks,
    _run,
    _spoil_name,
)

UTC = timezone.utc
SESSION = date(2026, 11, 27)
OPEN = datetime(2026, 11, 27, 14, 30, tzinfo=UTC)  # XNYS open, Thanksgiving Friday (early close 18:00)
SETTINGS = (OPEN_SET_ASIDE_SETTING, OPEN_SET_ASIDE_MINUTES_SETTING, WINDOW_SET_ASIDE_SETTING,
            WINDOW_SET_ASIDE_WAIT_SETTING, UNDERLYING_DEGRADE_SETTING)
BARRIER = {
    "INGRESS": {"status": "COMPLETE", "raw_end_offset": 100},
    "MARKET_STATE": {"status": "COMPLETE", "normalized_end_offset": 90},
    "FLOW": {"status": "COMPLETE", "checkpoint_end_offset": 90},
}


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in SETTINGS:
        monkeypatch.delenv(name, raising=False)

    def reset():
        for store in (aside._FIRST_SEEN, aside._DECIDED, aside._OPEN_RECORDED, degrade._WINDOW_UNAVAILABLE):
            store.clear()
        aside._RECORDED.clear()
        aside._LAST_ASIDE.clear()
        aside._CURRENT[0] = None

    reset()
    yield
    reset()


def _lines(text, marker):
    found = []
    for line in text.splitlines():
        start = line.find("{")
        if start >= 0 and marker in line:
            found.append(json.loads(line[start:]))
    return found


def _faults(text):
    return [json.loads(line[len("FAULT "):]) for line in text.splitlines() if line.startswith("FAULT {")]


class _Calendar:
    def session_open(self, _session_date):
        return OPEN


# --- the switches -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("reader,setting", ((open_set_aside_mode, OPEN_SET_ASIDE_SETTING),
                                            (window_set_aside_mode, WINDOW_SET_ASIDE_SETTING)))
@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                           (" ON ", "ON")))
def test_switch_values(reader, setting, raw, mode):
    assert reader({} if raw is None else {setting: raw}) == mode


@pytest.mark.parametrize("reader,setting", ((open_set_aside_mode, OPEN_SET_ASIDE_SETTING),
                                            (window_set_aside_mode, WINDOW_SET_ASIDE_SETTING)))
@pytest.mark.parametrize("raw", ("YES", "1", "TRUE", "RECORDED"))
def test_switch_refuses_anything_else(reader, setting, raw):
    with pytest.raises(ValueError, match=setting):
        reader({setting: raw})


def test_the_numbers_have_defaults_and_ranges():
    assert open_set_aside_minutes({}) == 5 and window_set_aside_wait_seconds({}) == 30
    assert open_set_aside_minutes({OPEN_SET_ASIDE_MINUTES_SETTING: " 3 "}) == 3
    assert window_set_aside_wait_seconds({WINDOW_SET_ASIDE_WAIT_SETTING: "0"}) == 0
    for bad in ("1", "31", "x", "2.5"):
        with pytest.raises(ValueError, match=OPEN_SET_ASIDE_MINUTES_SETTING):
            open_set_aside_minutes({OPEN_SET_ASIDE_MINUTES_SETTING: bad})
    for bad in ("-1", "241", "soon"):
        with pytest.raises(ValueError, match=WINDOW_SET_ASIDE_WAIT_SETTING):
            window_set_aside_wait_seconds({WINDOW_SET_ASIDE_WAIT_SETTING: bad})


def test_the_window_service_checks_its_switch_at_start(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    for setting, bad in ((WINDOW_SET_ASIDE_SETTING, "YES"), (WINDOW_SET_ASIDE_WAIT_SETTING, "999")):
        monkeypatch.setenv(setting, bad)
        with pytest.raises(ValueError, match=setting):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
        monkeypatch.delenv(setting)
    for good in ("OFF", "RECORD", "ON"):
        monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, good)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_lifecycle_service_checks_its_switch_before_the_provider():
    from scripts import run_advanced_options_v3_lifecycle as cli

    source = inspect.getsource(cli.main)
    assert "validate_open_set_aside_settings()" in source
    assert source.index("validate_open_set_aside_settings()") < source.index("PostgresAutomaticOptionsPreparationExecutor(")


# --- (a) short retry -----------------------------------------------------------------------------------------------------

DEFAULT_RETRY = OPEN + timedelta(minutes=6, seconds=41)  # Nov 27: attempt 145 -> the 300 s cap
DELL = "NO_USABLE_CONTRACTS:DELL:rows=400:NON_POSITIVE_ASK=400"


def _short(requested, *, reason=DELL, stage="CATALOG_QUOTE", default=DEFAULT_RETRY):
    return open_short_retry_at(ticker="DELL", stage=stage, reason=reason, requested_at=requested, session_date=SESSION,
                               default_retry_at=default, calendar=_Calendar())


def test_short_retry_off_keeps_today(capsys):
    assert _short(OPEN + timedelta(seconds=101)) == DEFAULT_RETRY
    assert capsys.readouterr().out == ""


def test_short_retry_on_retries_30_s_later_until_the_set_aside_time(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    requested = OPEN + timedelta(seconds=101, microseconds=627743)  # 14:31:41.6, the Nov 27 DELL answer
    assert _short(requested) == requested + timedelta(seconds=30)
    assert _short(OPEN + timedelta(seconds=20)) == OPEN + timedelta(seconds=90)  # never before the open floor
    assert _short(OPEN + timedelta(minutes=5)) == DEFAULT_RETRY  # from the set-aside time on: today's schedule
    assert _short(OPEN - timedelta(minutes=1)) == DEFAULT_RETRY  # before the open: today's schedule
    assert _short(requested, reason="HTTP_503") == DEFAULT_RETRY  # only a no-usable-contracts answer
    assert _short(requested, stage="CAPACITY_SHARDS") == DEFAULT_RETRY
    assert _short(requested, default=requested + timedelta(seconds=10)) == requested + timedelta(seconds=10)
    line = _lines(capsys.readouterr().out, "OPEN_SHORT_RETRY")[0]
    assert line["action"] == "SHORT_RETRY" and line["ticker"] == "DELL" and line["reason"] == DELL


def test_short_retry_record_prints_and_keeps_today(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "RECORD")
    requested = OPEN + timedelta(seconds=101)
    assert _short(requested) == DEFAULT_RETRY
    line = _lines(capsys.readouterr().out, "OPEN_SHORT_RETRY")[0]
    assert line["action"] == "WOULD_SHORT_RETRY" and line["retry_at"] == (requested + timedelta(seconds=30)).isoformat()


# --- (a) the set-aside and the wake on a scripted cursor ------------------------------------------------------------------


class _Cursor:
    """Answers each statement from `answers` (substring -> rows) and keeps every statement it ran."""

    def __init__(self, answers=(), rowcount=0):
        self.answers = list(answers)
        self.executed = []
        self.rowcount = rowcount
        self._rows = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        self._rows = []
        for marker, rows in self.answers:
            if marker in sql:
                self._rows = list(rows)
                break

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


NAMES = tuple(sorted(("AAPL", "AMD", "DELL", "SPY", "QQQ", "WMT", "MU", "BAC", "NOW", "NVDA", "TSLA", "META", "MSFT",
                      "GOOGL", "AMZN", "AVGO", "COIN", "CRM", "IWM", "LLY", "MSTR", "NFLX", "PLTR", "SNOW", "APP")))


def _set_aside(cursor, checked):
    return open_set_aside_cursor(cursor, revision_id="rev", session_date=SESSION, underlyings=NAMES,
                                 checked_at=checked, calendar=_Calendar())


def test_off_reads_nothing():
    cursor = _Cursor()
    assert _set_aside(cursor, OPEN + timedelta(minutes=9)) == ()
    assert wake_dependents_cursor(cursor, revision_id="rev", stage="CATALOG_QUOTE", completed_at=OPEN) == 0
    assert cursor.executed == []


def test_on_before_the_set_aside_time_keeps_only_earlier_set_asides(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _Cursor([("status='BLOCKED' AND blocked_reason LIKE", [])])
    assert _set_aside(cursor, OPEN + timedelta(minutes=4, seconds=59)) == ()
    assert len(cursor.executed) == 1


def _dell_cursor(activated=None, candidates=(("DELL", DELL),), sticky=()):
    return _Cursor([
        ("status='BLOCKED' AND blocked_reason LIKE", [(name,) for name in sticky]),
        ("activated_session_binding_id FROM", [(activated,)]),
        ("status='RETRY' AND retry_reason LIKE", list(candidates)),
        ("RETURNING work.ticker", [(name,) for name, _reason in candidates]),
    ], rowcount=24)


def test_on_sets_the_name_aside_at_open_plus_n_and_wakes_the_allocation(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    # r207 iso2: the r206 statements exactly (the kill switch); with it unset (c) adds its two reads
    # (tests/realtime/test_open_set_aside_stuck_stage_dec4.py).
    monkeypatch.setenv("REALTIME_V3_REFERENCE_SET_ASIDE", "OFF")
    checked = OPEN + timedelta(minutes=5, seconds=1)
    cursor = _dell_cursor()
    assert _set_aside(cursor, checked) == ("DELL",)
    statements = [sql for sql, _params in cursor.executed]
    update = next(params for sql, params in cursor.executed if "SET status='BLOCKED'" in sql)
    assert update[2] == ["DELL"] and update[3] == ["MEMBER_SET_ASIDE:" + DELL]
    wake = next(params for sql, params in cursor.executed if "SET next_retry_at=%s" in sql)
    assert wake == (checked, "rev", "CATALOG_QUOTE evidence is unavailable", checked)
    assert len(statements) == 5
    captured = capsys.readouterr()
    line = _lines(captured.out, "OPTIONS_OPEN_SET_ASIDE")[0]
    assert line["action"] == "SET_ASIDE" and line["set_aside"] == ["DELL"] and line["cap"] == 2
    fault = _faults(captured.err)[0]
    assert fault["kind"] == MEMBER_SET_ASIDE and fault["severity"] == "DEGRADED" and fault["context"]["ticker"] == "DELL"


def test_record_names_the_name_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "RECORD")
    cursor = _dell_cursor()
    for _pass in range(3):
        assert _set_aside(cursor, OPEN + timedelta(minutes=6)) == ()
    assert not any(sql.lstrip().startswith("UPDATE") for sql, _params in cursor.executed)
    lines = _lines(capsys.readouterr().out, "OPTIONS_OPEN_SET_ASIDE")
    assert len(lines) == 1 and lines[0]["action"] == "WOULD_SET_ASIDE" and lines[0]["names"] == {"DELL": DELL}


def test_record_keeps_a_name_an_earlier_on_set_aside(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "RECORD")
    assert _set_aside(_dell_cursor(candidates=(), sticky=("DELL",)), OPEN + timedelta(minutes=6)) == ("DELL",)


def test_above_the_cap_waits_as_today(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    three = (("DELL", DELL), ("MU", DELL.replace("DELL", "MU")), ("WMT", DELL.replace("DELL", "WMT")))
    cursor = _dell_cursor(candidates=three)
    assert _set_aside(cursor, OPEN + timedelta(minutes=6)) == ()
    assert not any(sql.lstrip().startswith("UPDATE") for sql, _params in cursor.executed)
    assert _lines(capsys.readouterr().out, "OPTIONS_OPEN_SET_ASIDE")[0]["action"] == "ABOVE_CAP_WAIT"


def test_after_activation_nothing_new_is_set_aside(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _dell_cursor(activated="binding")
    assert _set_aside(cursor, OPEN + timedelta(minutes=6)) == ()
    assert not any(sql.lstrip().startswith("UPDATE") for sql, _params in cursor.executed)


def test_wake_on_updates_the_waiting_rows_and_record_only_counts(monkeypatch):
    completed = OPEN + timedelta(minutes=6, seconds=43)
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _Cursor(rowcount=1)
    assert wake_dependents_cursor(cursor, revision_id="rev", stage="CATALOG_QUOTE", completed_at=completed) == 1
    ((sql, params),) = cursor.executed
    assert sql.startswith("UPDATE") and params == (completed, "rev", "CATALOG_QUOTE evidence is unavailable", completed)
    assert wake_dependents_cursor(cursor, revision_id="rev", stage="HISTORY", completed_at=completed) == 0
    assert len(cursor.executed) == 1  # only the catalog and the allocation stages have waiters
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "RECORD")
    counting = _Cursor([("SELECT count(*)", [(23,)])])
    assert wake_dependents_cursor(counting, revision_id="rev", stage="CAPACITY_SHARDS", completed_at=completed) == 0
    assert counting.executed[0][0].startswith("SELECT") and len(counting.executed) == 1


def test_the_lifecycle_calls_the_hooks():
    from realtime import advanced_options_lifecycle as lifecycle

    reconcile = inspect.getsource(lifecycle.reconcile_advanced_options_lifecycle_cursor)
    assert reconcile.index("open_set_aside_cursor(") < reconcile.index("missing_equity = ()")
    finish = inspect.getsource(lifecycle._finish_claimed_preparation)
    assert "open_short_retry_at(" in finish
    # the wake runs after the SERIALIZABLE completion committed, in its own transaction (never inside it)
    assert finish.index("complete_advanced_options_preparation_cursor(") < finish.index(
        "wake_dependents_after_completion(")
    assert "wake_dependents" not in inspect.getsource(lifecycle.complete_advanced_options_preparation_cursor)


class _WakeProvider:
    def __init__(self, fail=False):
        self.opened = 0
        self.cursor = _Cursor(rowcount=3)
        self.fail = fail

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        self.opened += 1
        if self.fail:
            raise RuntimeError("database gone")
        yield SimpleNamespace(cursor=self.cursor)


def test_wake_after_completion_opens_nothing_when_off_and_never_raises(monkeypatch, capsys):
    from realtime.advanced_options_member_set_aside import wake_dependents_after_completion

    provider = _WakeProvider()
    assert wake_dependents_after_completion(provider, revision_id="rev", stage="CATALOG_QUOTE", completed_at=OPEN) == 0
    assert provider.opened == 0
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    assert wake_dependents_after_completion(provider, revision_id="rev", stage="HISTORY", completed_at=OPEN) == 0
    assert provider.opened == 0
    assert wake_dependents_after_completion(provider, revision_id="rev", stage="CAPACITY_SHARDS", completed_at=OPEN) == 3
    assert provider.opened == 1 and provider.cursor.executed[0][0].startswith("UPDATE")
    failing = _WakeProvider(fail=True)
    assert wake_dependents_after_completion(failing, revision_id="rev", stage="CATALOG_QUOTE", completed_at=OPEN) == 0
    assert _lines(capsys.readouterr().out, "WAKE_FAILED")[0]["error"] == "RuntimeError"


# --- (b) the rolling check ------------------------------------------------------------------------------------------------


def _snapshot_plan_n(names):
    """`_snapshot_plan` of the R106 window test with any number of names (4 contracts each)."""
    original = producer._plan()
    control = original.control_plane
    binding = UnderlyingSnapshotBinding(
        selection_sha256="a" * 64, source_snapshot_sha256="b" * 64,
        reviewed_at=original.known_at - timedelta(seconds=1), valid_until=original.known_at + timedelta(minutes=4),
        prices=tuple(
            UnderlyingSnapshotPrice(
                ticker=name, session_date=control.session_date, price=Decimal("500") + index,
                market_time=original.known_at - timedelta(seconds=2 + index % 7), timeframe="REAL-TIME",
                selected_contract_ticker=f"O:{name}261021C00500000", selected_contract_source_sha256="8" * 64,
                underlying_payload_sha256="c" * 64,
            )
            for index, name in enumerate(names)
        ),
    )
    plan = producer.replace(original, equity_live_head_binding=binding, market_state_committed_offset=10)
    at = original.known_at - timedelta(milliseconds=100)
    rows, contracts, equities = [], [], []
    for index, name in enumerate(names):
        security_id = f"security-{name}"
        equities.append({"instrument_id": 800_000 + index, "security_id": security_id, "ticker": name})
        for position in range(4):
            instrument_id = 600_000 + index * 100 + position
            contracts.append({"instrument_id": instrument_id, "underlying_security_id": security_id})
            for kind in ("Q", "T"):
                rows.append(producer._head(kind, instrument_id, plan.source_flow.journal_generation,
                                           plan.source_flow.stream_session_ids[0], at))
    return plan, tuple(rows), tuple(contracts), tuple(equities), binding


WINDOW_NAMES = tuple(f"X{chr(65 + index)}" for index in range(23)) + ("WMT", "ZZZ")


def _quiet(rows, contracts, name, seconds):
    """`name`'s option book quiet: every head of its contracts `seconds` before the cutoff (prices stay fresh)."""
    own = {row["instrument_id"] for row in contracts if row["underlying_security_id"] == f"security-{name}"}
    return tuple({**row, "event_at": row["event_at"] - timedelta(seconds=seconds)} if row["instrument_id"] in own
                 else row for row in rows)


def _wmt_window(seconds=354):
    plan, rows, contracts, equities, binding = _snapshot_plan_n(WINDOW_NAMES)
    return plan, _quiet(rows, contracts, "WMT", seconds), rows, contracts, equities


def _blocked_error(plan, rows, contracts, equities):
    state, evidence, diagnostics, degraded = _run(rows, plan, contracts, equities)
    assert state is None and degraded == []
    return evidence, diagnostics, AdvancedOptionsRollingPreflightBlocked(_result(plan, evidence, None, diagnostics))


def _decide(monkeypatch, plan, rows, contracts, equities, *, key="w-1725"):
    """The loop's two looks at the blocked window: the first starts the wait, the second (wait 0) decides."""
    monkeypatch.setenv(WINDOW_SET_ASIDE_WAIT_SETTING, "0")
    _evidence, _diagnostics, error = _blocked_error(plan, rows, contracts, equities)
    document = observe_window_block(key, error, BARRIER, clock=lambda: 100.0)
    begin_window_attempt(key)
    return document, error


@pytest.mark.parametrize("mode", (None, "RECORD"))
def test_off_and_record_block_as_today_with_the_same_evidence(monkeypatch, mode):
    plan, rows, _fresh, contracts, equities = _wmt_window()
    unset_evidence, unset_names, unset_error = _blocked_error(plan, rows, contracts, equities)
    if mode:
        monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, mode)
    evidence, names, error = _blocked_error(plan, rows, contracts, equities)
    assert evidence == unset_evidence and error.result.preflight_sha256 == unset_error.result.preflight_sha256
    assert error.result.reason_codes == (OPTION_EVENT_UNDERLYING_NOT_ALIGNED,)
    assert [ticker for ticker, _items in names.not_aligned] == ["WMT"]
    assert unset_names.set_aside_preview is None
    assert names.set_aside_preview is (True if mode == "RECORD" else None)


def test_on_without_a_decision_blocks_as_today(monkeypatch):
    plan, rows, _fresh, contracts, equities = _wmt_window()
    unset_evidence, _names, _error = _blocked_error(plan, rows, contracts, equities)
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    evidence, _names, _error = _blocked_error(plan, rows, contracts, equities)
    assert evidence == unset_evidence


def test_on_sets_the_quiet_name_aside_and_the_others_keep_their_ticks(monkeypatch, capsys):
    plan, rows, fresh_rows, contracts, equities = _wmt_window()
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    document, _error = _decide(monkeypatch, plan, rows, contracts, equities)
    assert document["action"] == "SET_ASIDE" and list(document["names"]) == ["WMT"]
    assert window_set_aside_tickers(plan) == ("WMT",)

    state, evidence, _names, degraded = _run(rows, plan, contracts, equities)
    assert state is not None
    assert degraded == [("WMT", 4, 4, ((OPTION_EVENT_UNDERLYING_NOT_ALIGNED, 4), (PRICE_SKEW, 4)))]
    row = next(row for row in evidence if row.member_kind == "DEGRADED_UNDERLYING")
    assert row.member_key == "WMT" and OPTION_UNDERLYING_UNAVAILABLE in row.reason_codes
    assert evidence[-1].member_kind == "MARKET_STATE_HEADS" and evidence[-1].reason_codes == ()
    ticks = {tick.ticker: tick for tick in state[0]}
    assert ticks["WMT"].option_market_time == plan.equity_live_head_binding.price_for("WMT").market_time
    # parity: every other name's tick is the one the same window gives when WMT's book is not quiet
    clean_state, _e, _n, clean_degraded = _run(fresh_rows, plan, contracts, equities)
    clean = {tick.ticker: tick for tick in clean_state[0]}
    assert clean_degraded == [] and set(clean) == set(ticks)
    assert all(ticks[name] == clean[name] for name in WINDOW_NAMES if name != "WMT")
    line = _lines(capsys.readouterr().out, WINDOW_SET_ASIDE_EVENT)[0]
    assert line["names"]["WMT"]["conditions"] == [ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT]


def test_on_reads_the_decision_only_for_its_window_and_cutoff(monkeypatch):
    plan, rows, _fresh, contracts, equities = _wmt_window()
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    _decide(monkeypatch, plan, rows, contracts, equities, key="w-1725")
    begin_window_attempt("w-1730")
    assert window_set_aside_tickers(plan) == ()
    begin_window_attempt("w-1725")
    assert window_set_aside_tickers(SimpleNamespace(known_at=plan.known_at + timedelta(minutes=5))) == ()
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "OFF")
    assert window_set_aside_tickers(plan) == ()


def test_the_wait_and_the_conditions(monkeypatch, capsys):
    plan, rows, _fresh, contracts, equities = _wmt_window()
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    _evidence, _names, error = _blocked_error(plan, rows, contracts, equities)
    clock = iter((10.0, 25.0, 40.5))
    assert observe_window_block("w", error, BARRIER, clock=lambda: next(clock)) is None  # first refusal: wait starts
    assert observe_window_block("w", error, BARRIER, clock=lambda: next(clock)) is None  # 15 s < 30 s
    assert observe_window_block("w", error, BARRIER, clock=lambda: next(clock))["names"]["WMT"]["refused_for_seconds"] == 30.5
    monkeypatch.setenv(WINDOW_SET_ASIDE_WAIT_SETTING, "0")
    assert observe_window_block("x", error, {"MARKET_STATE": {"status": "COMPLETE"}}) is None  # residents not at it
    assert observe_window_block("x", ValueError("other"), BARRIER) is None
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "OFF")
    assert observe_window_block("y", error, BARRIER) is None
    assert len(_lines(capsys.readouterr().out, WINDOW_SET_ASIDE_EVENT)) == 1  # one line per window


def test_a_stale_stock_price_is_not_set_aside(monkeypatch):
    plan, rows, contracts, equities, binding = _snapshot_plan_n(WINDOW_NAMES)
    prices = tuple(replace(price, market_time=plan.known_at - timedelta(seconds=400)) if price.ticker == "WMT"
                   else price for price in binding.prices)
    plan = replace(plan, equity_live_head_binding=replace(
        binding, reviewed_at=plan.known_at - timedelta(seconds=150), prices=tuple(
            replace(price, market_time=plan.known_at - timedelta(seconds=160)) if price.ticker != "WMT" else price
            for price in prices), binding_sha256=""))
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    monkeypatch.setenv(WINDOW_SET_ASIDE_WAIT_SETTING, "0")
    _evidence, _names, error = _blocked_error(plan, rows, contracts, equities)
    assert observe_window_block("w", error, BARRIER) is None


def test_three_quiet_names_are_a_shared_fault(monkeypatch):
    plan, rows, _fresh, contracts, equities = _wmt_window()
    for name in ("XA", "XB"):
        rows = _quiet(rows, contracts, name, 400)
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    monkeypatch.setenv(WINDOW_SET_ASIDE_WAIT_SETTING, "0")
    _evidence, _names, error = _blocked_error(plan, rows, contracts, equities)
    assert observe_window_block("w", error, BARRIER) is None  # 3 > the cap of 2 of 25


def test_r106_stays_off(monkeypatch):
    """REALTIME_V3_WINDOW_SET_ASIDE=ON never sets a name above the excluded-contract limit aside (R106's rule)."""
    plan, rows, contracts, equities, _by_name = _amzn_out()
    state_off, evidence_off, _n, _d = _run(rows, plan, contracts, equities)
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    state_on, evidence_on, _n, degraded = _run(rows, plan, contracts, equities)
    assert state_off is None and state_on is None and degraded == [] and evidence_on == evidence_off
    assert OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT in evidence_on[-1].reason_codes


def test_the_state_names_the_set_aside_name_and_round_trips(monkeypatch):
    from realtime.advanced_options_rolling_repository import decode_advanced_options_rolling_state
    from realtime.contracts import canonical_json

    plan, rows, _fresh, contracts, equities = _wmt_window()
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    _decide(monkeypatch, plan, rows, contracts, equities)
    result = _assemble(monkeypatch, plan, rows, contracts, equities)
    state = result.state
    assert state is not None and not_aligned_names(state) == ("WMT",)
    document = json.loads(canonical_json(state.identity))
    decoded = decode_advanced_options_rolling_state(state_id=state.state_id, state_sha256=state.state_sha256,
                                                    document=document)
    assert decoded.degraded_underlyings == state.degraded_underlyings and not_aligned_names(decoded) == ("WMT",)


# --- (b) the mark check ---------------------------------------------------------------------------------------------------

ASIDE_MEMBER = ("M05", 4, 4, ((NOT_ALIGNED, 4), (PRICE_SKEW, 4)))


def test_marks_give_the_set_aside_name_no_mark_with_r106_off(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch, degraded=(ASIDE_MEMBER,))
    result = _marks(plan, rows)
    underlyer = {row.instrument_id: row.underlyer for row in plan.enrollment.activity_selection.contracts}
    assert result.reason_codes == () and len(result.marks) == 60
    assert "M05" not in {underlyer[mark.instrument_id] for mark in result.marks}
    own = [row for row in result.evidence if underlyer[row.instrument_id] == "M05"]
    assert len(own) == 4 and all(OPTION_UNDERLYING_UNAVAILABLE in row.reason_codes for row in own)
    assert [row[0] for row in result.degraded_underlyings] == ["M05"] and result.degraded_underlyings[0][4] == "NOT_ALIGNED"


def test_marks_still_block_a_name_above_the_limit_with_r106_off(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch, degraded=(ASIDE_MEMBER,))
    rows = _spoil_name(plan, rows, "M00", 3, quality="CROSSED")
    result = _marks(plan, rows)
    assert OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT in result.reason_codes and result.marks == ()


def test_marks_of_a_state_of_today_are_unchanged(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch)
    before = _marks(plan, rows)
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    after = _marks(plan, rows)
    assert (before.preflight_sha256, before.marks_sha256, before.evidence) == (
        after.preflight_sha256, after.marks_sha256, after.evidence)


# --- (b) the window's report, the faults and the Alerts read ----------------------------------------------------------------


def _state(names, aside_names=()):
    return SimpleNamespace(
        underlying_ticks=tuple(SimpleNamespace(ticker=name) for name in names),
        degraded_underlyings=tuple((name, 4, 4, ((NOT_ALIGNED, 4), (PRICE_SKEW, 4))) for name in aside_names),
    )


class _Provider:
    def __init__(self, rows):
        self.rows = rows

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        yield SimpleNamespace(cursor=_Cursor([("blocked_reason LIKE", self.rows)]))


def test_report_names_the_rule_and_the_alerts_read_lists_the_name(monkeypatch, capsys):
    cutoff = datetime(2026, 11, 27, 17, 27, 22, tzinfo=UTC)
    rolling = _state(("AAPL", "WMT"), ("WMT",))
    document = report_window_degraded("w", cutoff, rolling, SimpleNamespace(degraded_underlyings=()), cohort_id="c")
    assert document["members"][0]["rule"] == "NOT_ALIGNED"
    assert window_unavailable_underlyers("c", cutoff) == {
        "WMT": sorted({NOT_ALIGNED, PRICE_SKEW, OPTION_UNDERLYING_UNAVAILABLE})}
    assert OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT not in document["members"][0]["reason_codes"]


def test_report_set_aside_off_and_record_do_nothing(monkeypatch, capsys):
    cutoff = datetime(2026, 11, 27, 17, 27, 22, tzinfo=UTC)
    for mode in (None, "RECORD"):
        if mode:
            monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, mode)
        report_window_set_aside("w", cutoff, _state(("WMT",), ("WMT",)), cohort_id="c",
                                provider=_Provider([("DELL", "MEMBER_SET_ASIDE:" + DELL)]), session_date=SESSION)
    captured = capsys.readouterr()
    assert _faults(captured.err) == [] and window_unavailable_underlyers("c", cutoff) == {}


def test_report_set_aside_on_faults_recovers_and_lists_the_day_name(monkeypatch, capsys):
    monkeypatch.setenv(WINDOW_SET_ASIDE_SETTING, "ON")
    first = datetime(2026, 11, 27, 17, 27, 22, tzinfo=UTC)
    later = first + timedelta(minutes=25)
    names = ("AAPL", "WMT")
    day = _Provider([("DELL", "MEMBER_SET_ASIDE:" + DELL)])
    report_window_set_aside("w1", first, _state(names, ("WMT",)), cohort_id="c", provider=day, session_date=SESSION)
    report_window_set_aside("w2", later, _state(names), cohort_id="c", provider=day, session_date=SESSION)
    faults = _faults(capsys.readouterr().err)
    assert [(fault["kind"], fault["context"].get("ticker") or fault["context"]["names"]) for fault in faults] == [
        (MEMBER_SET_ASIDE, ["WMT"]), (MEMBER_RECOVERED, "WMT")]
    assert window_unavailable_underlyers("c", later) == {"DELL": ["MEMBER_SET_ASIDE_FOR_SESSION", "NO_USABLE_CONTRACTS"]}


def test_the_window_calls_the_hooks_in_order():
    from realtime import advanced_options_p8_roles as roles
    from realtime import advanced_options_p8_window as window

    source = inspect.getsource(roles)
    assert source.index("record_underlying_alignment(window_key, error)") < source.index(
        "observe_window_block(window_key, error, dependencies)") < source.index(
        "record_underlying_degrade(window_key, error)")
    assert source.index("begin_window_attempt(window_key)") < source.index("result = run_v3_serial_window(")
    window_source = inspect.getsource(window)
    assert window_source.index("report_window_degraded(binding.window_id") < window_source.index(
        "report_window_set_aside(")
