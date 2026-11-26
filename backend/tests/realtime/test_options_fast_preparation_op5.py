"""G106 OP5: REALTIME_V3_OPTIONS_FAST_PREPARATION (OFF / ON).

OFF or unset is the preparation as it was (pinned against the untouched tree); ON reaches the same stored rows,
hashes and slot set for the same provider responses in fewer cycles, keeps every per-name failure state, applies the
results in claim order whatever order the reads finish in, and an invalid value is refused."""
from contextlib import contextmanager
from datetime import timedelta, timezone
import hashlib
import json
import threading
import time
from types import SimpleNamespace

import pytest

from realtime import advanced_options_lifecycle as lifecycle
from realtime import advanced_options_automatic_preparation as preparation
from realtime.advanced_options_automatic_preparation import (
    PostgresAutomaticOptionsPreparationExecutor,
)
from realtime.advanced_options_fast_preparation import (
    FAST_PREPARATION_BATCH_CLAIMS,
    FAST_PREPARATION_BATCH_STAGES,
    FAST_PREPARATION_SETTING,
    FAST_PREPARATION_WORKERS,
    FastPreparationMode,
    fast_preparation_mode,
    parse_fast_preparation_mode,
)
from scripts import run_advanced_options_v3_lifecycle as resident
from tests.realtime import op5_fast_preparation_support as support


UTC = timezone.utc
# Produced by `support.off_digests` on the untouched tree (ea66c43, main checkout): scenario -> (digest of every
# stored row, number of cycles). The switch OFF must reproduce them exactly.
# Nov 26 2026: re-pinned after the provider account ceilings were raised (64,000 -> 1,000,000 requests, 512 GiB ->
# 4 TiB): the budget scope's sha256 (stamped on every ledger row of the store) includes the ceiling. Report counts are
# unchanged, and with the old ceilings patched in the previous pins still pass (verified on the combined r190 tree).
BASE_OFF = {
    "clean": ("9db4da69866c371bfd060434da37a978e0c4ee87c87c8fad1ad9cb14b6c2d0c0", 25),
    "one_read_fails": ("ffb2ede459fe65c21df6c5b5a70ad908e65814d403b64a71a8c6f110dfcd6a03", 50),
    "one_capture_stale": ("2919e5a59d257f89197d981c07448599fa80e924aab491fe07386e6b34108a5a", 29),
    "budget_exhausted": ("8a106cb5152442622108dd7d43ceb5363aac0f0a4ad9b2dd1850dea4a214cbb8", 72),
}
# The claim statement on the untouched tree (sha256 of the statement text; it takes five parameters).
BASE_CLAIM_STATEMENT_SHA256 = "7887feb529a4d58ad196125cf90d2b3fffa717f8bb00e8b571ee200c93abc354"


def _fast_cycle(provider, executor, **arguments):
    return lifecycle.run_advanced_options_fast_preparation_cycle(
        provider, executor,
        batch_stages=FAST_PREPARATION_BATCH_STAGES,
        batch_claims=FAST_PREPARATION_BATCH_CLAIMS,
        workers=FAST_PREPARATION_WORKERS,
        **arguments,
    )


@pytest.fixture
def store_backed(monkeypatch):
    support.install(monkeypatch, lifecycle)


# ------------------------------------------------------------------------------------------------ the switch
@pytest.mark.parametrize("raw", (None, "", "  ", "OFF", "off", " Off "))
def test_unset_blank_or_off_is_off(raw):
    assert parse_fast_preparation_mode(raw) is FastPreparationMode.OFF
    assert fast_preparation_mode({} if raw is None else {FAST_PREPARATION_SETTING: raw}) is FastPreparationMode.OFF


@pytest.mark.parametrize("raw", ("ON", "on", " On "))
def test_on_is_on(raw):
    assert fast_preparation_mode({FAST_PREPARATION_SETTING: raw}) is FastPreparationMode.ON


@pytest.mark.parametrize("raw", ("RECORD", "1", "true", "FAST", "ON,OFF", 1, True))
def test_an_invalid_value_is_refused(raw):
    with pytest.raises(ValueError, match=FAST_PREPARATION_SETTING):
        parse_fast_preparation_mode(raw)


def _resident_main(monkeypatch, cycles, *, setting):
    """`main` of the lifecycle service with every outside dependency replaced; returns what it called."""
    calls = {"pool": [], "cycle": [], "waits": []}
    lifecycle_plan = SimpleNamespace(
        phase=SimpleNamespace(value="BEFORE_OPEN"),
        processing_session_date=support.START.date(),
        preparation_session_date=support.START.date(),
    )
    remaining = list(cycles)

    class Stop:
        def __init__(self):
            self.done = False

        def is_set(self):
            return self.done or not remaining

        def wait(self, seconds):
            calls["waits"].append(seconds)

    def provider(*arguments):
        calls["pool"].append(arguments)
        return object(), SimpleNamespace(closeall=lambda: None)

    def cycle(name):
        def run(*_arguments, **keywords):
            calls["cycle"].append((name, {
                key: keywords[key] for key in ("batch_stages", "batch_claims", "workers") if key in keywords
            }))
            return remaining.pop(0)
        return run

    if setting is None:
        monkeypatch.delenv(FAST_PREPARATION_SETTING, raising=False)
    else:
        monkeypatch.setenv(FAST_PREPARATION_SETTING, setting)
    monkeypatch.setenv("POLYGON_API_KEY", "offline-fixture")
    monkeypatch.setattr(resident, "dotenv_values", lambda *_: {})
    monkeypatch.setattr(resident, "_provider", provider)
    monkeypatch.setattr(resident, "PostgresAutomaticOptionsPreparationExecutor", lambda *_, **kw: object())
    monkeypatch.setattr(resident, "AdvancedEquityLifecyclePlanner",
                        lambda: SimpleNamespace(plan=lambda **_: lifecycle_plan))
    monkeypatch.setattr(resident, "TreasuryRefreshOwner", lambda *_, **kw: SimpleNamespace(
        tick=lambda session_date: {"status": "OK", "provider_requests_this_cycle": 0}))
    monkeypatch.setattr(resident, "reconcile_advanced_options_lifecycle_cursor", lambda *a, **k: None)
    monkeypatch.setattr(resident, "_reconcile_with_retry", lambda *a, **k: None)
    monkeypatch.setattr(resident, "run_advanced_options_preparation_cycle", cycle("single"))
    monkeypatch.setattr(resident, "run_advanced_options_fast_preparation_cycle", cycle("fast"))
    monkeypatch.setattr(resident.threading, "Event", Stop)
    monkeypatch.setattr(resident.signal, "signal", lambda *_: None)
    result = resident.main([
        "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
        "--continuous", "--execute",
    ])
    return result, calls


CYCLES = (
    {"status": "COMPLETE", "provider_requests": 2},
    {"status": "RETRY", "provider_requests": 0},
    {"status": "COMPLETE", "provider_requests": 0},
    {"status": "IDLE", "provider_requests": 0},
)


@pytest.mark.parametrize("setting", (None, "", "OFF"))
def test_service_off_runs_the_single_claim_cycle_and_sleeps_after_every_cycle(monkeypatch, capsys, setting):
    result, calls = _resident_main(monkeypatch, CYCLES, setting=setting)
    assert result == 0
    assert calls["pool"] == [()]  # `_provider()` as before: the pool of two connections
    assert calls["cycle"] == [("single", {})] * 4
    assert calls["waits"] == [2.0, 2.0, 2.0, 2.0]
    assert "OPTIONS_FAST_PREPARATION_SETTING" in capsys.readouterr().err


def test_service_on_runs_the_fast_cycle_and_sleeps_only_when_no_work_completed(monkeypatch, capsys):
    result, calls = _resident_main(monkeypatch, CYCLES, setting="on")
    assert result == 0
    assert calls["pool"] == [(2 + FAST_PREPARATION_WORKERS,)]
    assert calls["cycle"] == [("fast", {
        "batch_stages": FAST_PREPARATION_BATCH_STAGES,
        "batch_claims": FAST_PREPARATION_BATCH_CLAIMS,
        "workers": FAST_PREPARATION_WORKERS,
    })] * 4
    assert calls["waits"] == [2.0, 2.0]  # after RETRY and after IDLE, not after the two COMPLETE cycles
    assert '"mode":"ON"' in capsys.readouterr().err


def test_service_refuses_an_invalid_value_before_it_connects(monkeypatch):
    with pytest.raises(ValueError, match=FAST_PREPARATION_SETTING):
        _resident_main(monkeypatch, CYCLES, setting="FAST")


def test_service_invalid_value_opens_no_pool(monkeypatch):
    opened = []
    monkeypatch.setenv(FAST_PREPARATION_SETTING, "RECORD")
    monkeypatch.setattr(resident, "dotenv_values", lambda *_: {})
    monkeypatch.setattr(resident, "_provider", lambda *a: opened.append(a))
    with pytest.raises(ValueError):
        resident.main([
            "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
            "--continuous", "--execute",
        ])
    assert opened == []


# --------------------------------------------------------------------------------------- the claim statement
class _RecordingCursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, params))

    def fetchone(self):
        return None


def _claim(**scope):
    cursor = _RecordingCursor()
    assert lifecycle.claim_advanced_options_preparation_cursor(
        cursor, owner_id=support.OWNER_ID, checked_at=support.START, lease_seconds=60, **scope,
    ) is None
    (statement,) = cursor.statements
    return statement


def test_claim_statement_without_a_scope_is_the_base_statement():
    sql, params = _claim()
    assert hashlib.sha256(sql.encode()).hexdigest() == BASE_CLAIM_STATEMENT_SHA256
    assert params == (
        support.START, support.START, str(support.OWNER_ID),
        support.START + timedelta(seconds=60), support.START,
    )


def test_claim_statement_with_a_scope_only_adds_the_stage_and_revision():
    base_sql, base_params = _claim()
    sql, params = _claim(stage="CATALOG_QUOTE", revision_id=support.REVISION_ID)
    fragment = "AND work.stage=%s AND work.revision_id=%s "
    assert sql.replace(fragment, "") == base_sql and sql.count(fragment) == 1
    assert sql.index(fragment) < sql.index("ORDER BY session.session_date,work.stage_order,work.ticker")
    assert params == (
        base_params[0], "CATALOG_QUOTE", str(support.REVISION_ID), *base_params[1:],
    )
    assert sql.count("%s") == len(params)


@pytest.mark.parametrize("scope", ({"stage": "HISTORY"}, {"revision_id": support.REVISION_ID}))
def test_claim_scope_needs_both_parts(scope):
    with pytest.raises(ValueError):
        lifecycle.claim_advanced_options_preparation_cursor(
            _RecordingCursor(), owner_id=support.OWNER_ID, checked_at=support.START, lease_seconds=60, **scope,
        )


# ----------------------------------------------------------------------------- (i) OFF parity with the base
@pytest.mark.parametrize("scenario", sorted(support.SCENARIOS))
def test_off_reproduces_the_base_tree(store_backed, scenario):
    store, _executor, reports = support.run_scenario(
        lifecycle, lifecycle.run_advanced_options_preparation_cycle, scenario,
    )
    assert (store.digest(), len(reports)) == BASE_OFF[scenario]


def test_off_digests_helper_matches_the_pins(store_backed):
    assert support.off_digests(lifecycle) == BASE_OFF


# ------------------------------------------------------------------- (ii) ON: same stored rows, fewer cycles
def _both(scenario, **overrides):
    off = support.run_scenario(lifecycle, lifecycle.run_advanced_options_preparation_cycle, scenario)
    on = support.run_scenario(lifecycle, _fast_cycle, scenario, fast=True, **overrides)
    return off, on


def test_on_reaches_the_same_rows_hashes_and_slot_set_in_fewer_cycles(store_backed):
    (off_store, off_executor, off_reports), (on_store, on_executor, on_reports) = _both("clean")
    assert off_store.state["session"]["status"] == "ACTIVE"
    assert on_store.state == off_store.state
    assert on_store.digest() == off_store.digest() == BASE_OFF["clean"][0]
    # The slot set stand-in (every captured contract) and its hash, the evidence hashes, the ledger rows.
    assert (on_store.work["AAPL:CAPACITY_SHARDS"]["evidence"]
            == off_store.work["AAPL:CAPACITY_SHARDS"]["evidence"])
    assert on_store.state["evidence"] == off_store.state["evidence"]
    assert on_store.state["ledger"] == off_store.state["ledger"]
    assert on_store.completion_order == off_store.completion_order
    assert on_executor.executed == off_executor.executed
    # 6 names: 4 per-name stages + 1 activation = 25 cycles; ON takes the catalog and the history as one cycle each.
    assert len(off_reports) == 25
    assert len(on_reports) == 15
    assert [(report["stage"], len(report.get("fast_batch", ()))) for report in on_reports] == (
        [("CATALOG_QUOTE", 6)] + [("REFERENCE_OI", 0)] * 6 + [("HISTORY", 6)]
        + [("CAPACITY_SHARDS", 0)] * 6 + [("SESSION_ACTIVATION", 0)]
    )
    assert all(report["status"] == "COMPLETE" for report in on_reports)
    assert on_reports[0]["provider_requests"] == sum(
        report["provider_requests"] for report in off_reports[:6]
    ) == 13


def test_on_reads_concurrently_within_the_worker_bound(store_backed):
    slow = {ticker: {"delay": 0.05} for ticker in support.TICKERS}
    _off, (on_store, on_executor, _reports) = _both("clean", script_overrides=slow)
    assert 1 < on_executor.maximum_concurrent <= FAST_PREPARATION_WORKERS
    assert on_store.digest() == BASE_OFF["clean"][0]


def test_off_never_reads_concurrently(store_backed):
    slow = {ticker: {"delay": 0.01} for ticker in support.TICKERS}
    _store, executor, _reports = support.run_scenario(
        lifecycle, lifecycle.run_advanced_options_preparation_cycle, "clean", script_overrides=slow,
    )
    assert executor.maximum_concurrent == 1


def test_fast_cycle_without_a_batch_executor_is_the_single_claim_cycle(store_backed):
    # An executor that offers no `prepare_fast_batch`: the fast cycle claims one row at a time.
    store, _executor, reports = support.run_scenario(lifecycle, _fast_cycle, "clean", fast=False)
    assert (store.digest(), len(reports)) == BASE_OFF["clean"]
    assert not any("fast_batch" in report for report in reports)


# --------------------------------------------------------------------------------- (iii) failures under ON
def test_on_one_read_fails_while_the_others_succeed(store_backed):
    (off_store, _oe, off_reports), (on_store, on_executor, on_reports) = _both("one_read_fails")
    first = on_reports[0]["fast_batch"]
    assert [(row["ticker"], row["status"]) for row in first] == [
        ("AAPL", "COMPLETE"), ("AMD", "COMPLETE"), ("IWM", "RETRY"),
        ("MSTR", "COMPLETE"), ("QQQ", "COMPLETE"), ("SPY", "COMPLETE"),
    ]
    assert on_reports[0]["status"] == "RETRY"  # the service then waits its poll interval
    assert first[2]["reason"] == "ValueError:HTTP 503"
    assert first[2]["provider_requests"] == 1
    # No partial slot set: nothing past the history exists until the failed name's capture is repeated, and the
    # whole run ends in exactly the rows of the single-claim run (same attempts, retry reasons, ledger outcomes).
    assert on_store.state == off_store.state
    assert on_store.digest() == BASE_OFF["one_read_fails"][0]
    assert on_store.work["IWM:CATALOG_QUOTE"]["attempts"] == 2
    assert on_store.state["session"]["status"] == "ACTIVE"
    failed = [row for row in on_store.state["ledger"].values() if row["state"] == "FAILED"]
    assert sorted((row["outcome"], row["failure_code"]) for row in failed if row["attempt"] == 1
                  and row["request_sha256"] in {support._sha({"ticker": "IWM", "slot": index}) for index in (1, 2, 3)}
                  ) == [("HTTP_ERROR", "ValueError:HTTP 503"), ("INVALID", "RESERVATION_NOT_USED"),
                        ("INVALID", "RESERVATION_NOT_USED")]
    assert len(on_reports) < len(off_reports)


def test_on_capacity_is_not_reached_while_one_capture_is_missing(store_backed):
    store = support.Store()
    executor = support.ScriptedExecutor(
        lifecycle, store, {"IWM": {"fail_attempts": {1: "HTTP 503"}}}, fast=True,
    )
    now = support.START
    reports = []
    for _ in range(40):
        report = _fast_cycle(store.provider, executor, owner_id=support.OWNER_ID, checked_at=now, clock=lambda: now)
        reports.append(report)
        if report["status"] == "IDLE":
            break
    summary = store.summary()
    assert summary["IWM:CATALOG_QUOTE"][0] == "RETRY"
    assert summary["IWM:REFERENCE_OI"][0] == summary["IWM:HISTORY"][0] == "PENDING"
    assert all(summary[f"{ticker}:CAPACITY_SHARDS"][0] == "RETRY" for ticker in support.TICKERS if ticker != "IWM")
    assert summary["IWM:CAPACITY_SHARDS"][0] == "PENDING"
    assert summary["AAPL:SESSION_ACTIVATION"][0] == "PENDING"
    assert store.state["session"]["activated_session_binding_id"] is None


def test_on_a_stale_capture_ends_as_the_single_claim_run(store_backed):
    (off_store, _oe, off_reports), (on_store, _ne, on_reports) = _both("one_capture_stale")
    assert on_store.state == off_store.state
    assert on_store.digest() == BASE_OFF["one_capture_stale"][0]
    assert len(on_store.state["refresh_requests"]) == 1
    assert on_store.state["refresh_requests"][0][5] == ["MSTR"]
    assert on_store.state["refresh_requests"][0][6] == "CATALOG_QUOTE_CAPTURE_STALE"
    assert on_store.work["MSTR:CATALOG_QUOTE"]["attempts"] == 2
    assert on_store.state["session"]["status"] == "ACTIVE"
    assert any(report["status"] == "REFRESH_REQUIRED" for report in on_reports)
    assert len(on_reports) < len(off_reports)


def test_on_budget_exhausted_mid_stage(store_backed):
    (off_store, _oe, _or), (on_store, on_executor, on_reports) = _both("budget_exhausted")
    first = on_reports[0]["fast_batch"]
    assert [(row["ticker"], row["status"]) for row in first] == [
        ("AAPL", "COMPLETE"), ("AMD", "COMPLETE"), ("IWM", "COMPLETE"),
        ("MSTR", "WAITING_BUDGET"), ("QQQ", "WAITING_BUDGET"), ("SPY", "WAITING_BUDGET"),
    ]
    assert on_reports[0]["status"] == "WAITING_BUDGET"
    # No request was made for a name without its reservations.
    assert [ticker for ticker, _attempt in on_executor.reads[:3]] and {
        ticker for ticker, _attempt in on_executor.reads
    } == {"AAPL", "AMD", "IWM"}
    assert on_store.state == off_store.state
    assert on_store.digest() == BASE_OFF["budget_exhausted"][0]
    assert on_store.work["MSTR:CATALOG_QUOTE"]["retry_reason"] == "PROVIDER_BUDGET_EXHAUSTED"
    assert on_store.state["session"]["status"] == "DEGRADED"
    assert len(on_store.state["ledger"]) == 9  # the partial reservation of the fourth name was rolled back


@pytest.mark.parametrize("delays", (
    {"AAPL": 0.08, "AMD": 0.06, "IWM": 0.04, "MSTR": 0.02, "QQQ": 0.01, "SPY": 0.0},
    {"AAPL": 0.0, "AMD": 0.01, "IWM": 0.02, "MSTR": 0.04, "QQQ": 0.06, "SPY": 0.08},
    {"AAPL": 0.03, "AMD": 0.0, "IWM": 0.06, "MSTR": 0.0, "QQQ": 0.05, "SPY": 0.01},
))
def test_on_result_order_does_not_depend_on_completion_order(store_backed, delays):
    overrides = {ticker: {"delay": delay} for ticker, delay in delays.items()}
    store, executor, _reports = support.run_scenario(
        lifecycle, _fast_cycle, "clean", fast=True, script_overrides=overrides,
    )
    assert store.digest() == BASE_OFF["clean"][0]
    assert store.completion_order[:6] == [f"{ticker}:CATALOG_QUOTE" for ticker in support.TICKERS]
    assert [row[:2] for row in executor.executed[:6]] == [
        (ticker, "CATALOG_QUOTE") for ticker in support.TICKERS
    ]
    ledger = sorted(store.state["ledger"].values(), key=lambda row: row["sequence"])
    assert [row["request_sha256"] for row in ledger] == [
        support._sha({"ticker": ticker, "slot": index})
        for ticker in support.TICKERS for index in (1, 2, 3)
    ]


def test_on_an_unexpected_error_is_raised_after_the_batch_is_finished(store_backed):
    store = support.Store()
    executor = support.ScriptedExecutor(lifecycle, store, {}, fast=True)
    execute = executor.execute

    def broken(claim, *, provider_request_ids):
        if claim.ticker == "AMD" and claim.stage == "CATALOG_QUOTE":
            raise KeyError("unexpected")
        return execute(claim, provider_request_ids=provider_request_ids)

    executor.execute = broken
    with pytest.raises(KeyError):
        _fast_cycle(store.provider, executor, owner_id=support.OWNER_ID, checked_at=support.START,
                    clock=lambda: support.START)
    summary = store.summary()
    # The row that raised is RETRY with the error's name (as the single-claim cycle leaves it); every other row
    # of the batch was completed, none is left RUNNING.
    assert summary["AMD:CATALOG_QUOTE"][:3] == ("RETRY", 1, "KeyError")
    assert all(
        summary[f"{ticker}:CATALOG_QUOTE"][0] == "COMPLETE" for ticker in support.TICKERS if ticker != "AMD"
    )
    assert not any(row["status"] == "RUNNING" for row in store.work.values())
    assert not any(row["state"] == "RESERVED" for row in store.state["ledger"].values())


def test_on_a_failed_prepare_step_leaves_the_rows_to_their_own_work(store_backed):
    store = support.Store()
    executor = support.ScriptedExecutor(lifecycle, store, {}, fast=True)

    def broken(items, *, workers):
        raise RuntimeError("no threads")

    executor.prepare_fast_batch = broken
    report = _fast_cycle(store.provider, executor, owner_id=support.OWNER_ID, checked_at=support.START,
                         clock=lambda: support.START)
    assert report["status"] == "COMPLETE"
    assert report["fast_batch_prepare_error"] == "RuntimeError"
    assert executor.maximum_concurrent == 1
    assert all(store.summary()[f"{ticker}:CATALOG_QUOTE"][0] == "COMPLETE" for ticker in support.TICKERS)


def test_fast_batch_heartbeat_renews_each_open_claim_and_stops_at_release():
    renewed = []

    class Provider:
        @contextmanager
        def transaction(self, *_a, **_k):
            yield SimpleNamespace(cursor=None)

    def renew(cursor, claim, *, checked_at, lease_seconds):
        renewed.append(claim)
        return None if claim == "lost" else claim

    original = lifecycle.renew_advanced_options_preparation_cursor
    lifecycle.renew_advanced_options_preparation_cursor = renew
    try:
        heartbeat = lifecycle._FastBatchHeartbeat(
            Provider(), ["a", "b", "lost"], lease_seconds=0.06, clock=lambda: support.START,
        )
        stop = heartbeat._stop
        heartbeat._stop = SimpleNamespace(wait=lambda _interval: stop.wait(0.02), set=stop.set)
        first, second, third = (heartbeat.handle(index) for index in range(3))
        first.close()
        heartbeat.start()
        time.sleep(0.15)
        heartbeat.close()
    finally:
        lifecycle.renew_advanced_options_preparation_cursor = original
    assert "a" not in renewed and "b" in renewed
    assert renewed.count("lost") == 1
    assert (first.lost, second.lost, third.lost) == (False, False, True)


# ------------------------------------------------------------------- the automatic executor's batch methods
class _Source:
    def __init__(self, claim, log, *, delay=0.0, error=None):
        self.claim, self.log, self.delay, self.error = claim, log, delay, error
        self.provider_attempts = ()

    def capture(self, *, reviewed_at, session_date):
        self.log.append(("capture", self.claim.ticker, threading.current_thread().name, reviewed_at))
        time.sleep(self.delay)
        self.provider_attempts = (SimpleNamespace(http_status=200, response_bytes=10, row_count=1),)
        if self.error is not None:
            raise self.error
        return SimpleNamespace(ticker=self.claim.ticker, request_count=1)


def _executor(log, sources, *, open_=True):
    executor = object.__new__(PostgresAutomaticOptionsPreparationExecutor)
    ticks = iter(range(1000))
    executor._clock = lambda: support.START + timedelta(seconds=next(ticks))
    executor._capture_after_open_seconds = None if open_ else 10 ** 6
    executor._selection_source_factory = lambda claim: sources[claim.ticker]
    executor._catalog_capture = None

    def apply(claim, capture, provider_request_ids):
        log.append(("apply", claim.ticker, capture.ticker))
        return ("result", claim.ticker, capture.ticker, provider_request_ids)

    executor._apply_catalog_capture = apply
    executor._history = lambda claim: log.append(("history", claim.ticker)) or ("history", claim.ticker)
    return executor


def _claims(stage, tickers=("AAPL", "IWM", "SPY")):
    return [
        SimpleNamespace(ticker=ticker, stage=stage, session_date=support.START.date()) for ticker in tickers
    ]


def test_executor_off_path_reads_then_applies_on_the_calling_thread():
    log = []
    claims = _claims("CATALOG_QUOTE")
    sources = {claim.ticker: _Source(claim, log) for claim in claims}
    executor = _executor(log, sources)
    results = [executor._catalog_quote(claim, ("id",)) for claim in claims]
    assert results == [("result", ticker, ticker, ("id",)) for ticker in ("AAPL", "IWM", "SPY")]
    assert [row[:2] for row in log] == [
        ("capture", "AAPL"), ("apply", "AAPL"), ("capture", "IWM"), ("apply", "IWM"),
        ("capture", "SPY"), ("apply", "SPY"),
    ]
    assert {row[2] for row in log if row[0] == "capture"} == {threading.current_thread().name}
    assert executor._take_fast_prepared(claims[0]) is None


def test_executor_batch_reads_ahead_and_applies_in_claim_order_with_the_same_results():
    log = []
    claims = _claims("CATALOG_QUOTE")
    delays = {"AAPL": 0.06, "IWM": 0.03, "SPY": 0.0}
    sources = {claim.ticker: _Source(claim, log, delay=delays[claim.ticker]) for claim in claims}
    executor = _executor(log, sources)
    executor.prepare_fast_batch(tuple((claim, ("id",)) for claim in claims), workers=3)
    captures = [row for row in log if row[0] == "capture"]
    assert {row[1] for row in captures} == {"AAPL", "IWM", "SPY"}
    assert all(row[2].startswith("advanced-options-fast-preparation") for row in captures)
    # The clock is read on the calling thread, in claim order: per claim once for the window check, then once for
    # the capture's review time (the test clock advances one second per read).
    assert {row[1]: row[3] for row in captures} == {
        "AAPL": support.START + timedelta(seconds=1), "IWM": support.START + timedelta(seconds=3),
        "SPY": support.START + timedelta(seconds=5),
    }
    results = [executor._catalog_quote(claim, ("id",)) for claim in claims]
    assert results == [("result", ticker, ticker, ("id",)) for ticker in ("AAPL", "IWM", "SPY")]
    assert [row[1] for row in log if row[0] == "apply"] == ["AAPL", "IWM", "SPY"]
    assert len(captures) == 3 == len([row for row in log if row[0] == "capture"])  # no second read
    assert executor.provider_attempts(claims[2]) is not None
    executor.discard_fast_batch()
    assert executor._fast_prepared == {}


def test_executor_batch_keeps_one_failed_read_for_its_own_claim():
    log = []
    claims = _claims("CATALOG_QUOTE")
    sources = {claim.ticker: _Source(claim, log) for claim in claims}
    sources["IWM"].error = ValueError("P8 Massive response is invalid")
    executor = _executor(log, sources)
    serial = _executor([], {
        claim.ticker: _Source(claim, [], error=sources[claim.ticker].error) for claim in claims
    })
    with pytest.raises(lifecycle.AdvancedOptionsPreparationProviderFailed) as expected:
        serial._catalog_quote(claims[1], ("id",))
    executor.prepare_fast_batch(tuple((claim, ("id",)) for claim in claims), workers=2)
    assert executor._catalog_quote(claims[0], ("id",))[1] == "AAPL"
    with pytest.raises(lifecycle.AdvancedOptionsPreparationProviderFailed) as raised:
        executor._catalog_quote(claims[1], ("id",))
    assert raised.value.reason == expected.value.reason == "ValueError:P8 Massive response is invalid"
    # The failed claim's real requests are accounted from its own source, as for a capture made in place.
    assert executor.provider_attempts(claims[1]) == (
        lifecycle.AdvancedOptionsProviderRequestAttempt(200, 10, 1),
    )
    assert executor.provider_attempts(claims[0]) is None
    assert executor._catalog_quote(claims[2], ("id",))[1] == "SPY"
    assert [row[1] for row in log if row[0] == "apply"] == ["AAPL", "SPY"]


def test_executor_batch_makes_no_request_without_reservations_or_before_the_window():
    log = []
    claims = _claims("CATALOG_QUOTE")
    sources = {claim.ticker: _Source(claim, log) for claim in claims}
    executor = _executor(log, sources)
    executor.prepare_fast_batch(((claims[0], ()), (claims[1], ("id",))), workers=4)
    assert [row[1] for row in log] == ["IWM"]
    closed = _executor(log, sources, open_=False)
    del log[:]
    closed.prepare_fast_batch(tuple((claim, ("id",)) for claim in claims), workers=4)
    assert log == [] and closed._fast_prepared == {}


def test_executor_batch_respects_the_worker_bound():
    active, peak, lock = [0], [0], threading.Lock()
    claims = _claims("CATALOG_QUOTE", tuple(f"T{index:02d}" for index in range(12)))

    class Source:
        provider_attempts = ()

        def __init__(self, claim):
            self.claim = claim

        def capture(self, **_k):
            with lock:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
            time.sleep(0.02)
            with lock:
                active[0] -= 1
            return SimpleNamespace(ticker=self.claim.ticker, request_count=1)

    executor = _executor([], {claim.ticker: Source(claim) for claim in claims})
    executor.prepare_fast_batch(tuple((claim, ("id",)) for claim in claims), workers=FAST_PREPARATION_WORKERS)
    assert 1 < peak[0] <= FAST_PREPARATION_WORKERS == 4
    assert len(executor._fast_prepared) == 12


def test_executor_history_batch_returns_the_same_result_and_error():
    log = []
    claims = _claims("HISTORY")
    executor = _executor(log, {})
    retry = lifecycle.AdvancedOptionsPreparationRetryable("required Options history is incomplete for IWM")

    def history(claim):
        log.append(("history", claim.ticker))
        if claim.ticker == "IWM":
            raise retry
        return ("history", claim.ticker)

    executor._history = history
    assert executor.execute(claims[0], provider_request_ids=()) == ("history", "AAPL")
    del log[:]
    executor.prepare_fast_batch(tuple((claim, ()) for claim in claims), workers=2)
    assert sorted(row[1] for row in log) == ["AAPL", "IWM", "SPY"]
    assert executor.execute(claims[0], provider_request_ids=()) == ("history", "AAPL")
    with pytest.raises(lifecycle.AdvancedOptionsPreparationRetryable) as raised:
        executor.execute(claims[1], provider_request_ids=())
    assert raised.value is retry
    assert executor.execute(claims[2], provider_request_ids=()) == ("history", "SPY")
    assert len(log) == 3  # each history was read once
    # Without a batch the stage reads in place (the switch OFF, or a row the batch did not hold).
    assert executor.execute(claims[2], provider_request_ids=()) == ("history", "SPY")
    assert len(log) == 4


def test_executor_other_stages_are_not_prepared():
    executor = _executor([], {})
    claims = _claims("REFERENCE_OI") + _claims("CAPACITY_SHARDS") + _claims("SESSION_ACTIVATION")
    executor.prepare_fast_batch(tuple((claim, ()) for claim in claims), workers=4)
    assert executor._fast_prepared == {}


def test_no_batch_is_formed_while_the_executor_does_not_allow_it(store_backed):
    # Before the capture window every catalog row is a wait decided at its own time: one row per cycle, as OFF.
    store = support.Store()
    executor = support.ScriptedExecutor(lifecycle, store, {}, fast=True)
    asked = []
    executor.fast_batch_allowed = lambda claim: asked.append((claim.ticker, claim.stage)) or False
    report = _fast_cycle(store.provider, executor, owner_id=support.OWNER_ID, checked_at=support.START,
                         clock=lambda: support.START)
    assert asked == [("AAPL", "CATALOG_QUOTE")]
    assert "fast_batch" not in report and report["ticker"] == "AAPL"
    assert [row["status"] for row in store.work.values() if row["stage"] == "CATALOG_QUOTE"] == (
        ["COMPLETE"] + ["PENDING"] * 5
    )


def test_executor_allows_a_catalog_batch_only_in_the_capture_window():
    claims = {stage: _claims(stage, ("AAPL",))[0] for stage, _order in support.STAGES}
    opened, closed = _executor([], {}), _executor([], {}, open_=False)
    assert opened.fast_batch_allowed(claims["CATALOG_QUOTE"]) is True
    assert closed.fast_batch_allowed(claims["CATALOG_QUOTE"]) is False
    assert closed.fast_batch_allowed(claims["HISTORY"]) is True
    for stage in ("REFERENCE_OI", "CAPACITY_SHARDS", "SESSION_ACTIVATION"):
        assert opened.fast_batch_allowed(claims[stage]) is False
    # Another session date than the clock's: the window is closed whatever the policy.
    other = SimpleNamespace(ticker="AAPL", stage="CATALOG_QUOTE", session_date=support.START.date() + timedelta(days=1))
    assert opened.fast_batch_allowed(other) is False


def test_executor_refuses_an_invalid_worker_count():
    with pytest.raises(ValueError):
        _executor([], {}).prepare_fast_batch((), workers=0)


def test_capture_catalog_is_the_read_followed_by_the_apply_step():
    log = []
    claim = _claims("CATALOG_QUOTE", ("QQQ",))[0]
    executor = _executor(log, {})
    result = PostgresAutomaticOptionsPreparationExecutor._capture_catalog(
        executor, claim, _Source(claim, log), ("id",),
    )
    assert result == ("result", "QQQ", "QQQ", ("id",))
    assert [row[0] for row in log] == ["capture", "apply"]
    assert json.dumps(sorted(preparation._FastPrepared.__slots__)) == '["claim", "error", "source", "value"]'
