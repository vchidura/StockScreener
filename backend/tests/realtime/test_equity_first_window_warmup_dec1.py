"""r202 (Dec 1): REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP - the Equity first window projects warm
(realtime/equity_first_window_warmup.py).

The proof that matters: the first window (cutoff = open + 5 min, today's first 1m and 5m bars) gives the same snapshot
ids, manifest and payload hashes, evidence ids and payload hashes, summary charts and screening generation whether its
projection state is fresh (today) or the pair the warm-up built at the open."""
from __future__ import annotations

import importlib
import json
import time
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from functools import lru_cache, partial
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import NAMESPACE_URL, UUID, uuid5

import exchange_calendars
import pytest

from realtime import equity_first_window_warmup as warmup
from realtime.contracts import canonical_sha256
from realtime.equity_intraday_history import IntradayHistoryDepth
from realtime.screening_delta_loader import ScreeningInputLoader
from realtime.ticker_projection import PATTERN_WATCH_SWITCH, TickerProjectionState, project_realtime_ticker_workspace
from tests.realtime.test_equity_intraday_history_r83 import loaded_with
from tests.realtime.test_screening_delta_loader import MINUTE, OPEN, PREVIOUS_OPEN, FakeDatabase, agree, seeded
from tests.realtime.test_ticker_projection_state import two_names

window_script = importlib.import_module("scripts.run_realtime_v2_advanced_equity_window")
scheduler = importlib.import_module("scripts.run_realtime_v2_advanced_equity_scheduler")
CAL = exchange_calendars.get_calendar("XNYS")
DEPTH = IntradayHistoryDepth(2, 10, 22)  # the live value 1m:2,5m:10,15m:22
UTC = timezone.utc


@pytest.fixture(autouse=True)
def _switch_unset(monkeypatch):
    monkeypatch.delenv(warmup.WARMUP_SWITCH, raising=False)
    monkeypatch.delenv(PATTERN_WATCH_SWITCH, raising=False)


# --- fixtures: the session after the two-name fixture's, at its first window ------------------------------------------

def _today_rows(inputs, opened, today):
    """Each member's first five 1m bars and first 5m bar of the session (native, recorded 2 s after they end)."""
    rows = []
    for ticker in sorted({member["ticker"] for member in inputs.members}):
        for interval, width, count in (("1m", 1, 5), ("5m", 5, 1)):
            template = next(row for row in inputs.bars if row["ticker"] == ticker and row["interval"] == interval
                            and row["adjustment_basis"] == "RAW_UNADJUSTED")
            for index in range(count):
                start = opened + timedelta(minutes=index * width)
                end = start + timedelta(minutes=width)
                payload = canonical_sha256(("first-window", ticker, interval, start))
                rows.append(dict(
                    template, bar_revision_id=uuid5(NAMESPACE_URL, f"first-window:{payload}"), payload_sha256=payload,
                    session_date=today, bar_start=start, bar_end=end, observed_at=end + timedelta(seconds=2),
                    replay_available_at=end + timedelta(seconds=2), source_revision_ids=(),
                ))
    return tuple(rows)


@lru_cache(maxsize=1)
def session_fixture():
    base = two_names()
    previous = base.session
    today = CAL.next_session(str(previous)).date()
    opened = CAL.session_open(str(today)).to_pydatetime()
    cutoff = opened + timedelta(minutes=5)
    coverage = tuple(dict(row, window_end=today) for row in base.coverage)
    first = replace(base, session=today, cutoff=cutoff, known_by=cutoff + timedelta(seconds=15),
                    bars=base.bars + _today_rows(base, opened, today), coverage=coverage)
    # What phase 1 loads: the previous session's view of today's cohort at today's open.
    view = replace(base, cutoff=opened, known_by=None, coverage=coverage)
    return SimpleNamespace(first=first, view=view, today=today, previous=previous, opened=opened, cutoff=cutoff,
                           cohort=base.cohort_id)


@lru_cache(maxsize=1)
def advanced_session_fixture():
    """The live structure: an Advanced cohort created for today whose whole history (the previous session a stream
    session: REALTIME_STREAM minutes, DERIVED 5m and up) belongs to the previous cohort through a history binding that
    ends at today's open; today's first five stream minutes and their DERIVED 5m in today's cohort."""
    from realtime.equity_history import EquityHistoryScope
    from realtime.equity_interval_derivation import derive_realtime_interval_facts
    from realtime.preflight import ProviderTier
    from realtime.ticker_projection import _fact
    from tests.realtime.test_equity_validation_history import _security
    from tests.realtime.test_ticker_vertical_slice import advanced_stream_fixture

    stream = advanced_stream_fixture()
    previous = stream.session
    today = CAL.next_session(str(previous)).date()
    opened = CAL.session_open(str(today)).to_pydatetime()
    cutoff = opened + timedelta(minutes=5)
    history = uuid5(NAMESPACE_URL, "r202-warm-previous-cohort")
    bound = replace(
        stream, bars=tuple(dict(row, cohort_id=history) for row in stream.bars),
        history_source_cohort_id=history, history_source_provider_tier=ProviderTier.MASSIVE_ADVANCED,
        history_before=opened, history_binding_sha256="b" * 64,
        history_scopes=(EquityHistoryScope(history, ProviderTier.MASSIVE_ADVANCED, opened, "b" * 64),),
    )
    shift = opened - CAL.session_open(str(previous)).to_pydatetime()
    sources = sorted((row for row in stream.bars if row["session_date"] == previous and row["interval"] == "1m"),
                     key=lambda row: row["bar_start"])[:5]
    minutes = tuple(dict(
        row, session_date=today, bar_start=row["bar_start"] + shift, bar_end=row["bar_end"] + shift,
        bar_revision_id=uuid5(NAMESPACE_URL, f"r202-first-minute:{row['bar_start'] + shift}"),
        payload_sha256=canonical_sha256(("r202-first-minute", row["payload_sha256"], row["bar_start"] + shift)),
        observed_at=row["bar_end"] + shift, replay_available_at=row["bar_end"] + shift,
        journal_generation=uuid5(NAMESPACE_URL, "r202-first-journal"),
        stream_session_id=uuid5(NAMESPACE_URL, "r202-first-stream"), source_offset=index,
    ) for index, row in enumerate(sources, 1))
    (five,) = derive_realtime_interval_facts(
        _security("SPY"), tuple(_fact(row, stream) for row in minutes), target_interval="5m", observed_at=cutoff,
        ingestion_segment_id=uuid5(NAMESPACE_URL, "r202-first-five"),
    )
    template = next(row for row in stream.bars if row["interval"] == "5m" and row["source_kind"] == "DERIVED")
    bar = five.revision
    five_row = dict(
        template, cohort_id=stream.cohort_id, session_date=today, bar_start=bar.bar_start, bar_end=bar.bar_end,
        bar_revision_id=bar.bar_revision_id, source_kind=bar.source_kind.value,
        availability_mode=bar.availability_mode.value, source_revision_ids=bar.source_bar_revision_ids,
        payload_sha256=bar.payload_sha256, observed_at=bar.system_observed_at, replay_available_at=None,
        ingestion_segment_id=bar.ingestion_segment_id, open=float(bar.open_price), high=float(bar.high_price),
        low=float(bar.low_price), close=float(bar.close_price), volume=float(bar.volume),
        vwap=None if bar.vwap is None else float(bar.vwap),
    )
    coverage = tuple(dict(row, window_end=today) for row in stream.coverage)
    first = replace(bound, session=today, cutoff=cutoff, known_by=cutoff + timedelta(seconds=15),
                    bars=(*bound.bars, *(dict(row, cohort_id=stream.cohort_id) for row in minutes), five_row),
                    coverage=coverage)
    view = replace(bound, cutoff=opened, known_by=None, coverage=coverage)
    return SimpleNamespace(first=first, view=view, today=today, previous=previous, opened=opened, cutoff=cutoff,
                           cohort=stream.cohort_id)


FIXTURES = {"developer-two-names": session_fixture, "advanced-history-bound": advanced_session_fixture}


def _bounded(inputs, depth):
    return inputs if depth is None else loaded_with(inputs, depth)


def _identity(projection):
    def evidence(results):
        return [(str(row.evidence_id), row.payload_sha256) for result in results
                for row in result.materialization.evidence]

    generation = projection.screening_generation
    return dict(
        snapshots=[(s.snapshot_key, str(s.snapshot_id), s.source_manifest_sha256, s.payload_sha256)
                   for s in projection.snapshots],
        evidence=evidence(projection.materializations), patterns=evidence(projection.pattern_materializations),
        summary_charts=canonical_sha256(projection.summary_charts),
        screening=(generation.generation_id, [(row.ticker, row.payload_sha256) for row in generation.rows]),
        unavailable=list(projection.unavailable_members), forming=canonical_sha256(projection.pattern_forming),
    )


def _plan(fx, *, projection=True, abandon_at=None):
    return warmup.WarmupPlan(
        cohort_id=fx.cohort, session=fx.today, previous_session=fx.previous, session_open=fx.opened,
        first_cutoff=fx.cutoff, abandon_at=abandon_at or fx.cutoff + timedelta(seconds=-5), projection=projection,
    )


class _Database:
    def __init__(self):
        self.timeouts = []
        self.closed = False

    @contextmanager
    def transaction(self, timeout_ms):
        self.timeouts.append(timeout_ms)
        yield SimpleNamespace(cursor=object(), connection=None)

    def close(self):
        self.closed = True


class _Loader:
    def __init__(self):
        self.calls = []
        self.retained_bars = 7
        self.last_report = SimpleNamespace(mode="full")

    def load(self, cursor, **scope):
        self.calls.append(scope)
        return SimpleNamespace(members=("a", "b"))


def _compute(fx, depth=None, **overrides):
    loads, generations = [], []

    def load_inputs(cursor, **scope):
        loads.append(scope)
        return _bounded(fx.view, depth)

    kwargs = dict(
        should_stop=lambda: False, wait=lambda seconds: pytest.fail(f"no wait expected ({seconds})"),
        clock=lambda: fx.opened + timedelta(seconds=30), load_inputs=load_inputs,
        load_references=lambda cursor, members, cutoff: {},
        generation=lambda unit, cutoff: generations.append(cutoff) or 3, loader_factory=_Loader,
        intraday_depth=depth,
    )
    kwargs.update(overrides)
    database = _Database()
    pair = warmup.compute_warm_pair(database, _plan(fx), **kwargs)
    return pair, loads, generations, database


# --- the proof: warm and cold first windows are byte-identical -------------------------------------------------------

@pytest.mark.parametrize("light", [False, True], ids=["pattern-watch-full", "pattern-watch-light"])
@pytest.mark.parametrize("depth", [None, DEPTH], ids=["full-intraday-history", "bounded-intraday-history"])
@pytest.mark.parametrize("fixture", tuple(FIXTURES))
def test_the_first_window_is_byte_identical_warm_and_cold(monkeypatch, fixture, depth, light):
    if light:
        monkeypatch.setenv(PATTERN_WATCH_SWITCH, "LIGHT")
    fx = FIXTURES[fixture]()
    members = len(fx.first.members)
    first = _bounded(fx.first, depth)
    cold_state = TickerProjectionState()
    started = time.perf_counter()
    cold = project_realtime_ticker_workspace(first, state=cold_state, intraday_depth=depth)
    cold_s = time.perf_counter() - started
    pair, _loads, _generations, _database = _compute(fx, depth)
    assert pair.report["workspaces"] == members and pair.report["unavailable"] == 0
    started = time.perf_counter()
    warm = project_realtime_ticker_workspace(first, state=pair.state, intraday_depth=depth)
    warm_s = time.perf_counter() - started
    assert _identity(warm) == _identity(cold)
    assert len(cold.snapshots) == members and not cold.unavailable_members
    stats = pair.state.stats  # the first window's own reuse counts
    assert stats["fact_reused"] > 0 and stats["materialization_reused"] > 0
    assert stats["lineage_session_reused"] > stats.get("lineage_session_built", 0)
    assert stats["materialization_reused"] > stats.get("materialization_built", 0)
    assert warm_s < cold_s  # informational bound: the fixture measured 2.9 s cold against 0.7 s warm


def test_a_state_at_todays_open_could_only_carry_the_bar_facts():
    """Why phase 1 projects the previous session's view: at cutoff = open, today's partial session has no 5m bar, so
    every member fails the 5m session check and only the bar facts survive (still byte-identical, barely faster)."""
    fx = session_fixture()
    at_open = replace(fx.first, cutoff=fx.opened, known_by=None, bars=fx.view.bars)
    state = TickerProjectionState()
    report = warmup.project_warm_view(at_open, state)
    assert report["workspaces"] == 0 and report["unavailable"] == 2
    assert report["unavailable_reasons"] == ["Ticker native 5m sessions drift"]
    cold = project_realtime_ticker_workspace(fx.first, state=TickerProjectionState())
    warm = project_realtime_ticker_workspace(fx.first, state=state)
    assert _identity(warm) == _identity(cold)
    assert state.stats["fact_reused"] > 0 and state.stats["materialization_reused"] == 0


# --- compute_warm_pair: scopes, phases, abandon ----------------------------------------------------------------------

def test_the_warm_up_reads_the_previous_session_view_then_todays_scope_at_the_open():
    fx = session_fixture()
    waits = []
    clock = [fx.opened - timedelta(minutes=14)]
    progress = []
    pair, loads, generations, database = _compute(
        fx, clock=lambda: clock[0], wait=lambda seconds: waits.append(seconds) or False, progress=progress.append,
    )
    assert len(progress) == 1 and progress[0]["workspaces"] == 2 and progress[0]["memo_entries"] > 0
    assert "loader_s" not in progress[0]  # reported when phase 1 is over, before the open
    assert loads == [dict(cohort_id=fx.cohort, session=fx.previous, cutoff=fx.opened, source_generation=3,
                          include_portal_history=True)]
    assert pair.loader.calls == [dict(cohort_id=fx.cohort, session=fx.today, cutoff=fx.opened, source_generation=3,
                                      include_portal_history=True)]  # known_by = the cutoff: no recording after it
    assert generations == [fx.opened, fx.cutoff]  # the loader's generation is the first window's (count at its cutoff)
    assert waits == [pytest.approx((warmup.OPEN_SETTLE + timedelta(minutes=14)).total_seconds())]
    assert database.timeouts == [warmup.STATEMENT_TIMEOUT_CAP_MS] * 2  # 19 min left: the window's own 300 s cap
    assert pair.report["memo_entries"] == len(pair.state) > 0
    assert pair.report["retained_bars"] == 7 and pair.report["load_mode"] == "full"
    late = fx.opened + timedelta(minutes=4)  # 55 s before the abandon point: statements get 55 s
    _pair, _loads, _generations, database = _compute(fx, clock=lambda: late)
    assert database.timeouts == [55_000, 55_000]


def test_the_depth_switch_reaches_both_loads(monkeypatch):
    monkeypatch.setenv("REALTIME_V2_EQUITY_INTRADAY_HISTORY_SESSIONS", "1m:2,5m:10,15m:22")
    fx = session_fixture()
    pair, loads, _generations, _database = _compute(fx, DEPTH, intraday_depth=warmup.DEPTH_FROM_SWITCH)
    assert loads[0]["intraday_depth"] == DEPTH and pair.loader.calls[0]["intraday_depth"] == DEPTH
    assert pair.report["workspaces"] == 2


def test_a_failed_projection_phase_keeps_nothing_and_still_warms_the_loader():
    fx = session_fixture()

    def refused(cursor, **scope):
        raise ValueError("Exact realtime screening cohort/manifest is unavailable")

    pair, _loads, _generations, database = _compute(fx, load_inputs=refused)
    assert pair.report["projection_error"].startswith("ValueError: Exact realtime screening cohort")
    assert pair.report["memo_entries"] == len(pair.state) == 0 and len(pair.loader.calls) == 1
    assert len(database.timeouts) == 2


def test_with_shards_only_the_coordinator_loader_is_warmed():
    fx = session_fixture()
    database = _Database()
    pair = warmup.compute_warm_pair(
        database, _plan(fx, projection=False), should_stop=lambda: False, wait=lambda _s: False,
        clock=lambda: fx.opened + timedelta(seconds=30),
        load_inputs=lambda *_a, **_k: pytest.fail("no projection phase with shards"),
        generation=lambda unit, cutoff: 3, loader_factory=_Loader, intraday_depth=None,
    )
    assert len(pair.state) == 0 and len(pair.loader.calls) == 1 and len(database.timeouts) == 1


@pytest.mark.parametrize("when", ["before-start", "during-projection", "waiting-for-the-open", "past-abandon"])
def test_a_stopped_warm_up_is_abandoned_and_keeps_nothing(when):
    fx = session_fixture()
    calls = {"n": 0}

    def should_stop():
        calls["n"] += 1
        return when == "before-start" or (when == "during-projection" and calls["n"] > 3)

    clock = (lambda: fx.cutoff) if when == "past-abandon" else (lambda: fx.opened - timedelta(minutes=1))
    with pytest.raises(warmup.WarmupAbandoned):
        _compute(fx, should_stop=should_stop, clock=clock, wait=lambda _seconds: when == "waiting-for-the-open")


def test_the_real_delta_loader_reads_only_the_new_rows_after_the_open():
    """Phase 2's retained load at (open, open) is what the first window extends: same result as the full load."""
    database = FakeDatabase()
    seeded(database)
    for ticker in database.tickers:  # live: every series has prior sessions (a series new at 14:35 reloads fully)
        database.add(ticker=ticker, start=PREVIOUS_OPEN + 60 * MINUTE)
    loader = ScreeningInputLoader()
    at_open, _cursor = agree(database, loader, OPEN)
    assert loader.last_report.mode == "full" and all(row["bar_end"] <= OPEN for row in at_open.bars)
    first, _cursor = agree(database, loader, OPEN + 5 * MINUTE, known_by=OPEN + 5 * MINUTE + timedelta(seconds=40))
    assert (loader.last_report.mode, loader.last_report.reason) == ("delta", "")
    assert loader.last_report.bar_rows_read == len(database.tickers)  # each member's first 5m bar of the session
    assert len(first.bars) == len(at_open.bars) + len(database.tickers)


# --- planning ---------------------------------------------------------------------------------------------------------

def _first_window(fx):
    return SimpleNamespace(cutoff=fx.cutoff, available_after=fx.cutoff + timedelta(seconds=15))


@pytest.mark.parametrize("minutes_before_open,expected", [
    (40, (None, None)), (26, (None, None)), (25, "plan"), (15, "plan"), (0, "plan"),
])
def test_the_warm_up_starts_from_open_minus_25_minutes(minutes_before_open, expected):
    fx = session_fixture()
    now = fx.opened - timedelta(minutes=minutes_before_open)
    plan, reason = warmup.plan_warmup(cohort_id=fx.cohort, session=fx.today, first_window=_first_window(fx),
                                      first_due_cutoff=fx.cutoff, now=now)
    if expected == "plan":
        assert reason is None and plan == warmup.WarmupPlan(
            cohort_id=fx.cohort, session=fx.today, previous_session=fx.previous, session_open=fx.opened,
            first_cutoff=fx.cutoff, abandon_at=fx.cutoff + timedelta(seconds=15) - warmup.ABANDON_MARGIN,
            projection=True)
    else:
        assert (plan, reason) == expected


def test_the_plan_skips_late_starts_and_later_windows_and_knows_shards():
    fx = session_fixture()
    first = _first_window(fx)
    late = first.available_after - warmup.ABANDON_MARGIN - warmup.MINIMUM_RUN
    common = dict(cohort_id=fx.cohort, session=fx.today, first_window=first)
    assert warmup.plan_warmup(**common, first_due_cutoff=fx.cutoff, now=late) == (None, "TOO_LATE")
    assert warmup.plan_warmup(**common, first_due_cutoff=fx.cutoff + timedelta(minutes=5),
                              now=fx.opened) == (None, "FIRST_WINDOW_PASSED")
    assert warmup.plan_warmup(**common, first_due_cutoff=None, now=fx.opened) == (None, "FIRST_WINDOW_PASSED")
    plan, _ = warmup.plan_warmup(**common, first_due_cutoff=fx.cutoff, now=fx.opened, shards=4)
    assert plan.projection is False


@pytest.mark.parametrize("raw,mode", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("on", "ON"), (" ON ", "ON")])
def test_switch_values(raw, mode):
    assert warmup.warmup_mode({} if raw is None else {warmup.WARMUP_SWITCH: raw}) == mode


@pytest.mark.parametrize("raw", ["RECORD", "1", "yes"])
def test_an_invalid_switch_is_refused(raw):
    with pytest.raises(ValueError):
        warmup.warmup_mode({warmup.WARMUP_SWITCH: raw})


# --- the scheduler-side owner: start, hand over, abandon -------------------------------------------------------------

class _SyncThread:
    def __init__(self, *, target, args, **_kwargs):
        self._target, self._args = target, args

    def start(self):
        self._target(*self._args)


def _owner(fx, compute, *, environ=None, thread_factory=_SyncThread, lines=None):
    lines = [] if lines is None else lines
    owner = warmup.FirstWindowWarmup(
        database_factory=_Database, clock=lambda: fx.opened - timedelta(minutes=10),
        environ={warmup.WARMUP_SWITCH: "ON"} if environ is None else environ, shards=0, compute=compute,
        thread_factory=thread_factory, emit=lambda status, **fields: lines.append(dict(fields, status=status)),
    )
    return owner, lines


def _consider(owner, fx, now=None, cohort=None, on_start=None):
    owner.consider(cohort_id=cohort or fx.cohort, session=fx.today, first_window=_first_window(fx),
                   first_due_cutoff=fx.cutoff, now=now or fx.opened - timedelta(minutes=10), on_start=on_start)


def _ready_compute(database, plan, **_kwargs):
    return warmup.WarmPair(state="STATE", loader="LOADER", report=dict(members=2, workspaces=2))


def _terminal(lines):
    return [line["status"] for line in lines if line["status"] in warmup.TERMINAL]


def test_off_starts_nothing_and_writes_nothing():
    fx = session_fixture()
    owner, lines = _owner(fx, lambda *_a, **_k: pytest.fail("computed while OFF"), environ={},
                          thread_factory=lambda **_k: pytest.fail("thread started while OFF"))
    _consider(owner, fx, on_start=lambda _cohort: pytest.fail("stale pair dropped while OFF"))
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *_a: pytest.fail("adopted while OFF")) is False
    owner.close()
    assert lines == []


def test_an_invalid_switch_skips_once_and_starts_nothing():
    fx = session_fixture()
    owner, lines = _owner(fx, lambda *_a, **_k: pytest.fail("computed"), environ={warmup.WARMUP_SWITCH: "maybe"})
    _consider(owner, fx)
    _consider(owner, fx)
    assert [(line["status"], line["reason"]) for line in lines] == [("SKIPPED", "INVALID_SWITCH")]


def test_a_ready_pair_is_adopted_by_the_first_window():
    fx = session_fixture()
    owner, lines = _owner(fx, _ready_compute)
    dropped, adopted = [], []
    _consider(owner, fx, on_start=dropped.append)
    _consider(owner, fx)  # decided: once per cohort
    assert dropped == [fx.cohort]
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *args: adopted.append(args) or True) is True
    assert adopted == [(fx.cohort, fx.opened, "STATE", "LOADER")]
    assert owner.before_window(fx.cohort, fx.cutoff + timedelta(minutes=5), adopt=lambda *_a: pytest.fail("twice"))\
        is False
    assert [line["status"] for line in lines] == ["STARTED", "READY", "ADOPTED"]
    assert lines[-1]["window_cutoff"] == fx.cutoff.isoformat() and lines[-1]["warm_cutoff"] == fx.opened.isoformat()


def test_phase_one_is_reported_before_the_pair_is_ready():
    fx = session_fixture()

    def projected_then_ready(database, plan, *, progress, **_kwargs):
        progress(dict(projection=True, workspaces=2, memo_entries=9))
        return _ready_compute(database, plan)

    owner, lines = _owner(fx, projected_then_ready)
    _consider(owner, fx)
    assert [line["status"] for line in lines] == ["STARTED", "PROJECTED", "READY"]
    assert lines[1]["workspaces"] == 2 and lines[1]["memo_entries"] == 9


def test_a_running_warm_up_is_abandoned_without_waiting_and_its_pair_never_lands():
    import threading

    fx = session_fixture()
    entered, release = threading.Event(), threading.Event()

    def slow_compute(database, plan, **_kwargs):
        entered.set()
        release.wait(5)
        return _ready_compute(database, plan)  # finished after the window took over: dropped

    owner, lines = _owner(fx, slow_compute, thread_factory=threading.Thread)
    _consider(owner, fx)
    assert entered.wait(5)
    started = time.perf_counter()
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *_a: pytest.fail("adopted a running warm-up")) \
        is False
    assert time.perf_counter() - started < 0.5  # the first window never waits
    release.set()
    for _ in range(100):
        if not any(thread.name == "equity-first-window-warmup" for thread in threading.enumerate()):
            break
        time.sleep(0.02)
    assert _terminal(lines) == ["ABANDONED"] and "READY" not in [line["status"] for line in lines]
    assert lines[-1]["reason"] == "FIRST_WINDOW_DUE_BEFORE_READY"


def test_a_warm_up_that_stops_itself_is_abandoned_once():
    fx = session_fixture()

    def abandoning(database, plan, **_kwargs):
        raise warmup.WarmupAbandoned("the first window is due")

    owner, lines = _owner(fx, abandoning)
    _consider(owner, fx)
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *_a: pytest.fail("adopted")) is False
    assert _terminal(lines) == ["ABANDONED"]


def test_a_failed_warm_up_is_reported_and_the_window_runs_cold():
    fx = session_fixture()
    databases = []

    def failing(database, plan, **_kwargs):
        databases.append(database)
        raise RuntimeError("permission denied for table capability_profiles")

    owner, lines = _owner(fx, failing)
    _consider(owner, fx)
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *_a: pytest.fail("adopted")) is False
    assert _terminal(lines) == ["FAILED"] and "capability_profiles" in lines[-1]["error"]
    assert databases[0].closed  # the warm-up's own connection is closed


def test_a_refused_or_mismatched_handover_discards_the_pair():
    fx = session_fixture()
    owner, lines = _owner(fx, _ready_compute)
    _consider(owner, fx)
    other = UUID(int=99)
    assert owner.before_window(other, fx.cutoff, adopt=lambda *_a: pytest.fail("another cohort")) is False
    assert owner.before_window(fx.cohort, fx.cutoff, adopt=lambda *_a: False) is False
    assert _terminal(lines) == ["DISCARDED"] and lines[-1]["reason"] == "ADOPT_REFUSED"


def test_a_new_cohort_discards_the_previous_pair_and_close_stops_a_held_one():
    fx = session_fixture()
    owner, lines = _owner(fx, _ready_compute)
    _consider(owner, fx)
    _consider(owner, fx, cohort=UUID(int=98))
    owner.close()
    assert [line["status"] for line in lines] == ["STARTED", "READY", "DISCARDED", "STARTED", "READY", "DISCARDED"]
    assert [line.get("reason") for line in lines if line["status"] == "DISCARDED"] == [
        "COHORT_CHANGED", "SCHEDULER_STOPPING"]


def test_the_json_line_is_one_parseable_line_on_stderr(capsys):
    warmup.emit_line("READY", cohort_id="c", seconds=1.5, members=147)
    err = capsys.readouterr().err
    assert err.count("\n") == 1 and err.startswith(warmup.LOG_EVENT + " {")
    record = json.loads(err[len(warmup.LOG_EVENT) + 1:])
    assert record["event"] == warmup.LOG_EVENT and record["status"] == "READY" and record["members"] == 147


# --- the window script: adoption, the Dashboard rule, the stale pair --------------------------------------------------

def test_an_adopted_pair_serves_later_cutoffs_and_is_refused_for_a_cohort_already_held():
    warm = window_script._WarmProjection()
    cohort, opened = UUID(int=1), datetime(2026, 10, 5, 13, 30, tzinfo=UTC)
    state, loader = TickerProjectionState(), ScreeningInputLoader()
    assert warm.adopt(cohort, opened, state, loader) is True and warm.prewarmed
    assert warm.take(cohort, opened + timedelta(minutes=5)) == (state, loader, True)
    assert warm.take(cohort, opened)[2] is False  # never for the open itself
    assert warm.adopt(cohort, opened, TickerProjectionState(), ScreeningInputLoader()) is False
    warm.settle(cohort, opened + timedelta(minutes=5), state, loader, warm=True, complete=True)
    assert warm.cutoff == opened + timedelta(minutes=5) and not warm.prewarmed


def test_the_prewarmed_first_window_still_builds_the_first_dashboard(monkeypatch):
    warm = window_script._WarmProjection()
    monkeypatch.setattr(window_script, "_WARM", warm)
    monkeypatch.setattr(window_script, "window_builds_dashboard", lambda: True)
    monkeypatch.setenv(window_script.DASHBOARD_REFRESH_SWITCH, "SESSION")
    cohort = UUID("11111111-1111-1111-1111-111111111111")
    base = [
        "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
        "--cohort-id", str(cohort), "--session-date", "2026-10-16", "--cutoff", "2026-10-16T13:35:00+00:00",
        "--finality-delay-seconds", "5", "--authorization-reference", "advanced-equity-v2-20261016",
        "--report-path", "advanced-report.json", "--execute",
    ]
    seen = []

    def fake_main(args, *, ticker_state, screening_loader, dashboard_due):
        seen.append((ticker_state, dashboard_due))
        with ticker_state.cycle():
            pass
        return 0

    monkeypatch.setattr(window_script, "_main", fake_main)
    state = TickerProjectionState()
    assert window_script.adopt_warm_pair(cohort, datetime(2026, 10, 16, 13, 30, tzinfo=UTC), state,
                                         ScreeningInputLoader()) is True
    assert window_script.main(list(base)) == 0
    assert seen[0] == (state, True)  # warm projection, but the process's first window of the cohort: Dashboard due
    assert window_script.main([*base[:9], "2026-10-16T13:40:00+00:00", *base[10:]]) == 0
    assert seen[1] == (state, False)  # a warm window after it: carried forward (SESSION)


def test_the_stale_pair_of_another_cohort_is_dropped_and_reclaimed(monkeypatch):
    warm = window_script._WarmProjection()
    monkeypatch.setattr(window_script, "_WARM", warm)
    reclaims = []
    monkeypatch.setattr(window_script.window_memory, "reclaim_released_pair", lambda **kw: reclaims.append(kw))
    yesterday, today = UUID(int=1), UUID(int=2)
    cutoff = datetime(2026, 10, 15, 20, 0, tzinfo=UTC)
    warm.settle(yesterday, cutoff, TickerProjectionState(), ScreeningInputLoader(), warm=False, complete=True)
    assert window_script.drop_stale_warm_pair(yesterday) is False and warm.state is not None
    assert window_script.drop_stale_warm_pair(today) is True and warm.state is None
    assert reclaims == [dict(cohort_id=yesterday, cutoff=cutoff, reason="WARMUP_STALE_PAIR_DROPPED")]
    assert window_script.drop_stale_warm_pair(today) is False


# --- the scheduler: consider before the first window, hand over right before it ---------------------------------------

def _run_scheduler(tmp_path, monkeypatch, *, switch):
    if switch:
        monkeypatch.setenv(warmup.WARMUP_SWITCH, switch)
    monkeypatch.chdir(tmp_path)
    session = datetime(2026, 11, 2, tzinfo=UTC).date()
    windows = scheduler.advanced_session_windows(session, finality_delay_seconds=5, completion_budget_seconds=300,
                                                 serving_lag_seconds=30)
    first = windows[0]
    steps = iter([datetime(2026, 11, 2, 14, 10, tzinfo=UTC), first.available_after + timedelta(seconds=1)])
    now = [datetime(2026, 11, 2, 14, 0, tzinfo=UTC)]  # open 14:30 UTC: too early for the warm-up

    class Stop:
        flag = False

        def is_set(self):
            return self.flag

        def set(self):
            self.flag = True

        def wait(self, _seconds):
            try:
                now[0] = next(steps)
            except StopIteration:
                self.flag = True
            return self.flag

    stop = Stop()
    monkeypatch.setattr(scheduler.threading, "Event", lambda: stop)
    monkeypatch.setattr(scheduler.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(scheduler, "RealtimeV2PipelineConfig", SimpleNamespace(
        from_mapping=lambda *_args, **_kwargs: SimpleNamespace(
            advanced_ingress_policy_path=tmp_path, advanced_ingress_policy_version="test", app_dsn="dsn")))
    settings = SimpleNamespace(
        drain_deadline_seconds=30, shutdown_deadline_seconds=30, scheduler_window_retry_initial_backoff_seconds=30,
        scheduler_window_retry_max_backoff_seconds=300, scheduler_window_retry_max_attempts=3)
    profile = SimpleNamespace(sha256="a" * 64, settings=settings)
    monkeypatch.setattr(scheduler, "load_advanced_ingress_runtime_catalog", lambda *_a, **_k: SimpleNamespace(
        profile_for_target=lambda _target: profile, profile_for_sha=lambda _sha: profile))
    provider = SimpleNamespace(transaction=lambda *_a, **_k: nullcontext(SimpleNamespace(cursor=object())))
    pool = MagicMock()
    monkeypatch.setattr(scheduler, "_provider", lambda _config: (provider, pool))
    cohort = UUID(int=2)
    scope = {"authorization_id": UUID(int=1), "authorization_reference": "continuous-test", "cohort_id": cohort,
             "plan_id": UUID(int=3), "runtime_profile_sha256": profile.sha256,
             "authorized_start_at": first.cutoff - timedelta(minutes=20), "authorized_end_at": windows[-1].cutoff}
    monkeypatch.setattr(scheduler, "load_continuous_advanced_scheduler_scope_cursor", lambda *_a, **_k: scope)
    monkeypatch.setattr(scheduler, "load_advanced_scheduler_progress_cursor", lambda *_a, **_k:
                        SimpleNamespace(last_completed_cutoff=None))
    monkeypatch.setattr(scheduler, "ensure_advanced_scheduler_session_cursor", lambda *_a, **_k:
                        SimpleNamespace(scheduler_session_id=UUID(int=4)))
    monkeypatch.setattr(scheduler, "prioritize_live_over_blocked_backfill_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(scheduler, "audit_completed_session_coverage_cursor", lambda *_a, **_k: {"status": "COMPLETE"})
    monkeypatch.setattr(scheduler, "_recover_completed_session_window", lambda *_a, **_k: False)
    monkeypatch.setattr(scheduler, "persist_advanced_scheduler_lifecycle_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(scheduler, "discover_advanced_window_recovery_cursor", lambda _cursor, **kwargs:
                        SimpleNamespace(complete=False, retry_not_before=now[0] - timedelta(minutes=1),
                                        next_attempt=0, input_receipt=None, portal_receipt=None))
    monkeypatch.setattr(scheduler, "ensure_advanced_window_retry_cursor", lambda *_a, **_k: SimpleNamespace(
        retry_id=UUID(int=5), report_relative_path="first.json", attempt=0,
        reused_input_receipt=False, reused_portal_receipt=False))
    monkeypatch.setattr(scheduler, "set_advanced_window_retry_status_cursor", lambda *_a, **_k: None)
    databases, computed, events = [], [], []
    monkeypatch.setattr(scheduler, "WarmupDatabase", lambda dsn: databases.append(dsn) or _Database())

    def compute(database, plan, **_kwargs):
        computed.append(plan)
        events.append("computed")
        return warmup.WarmPair(state=TickerProjectionState(), loader=ScreeningInputLoader(), report={})

    monkeypatch.setattr(scheduler, "FirstWindowWarmup", partial(
        warmup.FirstWindowWarmup, compute=compute, thread_factory=_SyncThread,
        emit=lambda status, **fields: events.append(status)))
    warm = window_script._WarmProjection()
    monkeypatch.setattr(window_script, "_WARM", warm)
    calls = []

    def run_window(args):
        calls.append(args)
        events.append("run_window")
        stop.set()
        return 0

    monkeypatch.setattr(scheduler, "run_window", run_window)
    assert scheduler.main([
        "--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2",
        "--poll-seconds", "1", "--scope-reconcile-seconds", "60", "--report-directory", str(tmp_path / "reports"),
        "--continuous", "--execute",
    ], clock=lambda: now[0]) == 0
    pool.closeall.assert_called_once()
    return SimpleNamespace(calls=calls, events=events, computed=computed, databases=databases, warm=warm,
                           first=first, cohort=cohort)


def test_the_scheduler_warms_at_activation_and_hands_the_pair_to_the_first_window(tmp_path, monkeypatch):
    run = _run_scheduler(tmp_path, monkeypatch, switch="ON")
    assert run.events == ["STARTED", "computed", "READY", "ADOPTED", "run_window"]
    plan = run.computed[0]
    assert (plan.cohort_id, plan.first_cutoff, plan.session_open) == (
        run.cohort, run.first.cutoff, datetime(2026, 11, 2, 14, 30, tzinfo=UTC))
    assert run.databases == ["dsn"]
    assert run.warm.cohort_id == run.cohort and run.warm.cutoff == plan.session_open and run.warm.prewarmed
    assert run.calls[0][run.calls[0].index("--cutoff") + 1] == run.first.cutoff.isoformat()


def test_the_scheduler_with_the_switch_off_is_todays(tmp_path, monkeypatch):
    run = _run_scheduler(tmp_path, monkeypatch, switch=None)
    assert run.events == ["run_window"] and run.databases == [] and run.computed == []
    assert run.warm.state is None and not run.warm.prewarmed
