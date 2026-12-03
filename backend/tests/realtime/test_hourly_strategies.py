"""Hourly strategies (Dec 3): one mid-session hourly evaluation of the strategy pages, behind
REALTIME_V2_HOURLY_STRATEGIES = OFF / RECORD / ON (`realtime/hourly_strategies.py`, `hourly_strategy_input.py`, the
HOURLY_SLOT trigger of `daily_products_launcher.py`)."""
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

import realtime.daily_products as daily
import realtime.daily_products_launcher as launcher
import realtime.hourly_strategies as hourly
import realtime.hourly_strategy_input as hourly_input
from realtime.portal_projection_repository import PortalReleaseReceipt, publish_portal_release_cursor
from tests.realtime.test_daily_products_r78 import (
    _BarCursor, _Process, _RealPublisherCursor, _Timer, _current, _entry, _request, _row, _window_snapshot,
)
from tests.realtime.test_daily_scanner_vertical_slice import daily_scanner_fixture

UTC = timezone.utc
SESSION = date(2026, 12, 2)
SLOT = datetime(2026, 12, 2, 17, 30, tzinfo=UTC)  # the bar ending 12:30 ET
DUE_AT = SLOT + timedelta(minutes=15)
COHORT = str(UUID(int=9))


# --- the switch and the slots ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("value, mode", [(None, "OFF"), ("", "OFF"), ("off", "OFF"), (" record ", "RECORD"), ("ON", "ON")])
def test_switch_values(value, mode):
    assert hourly.hourly_strategies_mode({} if value is None else {hourly.HOURLY_SWITCH: value}) == mode


@pytest.mark.parametrize("value", ["TRUE", "1", "JOB", "SHADOW"])
def test_an_unknown_switch_value_raises_instead_of_meaning_off(value):
    with pytest.raises(ValueError, match="OFF, RECORD or ON"):
        hourly.hourly_strategies_mode({hourly.HOURLY_SWITCH: value})


def test_slots_default_to_the_one_mid_session_bar_and_reject_a_typo():
    assert hourly_input.parse_slots(None) == hourly_input.parse_slots(" ") == (time(12, 30),)
    assert hourly_input.parse_slots("13:30, 11:30,11:30") == (time(11, 30), time(13, 30))
    with pytest.raises(ValueError, match="HH:MM"):
        hourly_input.parse_slots("12.30")


def test_a_slot_is_a_real_hourly_bar_end_of_that_session():
    assert hourly_input.session_slot_ends(SESSION, (time(12, 30),)) == (SLOT,)
    assert hourly_input.session_slot_ends(SESSION, (time(12, 0),)) == ()  # not a bar end
    assert hourly_input.session_slot_ends(date(2026, 12, 5), (time(12, 30),)) == ()  # a Saturday
    # the half day of Nov 27 closes at 13:00 ET: 12:30 is a bar end, 13:30 is not
    assert len(hourly_input.session_slot_ends(date(2026, 11, 27), (time(12, 30), time(13, 30)))) == 1


def test_a_slot_is_due_fifteen_minutes_after_its_bar_and_a_late_check_takes_the_newest():
    slots = (time(11, 30), time(12, 30))
    assert hourly_input.due_slot_end(SESSION, (time(12, 30),), DUE_AT - timedelta(seconds=1)) is None
    assert hourly_input.due_slot_end(SESSION, (time(12, 30),), DUE_AT) == SLOT
    assert hourly_input.due_slot_end(SESSION, slots, DUE_AT - timedelta(minutes=30)) == SLOT - timedelta(hours=1)
    assert hourly_input.due_slot_end(SESSION, slots, DUE_AT + timedelta(hours=2)) == SLOT


# --- the narrow input ------------------------------------------------------------------------------------------------

def _revision(name, interval, start, *, ticker="AAPL", final=True, hours=1, instrument=3):
    row = {field: None for field in hourly_input._BAR_FIELDS}
    row.update(bar_revision_id=name, ticker=ticker, instrument_id=instrument, interval=interval, bar_start=start,
               bar_end=start + timedelta(hours=hours), session_date=start.date(), is_final=final,
               adjustment_basis="RAW_UNADJUSTED", open_price=Decimal("1.5"), high_price=Decimal("2"),
               low_price=Decimal("1"), close_price=Decimal("1.25"), volume=Decimal("10"))
    return row


def test_the_bar_read_goes_through_the_bar_repository_and_stops_at_the_slot_end(monkeypatch):
    """G102 A4 read boundary: the module names no bar table; the read is `load_known_bar_revisions_cursor`, raw 1h up
    to the slot end and raw daily of completed sessions, final bars of the cohort's instruments only."""
    hourly_start, daily_start = hourly_input.hourly_strategy_bar_window(SESSION)
    known_by, calls = DUE_AT + timedelta(seconds=20), []
    stored = {
        "1h": [_revision("h2", "1h", SLOT - timedelta(hours=1)), _revision("h1", "1h", SLOT - timedelta(hours=2)),
               _revision("forming", "1h", SLOT - timedelta(hours=3), final=False),
               _revision("other", "1h", SLOT - timedelta(hours=1), ticker="ZZZ")],
        "1d": [_revision("d1", "1d", SLOT - timedelta(days=1), hours=6),
               _revision("today", "1d", SLOT - timedelta(hours=4), hours=1),
               _revision("old", "1d", datetime.combine(daily_start, time(14, 30), UTC) - timedelta(days=1), hours=6)],
    }

    def read(cursor, **arguments):
        calls.append(arguments)
        return {3: list(stored[arguments["interval"]]), 4: []}

    monkeypatch.setattr(hourly_input, "load_known_bar_revisions_cursor", read)
    members = (("s3", "AAPL", "3"), ("s4", "MSFT", "4"), ("s5", "SHARD", "5"))
    identity = tuple(members if name == "members" else None for name in hourly_input.BAR_IDENTITY_FIELDS)
    request = SimpleNamespace(scope=SimpleNamespace(tickers=("AAPL", "MSFT")), identity=identity,
                              clocks=SimpleNamespace(known_by=known_by, cutoff=known_by))
    rows = hourly_input.select_hourly_strategy_bars(object(), request, session=SESSION, slot_end=SLOT)
    assert [row["bar_revision_id"] for row in rows] == ["d1", "h1", "h2"], "(ticker, interval, bar_start) order"
    assert rows[1]["open"] == 1.5 and rows[1]["close"] == 1.25 and rows[1]["volume"] == 10.0
    assert isinstance(rows[1]["open"], float) and "open_price" not in rows[1]
    by_interval = {call["interval"]: call for call in calls}
    assert set(by_interval) == {"1h", "1d"} and len(calls) == 2
    for call in calls:
        assert call["instrument_ids"] == [3, 4] and call["basis"] == "RAW_UNADJUSTED" and call["scopes"] == ("RTH",)
        assert call["known_by"] == known_by and call["clocks"] == hourly_input.KNOWN_BY_ALL_CLOCKS
    assert by_interval["1h"]["end"] == SLOT, "a late job never reads the next slot's bar"
    assert by_interval["1h"]["start"].astimezone(hourly_input.NEW_YORK).date() < hourly_start
    assert by_interval["1d"]["start"].astimezone(hourly_input.NEW_YORK).date() < daily_start
    assert (SESSION - hourly_start).days >= 45 and hourly_input.HOURLY_STRATEGY_SESSIONS >= 30


def test_the_loader_refuses_a_slot_that_is_not_final_or_not_a_bar_end():
    scope = dict(cohort_id=UUID(int=9), session=SESSION, source_generation=3)
    with pytest.raises(ValueError, match="not provider-final"):
        hourly_input.load_hourly_strategies_input(None, slot_end=SLOT, cutoff=DUE_AT - timedelta(seconds=1), **scope)
    with pytest.raises(ValueError, match="not an RTH hourly bar end"):
        hourly_input.load_hourly_strategies_input(None, slot_end=SLOT + timedelta(minutes=10), cutoff=DUE_AT + timedelta(hours=1), **scope)
    with pytest.raises(ValueError, match="timezone-aware"):
        hourly_input.load_hourly_strategies_input(None, slot_end=SLOT.replace(tzinfo=None), cutoff=DUE_AT, **scope)


# --- the job ---------------------------------------------------------------------------------------------------------

def _databases():
    from realtime.database_access import RealtimeDatabaseRole
    from realtime.stage_database_v2 import V2WorkerDatabase

    class Provider:
        def __init__(self):
            self.transactions = []

        @contextmanager
        def transaction(self, **options):
            self.transactions.append(options)
            yield SimpleNamespace(cursor="cursor")

    provider = Provider()
    return (V2WorkerDatabase(provider, RealtimeDatabaseRole.COMPUTE),
            V2WorkerDatabase(provider, RealtimeDatabaseRole.PUBLICATION), provider)


def _snapshot(generation=20, generated_at=DUE_AT):
    tier = daily_scanner_fixture().provider_tier
    return SimpleNamespace(
        snapshot_id=uuid4(), snapshot_type=hourly.HOURLY_VERSION, snapshot_key=hourly.STRATEGY_KEY, cohort_id=UUID(int=9),
        provider_tier=tier, source_generation=generation, generated_at=generated_at,
        source_manifest=dict(input_sha256="f" * 64, unavailable_members={"COST": {}}),
        payload=dict(scanners={"SCAN_GAPS_1H": dict(total_signals=4)}, session=str(SESSION)))


def _patch_job(monkeypatch, current, calls, snapshot=None):
    snapshot = snapshot or _snapshot()
    monkeypatch.setattr(hourly, "_current_release_cursor", lambda cursor, cohort: current)
    monkeypatch.setattr(hourly, "next_source_generation_cursor", lambda cursor, cohort: snapshot.source_generation)

    def load(cursor, **scope):
        calls.append(("load", scope))
        return SimpleNamespace(members=[1, 2], bars=[1, 2, 3])
    monkeypatch.setattr(hourly, "load_hourly_strategies_input", load)

    def project(inputs, interval, market_time):
        calls.append(("project", interval, market_time))
        return SimpleNamespace(snapshot=snapshot, materializations=(1,))
    monkeypatch.setattr(hourly, "project_realtime_daily_strategies", project)
    monkeypatch.setattr(hourly, "write_strategy_evidence", lambda database, projection: calls.append(("evidence",)) or 7)
    monkeypatch.setattr(hourly, "persist_strategy_snapshot_cursor", lambda cursor, stored: calls.append(("persist", stored)))

    def release(cursor, receipt, snapshots, session_date=None, release_class="INTRADAY"):
        calls.append(("release", receipt, tuple(snapshots), session_date, release_class))
        return SimpleNamespace(pointer_swapped=True, release_id=uuid4(), cutoff=receipt.cutoff, publication_disposition="CURRENT")
    monkeypatch.setattr(hourly, "publish_portal_release_cursor", release)
    return snapshot


def _run(mode, **options):
    compute, publication, provider = _databases()
    outcome = hourly.run_hourly_strategies(compute, publication, cohort_id=UUID(int=9), session=SESSION, slot_end=SLOT,
                                           mode=mode, cutoff=DUE_AT, **options)
    return outcome, provider


class _LockCursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append(sql)


def test_record_computes_and_writes_nothing(monkeypatch):
    calls = []
    _patch_job(monkeypatch, None, calls)  # RECORD needs no release
    outcome, provider = _run("RECORD")
    assert outcome.status == "COMPUTED" and outcome.mode == "RECORD" and outcome.release_id is None
    assert [call[0] for call in calls] == ["load", "project"], "no evidence, no snapshot, no release"
    assert calls[0][1]["slot_end"] == SLOT and calls[0][1]["cutoff"] == DUE_AT and calls[1][1:] == ("1h", SLOT)
    assert len(provider.transactions) == 1 and provider.transactions[0]["read_only"] is True
    assert outcome.timings.keys() >= {"load_seconds", "strategies_seconds", "compute_seconds"}
    assert outcome.counts["signals"] == {"SCAN_GAPS_1H": 4} and outcome.counts["unavailable_members"] == 1


def test_on_stores_the_snapshot_and_names_it_on_the_current_release_only(monkeypatch):
    calls = []
    current = _current(DUE_AT - timedelta(minutes=10), generation=19, session=SESSION)
    monkeypatch.setattr(hourly, "_LockCursorMarker", None, raising=False)
    snapshot = _patch_job(monkeypatch, current, calls)
    compute, publication, provider = _databases()
    cursor = _LockCursor()
    provider.transaction = contextmanager(lambda **options: (yield SimpleNamespace(cursor=cursor)))
    outcome = hourly.run_hourly_strategies(compute, publication, cohort_id=UUID(int=9), session=SESSION, slot_end=SLOT,
                                           mode="ON", cutoff=DUE_AT)
    assert outcome.status == "PUBLISHED" and outcome.snapshots == {f"HOURLY_STRATEGIES_V1:{hourly.STRATEGY_KEY}": str(snapshot.snapshot_id)}
    assert [call[0] for call in calls] == ["load", "project", "evidence", "persist", "release"]
    _name, receipt, released, session_date, release_class = calls[-1]
    assert released == (snapshot,) and session_date == SESSION and release_class == "INTRADAY"
    assert receipt.cutoff == current["cutoff"] and str(receipt.receipt_id) == str(current["receipt_id"])
    assert any("pg_advisory_xact_lock" in sql for sql in cursor.statements)
    assert sum(call[0] == "release" for call in calls) == 1, "never a SESSION_CLOSE release: the daily job owns the close"


def test_on_without_a_release_waits_and_computes_nothing(monkeypatch):
    calls = []
    _patch_job(monkeypatch, None, calls)
    outcome, _provider = _run("ON")
    assert outcome.status == daily.NO_RELEASE and calls == []


def test_a_restart_finds_the_slot_already_published_and_computes_nothing(monkeypatch):
    calls = []
    released = _entry(hourly.HOURLY_VERSION, hourly.STRATEGY_KEY, 20, DUE_AT.isoformat(), 70)
    _patch_job(monkeypatch, _current(DUE_AT, [released], generation=20, session=SESSION), calls)
    outcome, _provider = _run("ON")
    assert outcome.status == "ALREADY_PUBLISHED" and calls == []
    assert outcome.snapshots == {f"HOURLY_STRATEGIES_V1:{hourly.STRATEGY_KEY}": released["snapshot_id"]}


def test_an_earlier_slots_snapshot_does_not_count_as_this_slot(monkeypatch):
    calls = []
    earlier = _entry(hourly.HOURLY_VERSION, hourly.STRATEGY_KEY, 18, (DUE_AT - timedelta(hours=1)).isoformat(), 71)
    _patch_job(monkeypatch, _current(DUE_AT, [earlier], generation=19, session=SESSION), calls)
    compute, publication, provider = _databases()
    provider.transaction = contextmanager(lambda **options: (yield SimpleNamespace(cursor=_LockCursor())))
    outcome = hourly.run_hourly_strategies(compute, publication, cohort_id=UUID(int=9), session=SESSION, slot_end=SLOT,
                                           mode="ON", cutoff=DUE_AT)
    assert outcome.status == "PUBLISHED"


@pytest.mark.parametrize("current, status, reason", [
    (None, daily.NO_RELEASE, "COHORT_HAS_NO_CURRENT_RELEASE"),
    ("yesterday", daily.NO_RELEASE, "CURRENT_RELEASE_SESSION_2026-12-01"),
    ("named", "ALREADY_PUBLISHED", "CURRENT_RELEASE_NAMES_THIS_SLOT_OR_LATER"),
    ("above", "OUTRANKED", "GENERATION_20_BELOW_CURRENT_21"),
])
def test_the_publication_refuses_before_anything_is_written(monkeypatch, current, status, reason):
    calls = []
    releases = {
        None: None,
        "yesterday": _current(DUE_AT, generation=19, session=date(2026, 12, 1)),
        "named": _current(DUE_AT, [_entry(hourly.HOURLY_VERSION, hourly.STRATEGY_KEY, 20, DUE_AT.isoformat(), 70)],
                          generation=20, session=SESSION),
        "above": _current(DUE_AT, generation=21, session=SESSION),
    }
    snapshot = _patch_job(monkeypatch, releases[current], calls)
    assert hourly.publish_hourly_strategies_cursor(_LockCursor(), snapshot, session=SESSION, slot_end=SLOT) == (status, None, reason)
    assert calls == []


def test_a_release_of_another_tier_or_one_that_does_not_become_current_fails(monkeypatch):
    calls = []
    snapshot = _patch_job(monkeypatch, _current(DUE_AT, tier="OTHER_TIER", generation=19, session=SESSION), calls)
    with pytest.raises(ValueError, match="tier differs"):
        hourly.publish_hourly_strategies_cursor(_LockCursor(), snapshot, session=SESSION, slot_end=SLOT)
    snapshot = _patch_job(monkeypatch, _current(DUE_AT, generation=19, session=SESSION), calls)
    monkeypatch.setattr(hourly, "publish_portal_release_cursor", lambda *args, **options: SimpleNamespace(
        pointer_swapped=False, publication_disposition="HISTORICAL_STALE"))
    with pytest.raises(ValueError, match="did not become current"):
        hourly.publish_hourly_strategies_cursor(_LockCursor(), snapshot, session=SESSION, slot_end=SLOT)


def test_the_job_runs_only_in_record_or_on():
    compute, publication, _provider = _databases()
    with pytest.raises(ValueError, match="RECORD or ON"):
        hourly.run_hourly_strategies(compute, publication, cohort_id=UUID(int=9), session=SESSION, slot_end=SLOT, mode="OFF")


# --- the publisher's ordering ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("window_generation, expected", [(13, "CURRENT"), (12, "HISTORICAL_STALE")])
def test_a_window_release_after_the_hourly_publish_is_not_outranked_by_it(window_generation, expected):
    """R85 for the hourly snapshot: published one generation above the windows and carried by every later release, it
    must not make a later window's release at an already-released cutoff HISTORICAL_STALE."""
    tier = daily_scanner_fixture().provider_tier
    cohort_id = uuid4()
    cutoff = datetime(2026, 12, 2, 18, 0, tzinfo=UTC)
    current = _current(cutoff, [
        _entry("TICKER_WORKSPACE_V1", "AAPL", 13, "2026-12-02T17:35:00+00:00", 801),
        _entry("HOURLY_STRATEGIES_V1", "COHORT", 14, DUE_AT.isoformat(), 802),
        _entry("STOCK_ALERTS_V1", "PLATFORM", 13, cutoff.isoformat(), 804),
    ], tier=tier.value, generation=14, session=SESSION)
    current.update(desired_revision_id=None, desired_snapshot_sha256=None, membership_sha256=None)
    cursor = _RealPublisherCursor(current)
    snapshot = _window_snapshot(cohort_id, tier, window_generation, cutoff)
    cursor.store(snapshot, "EPHEMERAL_PORTAL")
    receipt = PortalReleaseReceipt(uuid4(), cohort_id, tier, cutoff, current["universe_sha256"])
    release = publish_portal_release_cursor(cursor, receipt, (snapshot,), session_date=current["session_date"])
    assert release.publication_disposition == expected
    if expected == "CURRENT":
        entries = {(entry["snapshot_type"], entry["snapshot_key"]) for entry in release.manifest["snapshots"]}
        assert ("HOURLY_STRATEGIES_V1", "COHORT") in entries, "the hourly view is carried by the window's release"


# --- the launcher ----------------------------------------------------------------------------------------------------

def _launcher(tmp_path, processes, environ, **options):
    started = []

    def popen(command, env=None, **kwargs):
        started.append((command, env))
        return processes.pop(0)
    options.setdefault("timer_factory", lambda interval, function, args=(): _Timer(interval, function, args))
    return launcher.DailyProductsLauncher(report_directory=tmp_path, environ=environ, popen=popen, python="python",
                                          **options), started


HOURLY_DUE = launcher.DueProducts(COHORT, SESSION, launcher.HOURLY_SLOT, SLOT)
DAILY_DUE = launcher.DueProducts(COHORT, date(2026, 12, 1), launcher.SESSION_COHORT)


def test_the_launcher_starts_the_hourly_job_for_its_slot_with_the_daily_switch_off(tmp_path, monkeypatch):
    faults = []
    monkeypatch.setattr(launcher, "emit_fault", lambda **record: faults.append(record))
    instance, started = _launcher(tmp_path, [_Process([None, 0])], {hourly.HOURLY_SWITCH: "RECORD"})
    assert instance.tick(DUE_AT, lambda now: [HOURLY_DUE]) == HOURLY_DUE
    command, env = started[0]
    assert command[2].endswith("run_realtime_v2_hourly_strategies.py")
    assert command[command.index("--mode") + 1] == "RECORD" and command[command.index("--trigger") + 1] == "HOURLY_SLOT"
    assert datetime.fromisoformat(command[command.index("--slot-end") + 1]) == SLOT
    assert command[command.index("--memory-limit-mb") + 1] == "3072" and command[command.index("--nice") + 1] == "10"
    assert "--workers" not in command and "--prepare" not in command
    assert "hourly-strategies" in command[command.index("--report-path") + 1] and env["OPENBLAS_NUM_THREADS"] == "1"
    instance.tick(DUE_AT + timedelta(seconds=90), lambda now: [HOURLY_DUE])
    instance.tick(DUE_AT + timedelta(seconds=180), lambda now: [HOURLY_DUE])
    assert HOURLY_DUE.key in instance.done and len(started) == 1 and faults == []


def test_the_hourly_key_is_per_slot_and_apart_from_the_daily_keys():
    later = launcher.DueProducts(COHORT, SESSION, launcher.HOURLY_SLOT, SLOT + timedelta(hours=1))
    assert HOURLY_DUE.key != later.key and HOURLY_DUE.key[2] == f"HOURLY:{SLOT.isoformat()}"
    assert launcher.DueProducts(COHORT, SESSION, launcher.SESSION_COHORT).key == (COHORT, str(SESSION), "PUBLISH")
    assert launcher.DueProducts(COHORT, SESSION, launcher.PRE_OPEN).key == (COHORT, str(SESSION), "PREPARE")


def test_the_launcher_does_nothing_with_both_switches_off_and_daily_work_goes_first(tmp_path, monkeypatch):
    monkeypatch.setattr(launcher, "emit_fault", lambda **record: None)
    instance, started = _launcher(tmp_path, [], {})
    assert instance.tick(DUE_AT, lambda now: [HOURLY_DUE]) is None and started == []
    both = {hourly.HOURLY_SWITCH: "ON", daily.DAILY_PRODUCTS_SWITCH: "JOB"}
    instance, started = _launcher(tmp_path, [_Process([0]), _Process([0])], both, check_seconds=0)
    assert instance.tick(DUE_AT, lambda now: [DAILY_DUE, HOURLY_DUE]) == DAILY_DUE
    assert started[0][0][2].endswith("run_realtime_v2_daily_products.py")
    assert instance.tick(DUE_AT + timedelta(seconds=30), lambda now: [DAILY_DUE, HOURLY_DUE]) == HOURLY_DUE
    assert started[1][0][started[1][0].index("--mode") + 1] == "ON"


def test_a_failed_hourly_job_is_retried_and_given_up_as_degraded_never_error(tmp_path, monkeypatch):
    faults = []
    monkeypatch.setattr(launcher, "emit_fault", lambda **record: faults.append(record))
    instance, started = _launcher(tmp_path, [_Process([1]) for _ in range(3)], {hourly.HOURLY_SWITCH: "ON"}, check_seconds=0)
    for minutes in (0, 1, 6, 7, 13, 14, 60):
        instance.tick(DUE_AT + timedelta(minutes=minutes), lambda at: [HOURLY_DUE])
    assert len(started) == 3
    assert faults[0]["kind"] == "HOURLY_STRATEGIES_ATTEMPT_FAILED"
    assert faults[-1]["kind"] == "HOURLY_STRATEGIES_GAVE_UP" and faults[-1]["severity"] == "DEGRADED"
    assert faults[-1]["action"] == "HOURLY_VIEW_STAYS_AS_IT_WAS"


class _Provider:
    def __init__(self, released=True):
        self.released, self.queries = released, []

    @contextmanager
    def transaction(self, role, read_only=False):
        provider = self

        class Cursor:
            def execute(self, sql, params=()):
                provider.queries.append((sql, params))

            def fetchone(self):
                return (1,) if provider.released else None
        yield SimpleNamespace(cursor=Cursor())


def _discover(now, *, environ, provider=None, scope=True, target=SESSION, daily_due=()):
    from options.calendar import OptionExchangeCalendar
    return launcher.discover_due_work(
        provider or _Provider(), lifecycle=SimpleNamespace(target_session_date=target, phase=None),
        calendar=OptionExchangeCalendar("XNYS"), now=now,
        load_scope=lambda cursor, session_date: dict(cohort_id=COHORT) if scope else None,
        recovery_complete=lambda cursor, **options: False, app_role="app", environ=environ)


def test_discovery_lists_the_hourly_slot_only_when_it_is_due_in_the_open_session_with_a_release(monkeypatch):
    on = {hourly.HOURLY_SWITCH: "ON"}
    monkeypatch.setattr(launcher, "discover_due_daily_products", lambda *args, **options: pytest.fail("daily switch is off"))
    assert _discover(DUE_AT - timedelta(seconds=1), environ=on) == []
    due = _discover(DUE_AT, environ=on)
    assert due == [launcher.DueProducts(COHORT, SESSION, launcher.HOURLY_SLOT, SLOT)]
    provider = _Provider()
    _discover(DUE_AT, environ=on, provider=provider)
    assert "session_date=%s" in provider.queries[0][0] and provider.queries[0][1] == (COHORT, SESSION)
    assert _discover(DUE_AT, environ=on, provider=_Provider(released=False)) == [], "no release of this session yet"
    assert _discover(DUE_AT, environ=on, scope=False) == [], "no cohort for the session"
    assert _discover(datetime(2026, 12, 2, 21, 0, tzinfo=UTC), environ=on) == [], "the close belongs to the daily job"
    assert _discover(datetime(2026, 12, 2, 23, 0, tzinfo=UTC), environ=on, target=date(2026, 12, 3)) == [], "next session not open"
    assert _discover(DUE_AT, environ={}) == [] and _discover(DUE_AT, environ={hourly.HOURLY_SWITCH: "OFF"}) == []
    assert _discover(DUE_AT, environ={**on, hourly.HOURLY_SLOTS_SETTING: "14:30"}) == []
    two = _discover(DUE_AT + timedelta(hours=3), environ={**on, hourly.HOURLY_SLOTS_SETTING: "12:30,14:30"})
    assert [item.slot_end for item in two] == [SLOT + timedelta(hours=2)], "a late check runs the newest slot only"


def test_discovery_puts_daily_work_first_and_leaves_it_untouched_when_hourly_is_off(monkeypatch):
    seen = []

    def daily_discover(provider, **options):
        seen.append(sorted(options))
        return [DAILY_DUE]
    monkeypatch.setattr(launcher, "discover_due_daily_products", daily_discover)
    job_only = _discover(DUE_AT, environ={daily.DAILY_PRODUCTS_SWITCH: "JOB"})
    assert job_only == [DAILY_DUE]
    assert seen[0] == ["app_role", "calendar", "lifecycle", "load_scope", "now", "recovery_complete"]
    both = _discover(DUE_AT, environ={daily.DAILY_PRODUCTS_SWITCH: "JOB", hourly.HOURLY_SWITCH: "RECORD"})
    assert [item.trigger for item in both] == [launcher.SESSION_COHORT, launcher.HOURLY_SLOT]


def test_a_mistyped_hourly_switch_is_a_launcher_fault_and_the_windows_continue(tmp_path, monkeypatch):
    faults = []
    monkeypatch.setattr(launcher, "emit_fault", lambda **record: faults.append(record))
    monkeypatch.setattr(launcher, "discover_due_daily_products", lambda *args, **options: [])
    environ = {daily.DAILY_PRODUCTS_SWITCH: "JOB", hourly.HOURLY_SWITCH: "YES"}
    instance, started = _launcher(tmp_path, [], environ)
    assert instance.tick(DUE_AT, lambda at: _discover(at, environ=environ)) is None and started == []
    assert faults[-1]["kind"] == "DAILY_PRODUCTS_LAUNCHER_FAILED" and "OFF, RECORD or ON" in faults[-1]["message"]
    # alone, a mistyped value is OFF for the launcher: nothing runs, nothing raises
    instance, started = _launcher(tmp_path, [], {hourly.HOURLY_SWITCH: "YES"})
    assert instance.tick(DUE_AT, lambda at: [HOURLY_DUE]) is None and started == []
