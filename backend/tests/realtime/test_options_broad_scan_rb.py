"""G106 RB1 / RB2: versioned chain observations and the broad candidate selector (no provider calls, no database)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from realtime import advanced_options_breadth as breadth
from realtime import options_broad_scan as scan
from realtime.migrations import (
    EXPECTED_V2_DATABASE_NAME, V2_MIGRATIONS_DIR, load_realtime_migrations, plan_realtime_migrations,
)
from realtime.relation_registry import PARTITION_POLICY_SEEDS, RELATIONS

UTC = timezone.utc
SESSION = date(2026, 11, 24)
T0 = datetime(2026, 11, 24, 19, 2, 52, tzinfo=UTC)
T1 = T0 + timedelta(minutes=5)
T2 = T1 + timedelta(minutes=5)
CUTOFF = datetime(2026, 11, 24, 19, 0, tzinfo=UTC)
TODAY = datetime(2026, 11, 24, 18, 59, tzinfo=UTC)
YESTERDAY = datetime(2026, 11, 23, 20, 59, tzinfo=UTC)


def _ticker(underlying, expiry, kind, strike):
    return f"O:{underlying}{expiry:%y%m%d}{'C' if kind == 'call' else 'P'}{int(strike * 1000):08d}"


def _obs(ticker, at, *, volume, vwap="2.00", updated=TODAY, oi=1000, bid="1.95", ask="2.05", quote_age=10,
         expiry=date(2026, 12, 18), last_trade_at=TODAY):
    underlying = ticker[2:].rstrip("0123456789CP")[:3]
    return scan.Observation(
        contract_ticker=ticker, underlying=underlying, contract_type="call" if "C0" in ticker else "put",
        expiration_date=expiry, strike_price=Decimal("100"), day_volume=volume,
        day_vwap=None if vwap is None else Decimal(vwap), day_last_updated=updated, open_interest=oi,
        last_trade_price=Decimal("2.00"), last_trade_at=last_trade_at,
        bid=None if bid is None else Decimal(bid), ask=None if ask is None else Decimal(ask),
        quote_at=at - timedelta(seconds=quote_age), underlying_price=Decimal("100"), observed_at=at,
        capture_id=str(UUID(int=1)), capture_state="COMPLETE", equity_cutoff=CUTOFF,
    )


A = _ticker("SPY", date(2026, 12, 18), "call", 700)


# ---- permanent since switch batch 2 (no switch) and the migration -----------------------------------------------------

@pytest.mark.parametrize("old", [None, "OFF", "RECORD", "ON", "junk"])
def test_the_scan_always_starts_whatever_the_retired_key_says(monkeypatch, old):
    """r189-style: the old key, still in the compose file until a later cleanup, is ignored (never refused)."""
    if old is None:
        monkeypatch.delenv("REALTIME_V3_OPTIONS_BROAD_SCAN", raising=False)
    else:
        monkeypatch.setenv("REALTIME_V3_OPTIONS_BROAD_SCAN", old)
    lines = []
    recorder = scan.start_broad_scan(selector="V1", emit=lambda event, document: lines.append((event, document)))
    assert isinstance(recorder, scan.BroadScanRecorder) and recorder.mode is scan.BroadScanMode.RECORD
    # the start line keeps its RECORD form (it also announces the selector and the trade pass)
    ((event, document),) = lines
    assert event == "OPTIONS_BROAD_SCAN_SETTING"
    assert (document["mode"], document["setting"], document["applied"], document["rest_trades"]) == (
        "RECORD", "REALTIME_V3_OPTIONS_BROAD_SCAN", False, None)
    assert [member.value for member in scan.BroadScanMode] == ["RECORD"]
    assert not hasattr(scan, "broad_scan_mode") and not hasattr(scan, "parse_broad_scan_mode")


def test_migration_057_creates_the_four_relations_without_grants_and_the_registry_lists_them():
    migrations = load_realtime_migrations(V2_MIGRATIONS_DIR)
    migration = next(item for item in migrations if item.sequence == 57)
    assert migration.version == "057_g106_option_rest_breadth"
    for name in scan.TABLES:
        assert f"CREATE TABLE {name} " in migration.sql
        spec = RELATIONS[name]
        # Kept 14 days in daily session partitions: the ordinary retention worker drops whole expired partitions.
        assert (spec.domain, spec.retention, spec.partitioned, spec.writes, spec.delete, spec.api) == (
            "options", "HOT_TTL", True, "APPEND", False, True)
        assert PARTITION_POLICY_SEEDS[name] == ("DAILY", "HOT_TTL", "CALENDAR_DAYS", 14)
        assert f"('{name}', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14," in migration.sql
        assert f"'{name[3:]}'" in migration.sql.split("DO $partitions$")[1]      # its first partitions
    assert migration.sql.count("PARTITION BY RANGE (session_date)") == len(scan.TABLES) == 5
    assert "REFERENCES" not in migration.sql          # no foreign key: a partition can always be detached
    # The migration creates the first partitions itself: rt.ensure_partitions runs as the admin role, which owns
    # the new relations only after hardening (found on the Nov 24 copy, where a superuser applies migrations).
    assert "SELECT rt.ensure_partitions" not in migration.sql
    assert not [line for line in migration.sql.splitlines() if line.strip().upper().startswith(("GRANT", "REVOKE"))]
    applied = {item.version: item.checksum_sha256 for item in migrations if item.sequence <= 56}
    plan = plan_realtime_migrations(EXPECTED_V2_DATABASE_NAME, applied, migrations)
    assert [item.version for item in plan.pending][:1] == ["057_g106_option_rest_breadth"]


def test_the_chain_page_now_carries_the_day_vwap_and_its_update_time():
    rows, _ = breadth.parse_breadth_page({"results": [{
        "day": {"volume": 120, "vwap": 1.2345, "last_updated": 1_795_000_000_000_000_000},
        "details": {"contract_type": "call", "expiration_date": "2026-12-18", "strike_price": 700.0, "ticker": A},
        "open_interest": 40, "last_quote": {}, "last_trade": {},
    }]}, underlying="SPY")
    assert rows[0].day_vwap == Decimal("1.2345") and rows[0].day_last_updated.tzinfo is UTC
    bare, _ = breadth.parse_breadth_page({"results": [{
        "day": {}, "details": {"contract_type": "call", "expiration_date": "2026-12-18", "strike_price": 700.0,
                               "ticker": A}}]}, underlying="SPY")
    assert bare[0].day_vwap is None and bare[0].day_last_updated is None


# ---- changes ----------------------------------------------------------------------------------------------------------

def test_a_change_is_the_volume_difference_and_the_vwap_weighted_premium_estimate():
    change = scan.contract_change(_obs(A, T1, volume=1500, vwap="2.20"), _obs(A, T0, volume=1000, vwap="2.00"), SESSION)
    assert (change.state, change.volume, change.interval_seconds) == (scan.DELTA_OK, 500, 300.0)
    # (1500 x 2.20 - 1000 x 2.00) x 100: the interval's own premium, not volume x the day's VWAP.
    assert change.estimated_premium == Decimal("130000.00") and change.premium_basis == scan.PREMIUM_VWAP
    assert change.traded is True and change.day_volume == 1500 and change.day_volume_state == "SNAPSHOT"


def test_the_premium_falls_back_to_the_midpoint_then_the_last_trade_and_says_which():
    no_vwap = scan.contract_change(_obs(A, T1, volume=1100, vwap=None), _obs(A, T0, volume=1000), SESSION)
    assert (no_vwap.estimated_premium, no_vwap.premium_basis) == (Decimal("20000.00"), scan.PREMIUM_MID)
    no_quote = scan.contract_change(_obs(A, T1, volume=1100, vwap=None, bid=None), _obs(A, T0, volume=1000), SESSION)
    assert (no_quote.estimated_premium, no_quote.premium_basis) == (Decimal("20000.00"), scan.PREMIUM_LAST)
    # A VWAP that implies a negative interval premium (rounding, a correction) is not used.
    odd = scan.contract_change(_obs(A, T1, volume=1001, vwap="1.00"), _obs(A, T0, volume=1000, vwap="2.00"), SESSION)
    assert odd.premium_basis == scan.PREMIUM_MID


def test_unknown_stays_unknown_first_sight_long_interval_decrease_and_undated_blocks():
    assert scan.contract_change(_obs(A, T1, volume=900), None, SESSION).state == scan.DELTA_FIRST_SEEN
    long = scan.contract_change(_obs(A, T0 + timedelta(minutes=11), volume=900), _obs(A, T0, volume=100), SESSION)
    assert (long.state, long.traded, long.estimated_premium) == (scan.DELTA_LONG_INTERVAL, None, None)
    down = scan.contract_change(_obs(A, T1, volume=90), _obs(A, T0, volume=100), SESSION)
    assert (down.state, down.volume, down.traded) == (scan.DELTA_VOLUME_DECREASED, -10, None)
    undated = scan.contract_change(_obs(A, T1, volume=90, updated=None, last_trade_at=None), _obs(A, T0, volume=10),
                                   SESSION)
    assert undated.state == scan.DELTA_VOLUME_UNKNOWN and undated.day_volume is None


def test_yesterdays_day_block_is_zero_volume_today_and_the_first_trade_counts_in_full():
    stale_before = _obs(A, T0, volume=8000, updated=YESTERDAY, last_trade_at=YESTERDAY)
    still_stale = scan.contract_change(_obs(A, T1, volume=8000, updated=YESTERDAY, last_trade_at=YESTERDAY),
                                       stale_before, SESSION)
    assert (still_stale.state, still_stale.volume, still_stale.day_volume_state) == (
        scan.DELTA_OK, 0, "STALE_PRIOR_SESSION")
    fresh = scan.contract_change(_obs(A, T1, volume=300, vwap="2.00"), stale_before, SESSION)
    assert (fresh.volume, fresh.estimated_premium) == (300, Decimal("60000.00"))


def test_the_history_stores_a_row_only_when_the_day_block_changed():
    history = scan.ChainHistory()
    store, changes = history.observe([_obs(A, T0, volume=100)], SESSION)
    assert len(store) == 1 and changes[0].state == scan.DELTA_FIRST_SEEN
    store, changes = history.observe([_obs(A, T1, volume=100, bid="1.00", ask="1.10")], SESSION)
    assert store == [] and changes[0].volume == 0          # the quote moved, the day block did not
    store, changes = history.observe([_obs(A, T2, volume=160, updated=TODAY + timedelta(minutes=9))], SESSION)
    assert len(store) == 1 and changes[0].volume == 60 and changes[0].interval_seconds == 300.0
    store, changes = history.observe([_obs(A, T1, volume=999)], SESSION)   # an older capture never replaces a newer
    assert store == [] and changes == [] and history.latest(A).day_volume == 160
    history.observe([_obs(A, T0, volume=5)], date(2026, 11, 25))          # a new session starts empty
    assert len(history) == 1 and history.latest(A).day_volume == 5


# ---- the selector -----------------------------------------------------------------------------------------------------

def _change(ticker, volume, *, vwap="2.00", before=1000, oi=100000, expiry=date(2026, 12, 18), **kwargs):
    return scan.contract_change(
        _obs(ticker, T1, volume=before + volume, vwap=vwap, oi=oi, expiry=expiry, **kwargs),
        _obs(ticker, T0, volume=before, vwap=vwap, oi=oi, expiry=expiry), SESSION)


def test_a_jump_outside_the_bound_set_is_selected_and_a_small_change_is_not():
    jump = _ticker("SPY", date(2026, 12, 18), "call", 700)
    premium = _ticker("SPY", date(2026, 12, 18), "call", 705)
    small = _ticker("SPY", date(2026, 12, 18), "call", 710)
    selection = scan.select_candidates(
        [_change(jump, 600), _change(premium, 100, vwap="30.00"), _change(small, 100)], session_date=SESSION)
    by_ticker = {candidate.contract_ticker: candidate for candidate in selection.candidates}
    assert set(by_ticker) == {jump, premium}
    assert by_ticker[jump].sources == (scan.SOURCE_BROAD_JUMP,) and by_ticker[jump].capabilities == ("CHAIN_SNAPSHOT",)
    assert selection.candidates[0].contract_ticker == premium      # $300k outranks $120k
    assert selection.retained == {jump: 6, premium: 6}
    measured = selection.measurement
    assert measured["outside"]["volume"] == 800 and measured["triggered"]["contracts"] == 2
    assert measured["selected_after_caps"]["volume_share"] == 0.875


def test_unusual_participation_needs_trading_this_interval_and_ratio_three():
    unusual = _ticker("AVG", date(2026, 12, 4), "call", 285)
    quiet = _ticker("AVG", date(2026, 12, 4), "call", 290)
    selection = scan.select_candidates(
        [_change(unusual, 150, before=1500, oi=500), _change(quiet, 0, before=1600, oi=500)], session_date=SESSION)
    assert [(c.contract_ticker, c.sources) for c in selection.candidates] == [(unusual, (scan.SOURCE_UNUSUAL,))]
    # A one-lot print on an already unusual contract is not a candidate (it would crowd out the jumps) ...
    assert scan.select_candidates([_change(unusual, 40, before=1500, oi=500)], session_date=SESSION).candidates == []
    # ... unless its premium is large.
    rich = scan.select_candidates([_change(unusual, 40, before=1500, oi=500, vwap="9.00")], session_date=SESSION)
    assert [c.sources for c in rich.candidates] == [(scan.SOURCE_UNUSUAL,)]


def test_the_caps_bind_per_group_and_per_name_and_the_measurement_shows_what_they_cost():
    changes = [_change(_ticker("SPY", date(2026, 12, 18), "call", 600 + index), 1000 + index) for index in range(10)]
    changes += [_change(_ticker("SPY", date(2026, 11, 24), "put", 600 + index), 5000, expiry=date(2026, 11, 24))
                for index in range(10)]
    changes += [_change(_ticker("SPY", date(2026, 11, 27), "put", 650), 700, expiry=date(2026, 11, 27))]  # DTE 3
    selection = scan.select_candidates(changes, session_date=SESSION)
    groups = [candidate.group for candidate in selection.candidates]
    # 0DTE has its own cap per name (7); the other groups keep 3 each.
    assert groups.count("22-60") == 3 and groups.count("0") == 7 and groups.count("3-4") == 1
    measured = selection.measurement
    assert measured["triggered"]["contracts"] == 21 and measured["selected_after_caps"]["contracts"] == 11
    assert measured["selected_after_caps"]["zero_dte"] == 7 and measured["selected_after_caps"]["other"] == 4
    assert measured["selected_after_caps"]["volume_share"] < measured["triggered"]["volume_share"] == 1.0


def test_an_unsuitable_quote_ranks_after_a_suitable_one_but_is_not_excluded():
    wide = _ticker("SPY", date(2026, 12, 18), "call", 700)
    tight = _ticker("SPY", date(2026, 12, 18), "call", 705)
    selection = scan.select_candidates(
        [_change(wide, 900, bid="1.00", ask="3.00"), _change(tight, 600)], session_date=SESSION)
    ranked = sorted((c for c in selection.candidates), key=lambda c: c.rank)
    assert [c.contract_ticker for c in ranked] == [tight, wide]
    assert (ranked[1].suitable, ranked[1].unsuitable_reason) == (False, "SPREAD_WIDE")


def test_bound_contracts_top_ups_monitored_legs_and_streamed_trades():
    quote_only = _ticker("NVD", date(2026, 11, 25), "call", 155)
    streamed = _ticker("NVD", date(2026, 11, 25), "call", 160)
    leg = _ticker("NVD", date(2026, 12, 18), "put", 150)
    signal = _ticker("NVD", date(2026, 12, 18), "call", 170)
    selection = scan.select_candidates(
        [_change(quote_only, 5000), _change(streamed, 9000), _change(leg, 10), _change(signal, 0)],
        session_date=SESSION, bound_quote={quote_only, streamed}, bound_trade={streamed}, monitored={leg, streamed},
        stock_signal={signal},
    )
    by_ticker = {candidate.contract_ticker: candidate for candidate in selection.candidates}
    assert set(by_ticker) == {quote_only, leg, signal}             # a contract whose trades are streamed is not fetched
    assert by_ticker[quote_only].sources == (scan.SOURCE_TOP_UP,) and by_ticker[quote_only].rank is None
    assert by_ticker[quote_only].capabilities == ("CHAIN_SNAPSHOT", "STREAM_QUOTES")
    assert by_ticker[leg].sources == (scan.SOURCE_MONITORED,) and by_ticker[signal].sources == (scan.SOURCE_STOCK_SIGNAL,)
    assert [c.contract_ticker for c in selection.candidates] == [leg, signal, quote_only]   # request order
    assert selection.measurement["outside"]["contracts"] == 2 and selection.retained == {}


def test_a_broad_candidate_is_retained_for_six_windows_after_its_last_trigger():
    ticker = _ticker("SPY", date(2026, 12, 18), "call", 700)
    first = scan.select_candidates([_change(ticker, 800)], session_date=SESSION)
    assert first.retained == {ticker: 6}
    retained = first.retained
    for expected in (5, 4, 3, 2, 1):
        quiet = scan.select_candidates([_change(ticker, 0)], session_date=SESSION, retained=retained)
        assert [(c.sources, c.retained_windows_left) for c in quiet.candidates] == [((scan.SOURCE_RETAINED,), expected)]
        retained = quiet.retained
    last = scan.select_candidates([_change(ticker, 0)], session_date=SESSION, retained=retained)
    assert last.candidates[0].retained_windows_left == 0 and last.retained == {}
    assert scan.select_candidates([_change(ticker, 0)], session_date=SESSION, retained=last.retained).candidates == []
    again = scan.select_candidates([_change(ticker, 900)], session_date=SESSION, retained={ticker: 2})
    assert again.retained == {ticker: 6} and again.candidates[0].sources == (scan.SOURCE_BROAD_JUMP,)


def test_an_unknown_change_never_triggers():
    ticker = _ticker("SPY", date(2026, 12, 18), "call", 700)
    unknown = scan.contract_change(_obs(ticker, T1, volume=90000), None, SESSION)
    selection = scan.select_candidates([unknown], session_date=SESSION)
    assert selection.candidates == [] and selection.measurement["outside"]["unknown"] == 1
    assert selection.measurement["change_states"] == {"FIRST_SEEN": 1}


# ---- the recorder -----------------------------------------------------------------------------------------------------

class _Provider:
    def __init__(self, fetches):
        self.cursor = MagicMock()
        self.cursor.fetchall.side_effect = list(fetches)

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        yield SimpleNamespace(cursor=self.cursor)


def _captured(volume):
    row = breadth.BreadthRow(
        contract_ticker=A, underlying="SPY", contract_type="call", expiration_date=date(2026, 12, 18),
        strike_price=Decimal("700"), day_volume=volume, open_interest=1000, last_trade_price=Decimal("2"),
        last_trade_at=TODAY, bid=Decimal("1.95"), ask=Decimal("2.05"), quote_at=TODAY, implied_volatility=None,
        delta=None, gamma=None, theta=None, vega=None, underlying_price=Decimal("700"), day_vwap=Decimal("2"),
        day_last_updated=TODAY,
    )
    return breadth.UnderlyingBreadth("SPY", (row,), 1, 0, 100, "COMPLETE", None)


def test_the_recorder_stores_changed_rows_selects_and_logs_and_never_raises(monkeypatch):
    stored, lines = [], []
    monkeypatch.setattr(scan, "persist_observations_cursor",
                        lambda _cursor, rows, **_k: stored.append(list(rows)) or len(rows))
    recorder = scan.BroadScanRecorder(emit=lambda event, document: lines.append((event, document)),
                                      fault=lambda **_k: None)
    # tables present; the resident candidates of a restart; the first window's restart seed (captures, rows); then
    # per window: slot members, streamed trades, monitored legs
    provider = _Provider([[], [], [], [], [], [], [], [], [], []])
    for at, cutoff, volume in ((T0, CUTOFF, 100), (T1, CUTOFF + timedelta(minutes=5), 900)):
        recorder.observe_capture(_captured(volume), capture_id=UUID(int=7), started_at=at, observed_at=at,
                                 equity_cutoff=cutoff)
        result = recorder.record_window(provider, session_date=SESSION, equity_cutoff=cutoff, window_id="w",
                                        cohort_id=UUID(int=5), clock=lambda: T2)
        assert result["status"] == "RECORDED"
    assert [len(rows) for rows in stored] == [1, 1]
    first, second = (document for event, document in lines if event == scan.BROAD_SCAN_RECORD_EVENT)
    assert first["change_states"] == {"FIRST_SEEN": 1} and first["candidates"] == 0
    assert second["selected_after_caps"]["contracts"] == 1 and second["listed"][0][0] == A
    assert second["applied"] is False and result["candidates"] == 1

    broken = scan.BroadScanRecorder(emit=lambda *_a: None, fault=lambda **_k: None)
    failing = MagicMock()
    failing.transaction.side_effect = RuntimeError("db down")
    assert broken.record_window(failing, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w",
                                cohort_id=UUID(int=5), clock=lambda: T2)["status"] == "FAILED"


def test_without_migration_057_record_does_nothing_and_says_so_once():
    lines = []
    recorder = scan.BroadScanRecorder(emit=lambda event, document: lines.append(event),
                                      fault=lambda **_k: None)
    provider = _Provider([[("rt.option_rest_trades",)]])
    for _ in range(2):
        result = recorder.record_window(provider, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w",
                                        cohort_id=UUID(int=5), clock=lambda: T2)
        assert result == {"status": "UNAVAILABLE", "mode": "RECORD", "reason": "MIGRATION_057_NOT_APPLIED"}
    assert lines == [scan.BROAD_SCAN_UNAVAILABLE_EVENT]


def test_the_capture_calls_the_observer_only_when_one_is_given_and_survives_its_failure(monkeypatch):
    monkeypatch.setattr(breadth, "reserve_coordinated_provider_request_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(breadth, "finish_provider_request_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(breadth, "execute_values", lambda *_a, **_k: None)
    import json

    class _Transport:
        def get(self, _url, _params):
            return SimpleNamespace(status_code=200, body=json.dumps({"results": [{
                "day": {"volume": 5}, "open_interest": 4,
                "details": {"contract_type": "call", "expiration_date": "2026-12-18", "strike_price": 700.0,
                            "ticker": A}}]}).encode())

    seen = []

    def capture(observer=None):
        return breadth.capture_options_breadth(
            _Provider([[]] * 4), session_date=SESSION, underlyings=("SPY",), spots={"SPY": Decimal("700")},
            equity_cutoff=CUTOFF, cohort_id=UUID(int=5), authorization_reference="AUTH",
            authorized_until=T2 + timedelta(hours=1), transport=_Transport(), deadline=T2 + timedelta(minutes=2),
            clock=lambda: T1, **({} if observer is None else {"observer": observer}),
        )

    assert capture()["SPY"]["state"] == "COMPLETE"
    summary = capture(lambda captured, **kwargs: seen.append((captured.underlying, len(captured.rows), kwargs)))
    assert summary["SPY"]["state"] == "COMPLETE" and seen[0][:2] == ("SPY", 1)
    assert set(seen[0][2]) == {"capture_id", "started_at", "observed_at", "equity_cutoff"}
    assert capture(lambda *_a, **_k: 1 / 0)["SPY"]["state"] == "COMPLETE"


# ---- review fixes (Nov 25): the opening capture, a restart, the 0DTE cap, the streamed-trades inference ---------------

OPEN = datetime(2026, 11, 24, 14, 30, tzinfo=UTC)          # 09:30 New York


def test_the_sessions_first_capture_near_the_open_is_a_change_from_zero():
    assert scan.session_open(SESSION) == OPEN
    at = OPEN + timedelta(minutes=4)
    opened = datetime(2026, 11, 24, 14, 31, tzinfo=UTC)
    history = scan.ChainHistory()
    _store, changes = history.observe(
        [_obs(A, at, volume=900, vwap="3.00", updated=opened, last_trade_at=opened)], SESSION)
    first = changes[0]
    assert (first.state, first.volume, first.interval_seconds) == (scan.DELTA_OK, 900, 240.0)
    assert (first.estimated_premium, first.premium_basis) == (Decimal("270000.00"), scan.PREMIUM_VWAP)
    # Yesterday's block at the open is no volume today; a first sight later in the session stays unknown.
    stale = scan.ChainHistory().observe(
        [_obs(A, at, volume=8000, updated=YESTERDAY, last_trade_at=YESTERDAY)], SESSION)[1][0]
    assert (stale.state, stale.volume) == (scan.DELTA_OK, 0)
    assert scan.ChainHistory().observe([_obs(A, T0, volume=900)], SESSION)[1][0].state == scan.DELTA_FIRST_SEEN
    # Only the session's first capture: a contract that enters the band in the second one is a first sight.
    other = _ticker("SPY", date(2026, 12, 18), "call", 705)
    later = history.observe([_obs(other, at + timedelta(minutes=1), volume=900, updated=opened, last_trade_at=opened)],
                            SESSION)[1][0]
    assert later.state == scan.DELTA_FIRST_SEEN


def test_a_restart_seeds_the_history_so_the_first_window_is_not_blind():
    history = scan.ChainHistory()
    assert history.seed([_obs(A, T0, volume=100)], SESSION) == 1
    _store, changes = history.observe([_obs(A, T1, volume=700)], SESSION)
    assert (changes[0].state, changes[0].volume) == (scan.DELTA_OK, 600)

    class _Cursor:
        def __init__(self):
            self.answers = [None, [("SPY", T0)], [tuple(getattr(_obs(A, T0 - timedelta(minutes=20), volume=100), name)
                                                         for name in scan.Observation.__slots__)]]

        def execute(self, *_args):
            self.current = self.answers.pop(0)

        def fetchall(self):
            return self.current

    # The stored row is 20 minutes old (its day block last changed then); the contract was last seen, unchanged, at
    # its underlying's newest COMPLETE capture.
    (seeded,) = scan.read_seed_cursor(_Cursor(), session_date=SESSION, before=T1)
    assert seeded.observed_at == T0 and seeded.day_volume == 100


def test_zero_dte_is_ranked_across_names_up_to_its_own_overall_cap():
    changes = [_change(_ticker(name, SESSION, "put", 600 + index), 5000 + index, expiry=SESSION)
               for name in ("SPY", "QQQ", "IWM") for index in range(9)]
    selection = scan.select_candidates(changes, session_date=SESSION)
    by_name = {}
    for candidate in selection.candidates:
        by_name[candidate.observation.underlying] = by_name.get(candidate.observation.underlying, 0) + 1
    assert sum(by_name.values()) == 20 and max(by_name.values()) == 7
    assert selection.measurement["selected_after_caps"]["zero_dte"] == 20


def test_streamed_trades_are_inferred_from_the_stream_keeping_up_with_the_chain():
    keeping_up, behind, never, unseen = "KEEP", "BEHIND", "NEVER", "UNSEEN"
    chain = {keeping_up: _obs(A, T1, volume=10, last_trade_at=T1 - timedelta(seconds=60)),
             behind: _obs(A, T1, volume=10, last_trade_at=T1 - timedelta(seconds=60)),
             never: _obs(A, T1, volume=10, last_trade_at=T1 - timedelta(seconds=60))}
    streamed = scan.streamed_contracts(
        {keeping_up: T1 - timedelta(seconds=150), behind: T1 - timedelta(minutes=30), unseen: T0}, chain.get)
    # A contract the stream stopped printing while the chain keeps trading is topped up; so is one it never printed.
    assert streamed == {keeping_up, unseen}


def test_an_absurd_provider_timestamp_is_missing_not_a_failed_capture():
    assert breadth._nanoseconds(10**30) is None and breadth._nanoseconds(0) is None
    assert breadth._nanoseconds(1_795_000_000_000_000_000).tzinfo is UTC
