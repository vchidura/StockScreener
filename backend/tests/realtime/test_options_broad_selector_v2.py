"""G106 RB broad selector v2 (profiles, four routes, pools, the relative baseline): the regression cases of
docs/g106/G106_FILTER_PROPOSAL_20261125.md section 7 that concern the selector. No provider, no database."""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from realtime import options_broad_scan as scan
from realtime import options_broad_selector as v2

UTC = timezone.utc
SESSION = date(2026, 11, 24)              # a Tuesday
NOW = datetime(2026, 11, 24, 19, 12, 52, tzinfo=UTC)     # 14:12 New York
BEFORE = NOW - timedelta(minutes=5)
TODAY = NOW - timedelta(minutes=1)
OTHER = date(2026, 12, 18)
POLICY = v2.load_policy()


def _all_on(**changes):
    document = json.loads(json.dumps(POLICY.document))
    document["routes"] = {name: "ON" for name in document["routes"]}
    document["version"] = "test-all-on"
    for path, value in changes.items():
        node = document
        keys = path.split("__")
        for key in keys[:-1]:
            node = node[key]
        node[keys[-1]] = value
    return v2.SelectorPolicy.from_document(document)


ALL_ON = _all_on()


def _ticker(underlying, expiry, kind, strike):
    return f"O:{underlying}{expiry:%y%m%d}{'C' if kind == 'call' else 'P'}{int(strike * 1000):08d}"


def _obs(underlying, at, volume, *, expiry=OTHER, kind="call", strike=100, vwap="2.00", oi=1000, updated=TODAY,
         last_trade_at=TODAY, bid="1.95", ask="2.05", delta=None, spot="100"):
    return scan.Observation(
        contract_ticker=_ticker(underlying, expiry, kind, strike), underlying=underlying, contract_type=kind,
        expiration_date=expiry, strike_price=Decimal(str(strike)), day_volume=volume,
        day_vwap=None if vwap is None else Decimal(vwap), day_last_updated=updated, open_interest=oi,
        last_trade_price=Decimal("2.00"), last_trade_at=last_trade_at,
        bid=None if bid is None else Decimal(bid), ask=None if ask is None else Decimal(ask),
        quote_at=at - timedelta(seconds=10), underlying_price=Decimal(spot), observed_at=at,
        capture_id=str(UUID(int=1)), capture_state="COMPLETE", equity_cutoff=at, delta=delta)


def _change(underlying, volume, *, before=1000, now_vwap=None, **kwargs):
    """A change of `volume` contracts in the last five minutes on top of `before`."""
    vwap = kwargs.pop("vwap", "2.00")
    return scan.contract_change(
        _obs(underlying, NOW, before + volume, vwap=now_vwap or vwap, **kwargs),
        _obs(underlying, BEFORE, before, vwap=vwap, **kwargs), SESSION)


def _routes(change, policy=ALL_ON, trailing=None, baseline=None, counts=None):
    match = v2.match_routes(change, policy=policy, baseline=baseline, session_date=SESSION, trailing=trailing,
                            counts=counts)
    return () if match is None else match.routes


def _select(changes, policy=ALL_ON, **kwargs):
    return v2.select_candidates_v2(changes, session_date=SESSION, policy=policy, baseline=kwargs.pop("baseline", None),
                                   **kwargs)


# ---- the switch and the policy file -----------------------------------------------------------------------------------

def test_the_selector_is_v1_unless_asked_and_v2_reads_its_policy_and_baseline():
    assert v2.selector_version({}) == "V1" and v2.selector_version({v2.SELECTOR_SETTING: " v2 "}) == "V2"
    with pytest.raises(ValueError):
        v2.selector_version({v2.SELECTOR_SETTING: "ON"})
    assert v2.prepare_selector({}) == "V1"
    assert POLICY.version == "options-broad-selector-v2" and len(POLICY.sha256) == 64
    # New routes start in RECORD; the existing two stay ON.
    assert POLICY.routes == {"BROAD_JUMP": "ON", "UNUSUAL_PARTICIPATION": "ON", "RELATIVE_ACTIVITY": "RECORD",
                             "LARGE_DAY": "RECORD"}
    assert (POLICY.test, POLICY.median_multiple, POLICY.minimum_sessions) == ("P99", None, 10)
    assert {name: pool.slots for name, pool in POLICY.pools.items()} == {"ETF_0DTE": 20, "ETF_OTHER": 20, "STOCK": 40}
    assert POLICY.pools["STOCK"].zero_dte_max == 12 and POLICY.fresh_budget == 80
    assert POLICY.relative_only_reserve == 8
    stock_0dte = POLICY.profiles["STOCK_0DTE"]
    assert (stock_0dte.absolute_volume, stock_0dte.absolute_premium) == (1500, 500_000)
    baseline = v2.load_baseline(POLICY)
    assert baseline.version == "rb_relative_baseline_legacy_v1" and len(baseline) > 20_000
    assert baseline.file_sha256 == POLICY.baseline_file_sha256


@pytest.mark.parametrize("path,value", [
    ("applied", True), ("routes__LARGE_DAY", "MAYBE"), ("profiles__ETF_0DTE__absolute__min_volume", 0),
    ("profiles__STOCK_0DTE__large_day", {"min_day_volume": 5000}), ("relative__test", "P90"),
    ("relative__span_seconds", [1000, 1020]), ("pools__STOCK__zero_dte_max", 41),
    ("profiles__STOCK_OTHER__minimum_activity__min_volume", 251), ("relative__baseline_file", "../x.json"),
    ("allocation__relative_only_reserve", 81), ("instrument_classes__broad_etf", []),
])
def test_a_policy_out_of_range_is_refused(path, value):
    with pytest.raises(ValueError):
        _all_on(**{path: value})


def test_a_baseline_file_that_is_not_the_pinned_one_is_refused(tmp_path):
    (tmp_path / POLICY.baseline_file).write_text(json.dumps({"version": "other"}), encoding="utf-8")
    with pytest.raises(ValueError, match="is not the policy's"):
        v2.load_baseline(POLICY, tmp_path)


# ---- profiles ---------------------------------------------------------------------------------------------------------

def test_profiles_come_from_the_class_registry_and_the_expiry_never_from_the_weekday():
    assert [POLICY.profile_of(name, 5).name for name in ("SPY", "QQQ", "IWM", "DIA")] == ["ETF_OTHER"] * 4
    assert POLICY.profile_of("DIA", 0).name == "ETF_0DTE"
    # A stock expiring on the session date is 0DTE on any weekday (Nov 24 2026 is a Tuesday).
    assert SESSION.weekday() == 1 and POLICY.profile_of("NVDA", 0).name == "STOCK_0DTE"
    # A sector ETF: the stock profiles, tagged ETF on the candidate.
    assert POLICY.profile_of("XLK", 3).name == "STOCK_OTHER" and "XLK" in POLICY.sector_etf
    selection = _select([_change("XLK", 300)])
    assert selection.candidates[0].selector["instrument_tag"] == "ETF"
    assert selection.candidates[0].selector["profile"] == "STOCK_OTHER"
    assert _select([_change("NVDA", 300)]).candidates[0].selector["instrument_tag"] == "STOCK"


def test_the_absolute_burst_is_per_profile():
    # 600 contracts in five minutes: a jump for a stock, not for a broad ETF (v1 used 500 for every contract).
    assert _routes(_change("NVDA", 600, oi=100000)) == ("BROAD_JUMP",)
    assert _routes(_change("SPY", 600, oi=100000)) == ()
    assert _routes(_change("SPY", 1000, oi=100000)) == ("BROAD_JUMP",)
    assert _routes(_change("SPY", 1500, oi=100000, expiry=SESSION)) == ()
    assert _routes(_change("SPY", 2000, oi=100000, expiry=SESSION)) == ("BROAD_JUMP",)
    # Stock 0DTE needs the ETF-like level (decision D2).
    assert _routes(_change("NVDA", 600, oi=100000, expiry=SESSION)) == ()
    assert _routes(_change("NVDA", 1500, oi=100000, expiry=SESSION)) == ("BROAD_JUMP",)


def test_a_tiny_premium_only_print_does_not_pass():
    # 10 contracts at $200: $200k of premium, under the stock premium-only minimum of 25 contracts.
    tiny = _change("NVDA", 10, before=0, vwap="200.00", oi=100000)
    assert tiny.estimated_premium == Decimal("200000.00") and _routes(tiny) == ()
    assert _routes(_change("NVDA", 30, before=0, vwap="200.00", oi=100000)) == ("BROAD_JUMP",)
    # A premium estimated from the quote midpoint (no VWAP) never passes a premium test on its own.
    estimate = _change("NVDA", 30, before=0, vwap=None, bid="199", ask="201", oi=100000)
    assert estimate.premium_basis == scan.PREMIUM_MID and estimate.estimated_premium >= 150_000
    assert _routes(estimate) == ()


# ---- ratio and large day ----------------------------------------------------------------------------------------------

def test_the_ratio_route_needs_real_open_interest_and_activity_now():
    assert _routes(_change("NVDA", 30, before=1000, oi=300)) == ("UNUSUAL_PARTICIPATION",)     # 1,030 >= 3 x 300
    # Missing or zero open interest turns the route off: never an infinite ratio.
    assert _routes(_change("NVDA", 30, before=1000, oi=None)) == ()
    assert _routes(_change("NVDA", 30, before=1000, oi=0)) == ()
    assert _routes(_change("NVDA", 30, before=1000, oi=200)) == ()            # under the open-interest minimum
    assert _routes(_change("NVDA", 30, before=300, oi=300)) == ()             # day volume under 500 and under 3 x
    # A stale day block (the previous session's) is today's volume 0: no ratio.
    stale = _change("NVDA", 30, before=1000, oi=300, updated=TODAY - timedelta(days=1),
                    last_trade_at=TODAY - timedelta(days=1))
    assert stale.day_volume_state == "STALE_PRIOR_SESSION" and _routes(stale) == ()
    # Off as a qualifier for both 0DTE profiles.
    assert _routes(_change("NVDA", 60, before=1000, oi=300, expiry=SESSION)) == ()
    assert _routes(_change("SPY", 300, before=1000, oi=300, expiry=SESSION)) == ()


def test_a_large_morning_total_is_not_selected_again_without_activity_now():
    # 40,000 contracts by midday and only 5 in the last five minutes: neither the ratio nor the large-day route.
    assert _routes(_change("NVDA", 5, before=40_000, oi=300)) == ()
    # Fresh activity on top of the large total: both.
    assert _routes(_change("NVDA", 30, before=40_000, oi=300)) == ("UNUSUAL_PARTICIPATION", "LARGE_DAY")
    assert _routes(_change("SPY", 60, before=9_000, oi=100000)) == ()         # ETF large day is 10,000
    assert _routes(_change("SPY", 60, before=10_000, oi=100000)) == ("LARGE_DAY",)
    assert _routes(_change("NVDA", 60, before=40_000, oi=100000, expiry=SESSION)) == ()      # off for 0DTE


def test_an_irregular_interval_or_a_volume_correction_matches_nothing():
    long = scan.contract_change(_obs("NVDA", NOW, 5000), _obs("NVDA", NOW - timedelta(minutes=9), 1000), SESSION)
    assert long.state == scan.DELTA_LONG_INTERVAL and _routes(long) == ()
    corrected = scan.contract_change(_obs("NVDA", NOW, 900), _obs("NVDA", BEFORE, 1000), SESSION)
    assert corrected.state == scan.DELTA_VOLUME_DECREASED and _routes(corrected) == ()
    # A VWAP correction that makes the premium difference negative falls back to the midpoint estimate, which
    # cannot pass a premium test alone; the volume test still can.
    odd = _change("NVDA", 30, before=1000, vwap="50.00", now_vwap="1.00", oi=100000)
    assert odd.premium_basis == scan.PREMIUM_MID and _routes(odd) == ()
    assert _routes(_change("NVDA", 300, before=1000, vwap="50.00", now_vwap="1.00", oi=100000)) == ("BROAD_JUMP",)


# ---- the trailing 15 minutes and the baseline -------------------------------------------------------------------------

def _points(*volumes, step=300, vwap="2.00"):
    count = len(volumes)
    return [v2.TrailPoint(NOW - timedelta(seconds=step * (count - 1 - index)), volume,
                          None if vwap is None else Decimal(vwap)) for index, volume in enumerate(volumes)]


def test_the_trailing_window_spans_fifteen_minutes_or_is_unavailable():
    full = v2.trailing_activity(_points(1000, 1100, 1300, 1900), policy=POLICY, session_date=SESSION)
    assert (full.state, full.seconds, full.volume, full.premium_basis) == ("OK", 900.0, 900.0, "VWAP_DIFFERENCE")
    assert full.premium == 900 * 2.0 * 100
    # Two captures only (ten minutes): not a 15-minute window, and never a zero.
    short = v2.trailing_activity(_points(1100, 1300, 1900), policy=POLICY, session_date=SESSION)
    assert (short.state, short.volume) == ("INTERVAL_UNAVAILABLE", None)
    # A window of 840 s is scaled to 900 s, as the baseline does.
    scaled = v2.trailing_activity(_points(1000, 1100, 1300, 1840, step=280), policy=POLICY, session_date=SESSION)
    assert scaled.seconds == 840.0 and scaled.volume == pytest.approx(840 * 900 / 840)
    unknown = v2.trailing_activity(_points(None, 1100, 1300, 1900), policy=POLICY, session_date=SESSION)
    assert unknown.state == "VOLUME_UNKNOWN"
    assert v2.trailing_activity(_points(2000, 1100, 1300, 1900), policy=POLICY,
                                session_date=SESSION).state == "VOLUME_UNKNOWN"      # the day volume went down


def test_the_first_fifteen_minutes_have_no_relative_route():
    opening = datetime(2026, 11, 24, 14, 40, tzinfo=UTC)       # 09:40 New York
    points = [v2.TrailPoint(opening - timedelta(minutes=5), 0, None), v2.TrailPoint(opening, 500, Decimal("2"))]
    assert v2.trailing_activity(points, policy=POLICY, session_date=SESSION).state == "FIRST_15_MINUTES"


def test_bins_and_slots_match_the_baseline_file():
    assert [v2.delta_bin(value) for value in (0.05, -0.10, 0.25, -0.3, 0.6, 0.61, 0.95, None, 1.5)] == [
        "<.10", "<.10", ".10-.25", ".25-.40", ".40-.60", ".60-.80", ">=.80", None, None]
    assert [v2.moneyness_bin("CALL", strike, 100) for strike in (95, 98, 100, 102, 105, 110)] == [
        "ITM>3%", "ITM1-3%", "ATM+-1%", "OTM1-3%", "OTM3-7%", "OTM>7%"]
    assert v2.moneyness_bin("PUT", 95, 100) == "OTM3-7%" and v2.moneyness_bin("call", 100, None) is None
    assert v2.slot_of(NOW) == "14:00" and v2.slot_of(datetime(2026, 11, 24, 14, 31, tzinfo=UTC)) == "09:30"


def _baseline(rows, *, volumes=None):
    columns = ["sessions", "n", "volume", "v15_median", "v15_p95", "v15_p99", "p15_p99", "p15_median", "p15_p95"]
    document = {"version": "test", "method": {"etf_names": ["SPY", "QQQ", "IWM", "DIA"]},
                "name_median_daily_traded_volume": volumes or {},
                "buckets_delta": {"key": ["underlying", "contract_type", "slot", "dte_group", "delta_bin"],
                                  "columns": ["underlying", "contract_type", "slot", "dte_group", "delta_bin"] + columns,
                                  "rows": rows.get("DELTA", [])},
                "buckets_moneyness": {"key": ["underlying", "contract_type", "slot", "dte_group", "mny_bin"],
                                      "columns": ["underlying", "contract_type", "slot", "dte_group", "mny_bin"] + columns,
                                      "rows": rows.get("MONEYNESS", [])},
                "pooled_by_profile": {"key": ["profile", "contract_type", "slot", "dte_group", "delta_bin"],
                                      "columns": ["profile", "contract_type", "slot", "dte_group", "delta_bin"] + columns,
                                      "rows": rows.get("POOLED", [])}}
    return v2.Baseline(document, file_sha256="0" * 64)


def _stats(sessions, median, p95, p99):
    return [sessions, 100, 9999.0, median, p95, p99, p99 * 200, median * 200, p95 * 200]


def test_the_relative_route_compares_fifteen_minutes_with_the_buckets_p99():
    change = _change("NVDA", 60, before=1000, oi=100000, delta=0.45)          # 60 now: above the stock minimum of 25
    baseline = _baseline({"DELTA": [["NVDA", "CALL", "14:00", "22-60", ".40-.60", *_stats(20, 40.0, 300.0, 600.0)]]})
    hot = v2.Trailing("OK", 900.0, 650.0, 130_000.0, "VWAP_DIFFERENCE")
    match = v2.match_routes(change, policy=ALL_ON, baseline=baseline, session_date=SESSION, trailing=hot)
    assert match.routes == ("RELATIVE_ACTIVITY",) and match.strength == pytest.approx(650 / 600)
    assert match.relative == {"bucket": "DELTA", "sessions": 20, "scale": 1.0, "test": "P99", "v15": 650.0,
                              "p15": 130000.0, "p15_basis": "VWAP_DIFFERENCE", "seconds": 900.0, "v15_level": 600.0,
                              "v15_median": 40.0, "passed": True}
    # Above the p95 and far above the median, but under the p99: not selected (decision D1).
    warm = v2.Trailing("OK", 900.0, 400.0, 80_000.0, "VWAP_DIFFERENCE")
    assert _routes(change, trailing=warm, baseline=baseline) == ()
    proposal = _all_on(relative__test="P95", relative__median_multiple=3)
    assert _routes(change, policy=proposal, trailing=warm, baseline=baseline) == ("RELATIVE_ACTIVITY",)
    # The premium side alone qualifies, but not from a midpoint estimate.
    rich = v2.Trailing("OK", 900.0, 100.0, 130_000.0, "VWAP_DIFFERENCE")
    assert _routes(change, trailing=rich, baseline=baseline) == ("RELATIVE_ACTIVITY",)
    assert _routes(change, trailing=replace(rich, premium_basis="QUOTE_MIDPOINT"), baseline=baseline) == ()
    # Under the minimum activity now, the best trailing window does not count.
    assert _routes(_change("NVDA", 10, before=1000, oi=100000, delta=0.45), trailing=hot, baseline=baseline) == ()


def test_an_unavailable_baseline_or_interval_is_counted_never_a_zero():
    change = _change("NVDA", 60, before=1000, oi=100000, delta=0.45)
    hot = v2.Trailing("OK", 900.0, 5000.0, 1_000_000.0, "VWAP_DIFFERENCE")
    thin = _baseline({"DELTA": [["NVDA", "CALL", "14:00", "22-60", ".40-.60", *_stats(9, 1.0, 2.0, 3.0)]]})
    counts: dict = {}
    assert _routes(change, trailing=hot, baseline=thin, counts=counts) == ()          # 9 sessions: not a bucket
    assert counts == {"minimum_activity": 1, "BASELINE_UNAVAILABLE": 1}
    counts = {}
    assert _routes(change, trailing=v2.Trailing("INTERVAL_UNAVAILABLE"), baseline=thin, counts=counts) == ()
    assert counts == {"minimum_activity": 1, "INTERVAL_UNAVAILABLE": 1}
    # Lookup order: no delta on the observation -> the moneyness bucket; under 10 sessions -> the pooled row scaled by
    # the name's own option volume; a name without history has no scale -> unavailable.
    plain = _change("NVDA", 60, before=1000, oi=100000)
    rows = {"MONEYNESS": [["NVDA", "CALL", "14:00", "22-60", "ATM+-1%", *_stats(12, 40.0, 300.0, 600.0)]],
            "POOLED": [["STOCK_OTHER", "CALL", "14:00", "22-60", "NONE", *_stats(28, 10.0, 100.0, 200.0)]]}
    volumes = {"NVDA": 2_000_000, "AMD": 500_000, "TSLA": 1_000_000, "SPY": 9_000_000}
    by_moneyness = v2.match_routes(plain, policy=ALL_ON, baseline=_baseline(rows, volumes=volumes),
                                   session_date=SESSION, trailing=hot)
    assert by_moneyness.relative["bucket"] == "MONEYNESS"
    pooled_only = _baseline({"POOLED": rows["POOLED"]}, volumes=volumes)
    pooled = v2.match_routes(plain, policy=ALL_ON, baseline=pooled_only, session_date=SESSION, trailing=hot)
    # NVDA trades twice the median of the stock names (1,000,000): the pooled p99 of 200 becomes 400.
    assert (pooled.relative["bucket"], pooled.relative["scale"], pooled.relative["v15_level"]) == ("POOLED", 2.0, 400.0)
    counts = {}
    unknown_name = _change("MU", 60, before=1000, oi=100000)
    assert _routes(unknown_name, trailing=hot, baseline=pooled_only, counts=counts) == ()
    assert counts["BASELINE_UNAVAILABLE"] == 1


# ---- route modes ------------------------------------------------------------------------------------------------------

def test_a_route_in_record_is_counted_and_listed_and_adds_no_candidate():
    large = _change("SPY", 60, before=10_000, oi=100000)                       # LARGE_DAY only
    jump = _change("NVDA", 600, oi=100000)                                     # BROAD_JUMP
    shipped = _select([large, jump], policy=POLICY)
    assert [item.contract_ticker for item in shipped.candidates] == [jump.observation.contract_ticker]
    routes = shipped.measurement["routes"]
    assert (routes["LARGE_DAY"]["mode"], routes["LARGE_DAY"]["matched"], routes["LARGE_DAY"]["would_add"]) == (
        "RECORD", 1, 1)
    assert routes["LARGE_DAY"]["top"][0][0] == large.observation.contract_ticker
    assert routes["BROAD_JUMP"]["matched"] == 1 and routes["BROAD_JUMP"]["would_add"] == 0
    assert shipped.retained == {jump.observation.contract_ticker: 6}
    live = _select([large, jump])
    assert {item.contract_ticker for item in live.candidates} == {large.observation.contract_ticker,
                                                                jump.observation.contract_ticker}
    off = _all_on(routes__LARGE_DAY="OFF")
    assert _select([large], policy=off).measurement["routes"]["LARGE_DAY"]["matched"] == 0


def test_overlapping_routes_give_one_candidate_with_every_reason():
    both = _change("NVDA", 600, before=40_000, oi=300)
    selection = _select([both])
    (candidate,) = selection.candidates
    assert candidate.sources == ("BROAD_JUMP", "UNUSUAL_PARTICIPATION", "LARGE_DAY")
    assert candidate.selector["routes_matched"] == ["BROAD_JUMP", "UNUSUAL_PARTICIPATION", "LARGE_DAY"]
    assert selection.measurement["pools"]["STOCK"]["triggered"] == 1


# ---- pools ------------------------------------------------------------------------------------------------------------

def _many(underlying, count, *, kind="call", volume=600, start=100, **kwargs):
    return [_change(underlying, volume + index, strike=start + index, kind=kind, oi=100000, **kwargs)
            for index in range(count)]


def test_one_name_cannot_take_a_pool_and_etfs_cannot_starve_stocks():
    changes = (_many("SPY", 30, volume=5000) + _many("QQQ", 30, volume=4000) + _many("NVDA", 20) + _many("AMD", 20)
               + _many("TSLA", 3))
    selection = _select(changes, policy=_all_on(allocation__borrow_unused_slots=False))
    fresh = [item for item in selection.candidates if item.rank is not None]
    by_name: dict = {}
    for item in fresh:
        by_name[item.observation.underlying] = by_name.get(item.observation.underlying, 0) + 1
    # ETF pool: 8 per name; stock pool: 6 per name. The much larger ETF volumes do not push a stock out.
    assert by_name == {"SPY": 8, "QQQ": 8, "NVDA": 6, "AMD": 6, "TSLA": 3}
    pools = selection.measurement["pools"]
    assert (pools["ETF_OTHER"]["triggered"], pools["ETF_OTHER"]["selected"], pools["ETF_OTHER"]["discarded"]) == (
        60, 16, 44)
    assert pools["STOCK"]["selected"] == 15 and pools["STOCK"]["borrowed"] == 0


def test_calls_and_puts_take_turns_inside_an_underlying():
    # Ten call jumps, all bigger than the three put jumps: the puts still get their turns among the six.
    changes = _many("NVDA", 10, volume=5000) + _many("NVDA", 3, kind="put", volume=300, start=80)
    fresh = [item for item in _select(changes).candidates if item.rank is not None]
    assert sum(1 for item in fresh if item.observation.contract_type == "put") == 3
    assert sum(1 for item in fresh if item.observation.contract_type == "call") == 3


def test_stock_zero_dte_is_capped_inside_the_stock_pool():
    names = ("NVDA", "AMD", "TSLA", "META", "AAPL")
    changes = [change for name in names for change in _many(name, 6, volume=2000, expiry=SESSION)]
    selection = _select(changes)
    assert selection.measurement["pools"]["STOCK"]["selected"] == 12
    assert selection.measurement["selected_after_caps"]["zero_dte"] == 12


def test_unused_slots_are_borrowed_after_the_first_pass_and_counted():
    names = ("NVDA", "AMD", "TSLA", "META", "AAPL", "MSFT", "AMZN", "GOOGL", "PLTR", "MU")
    changes = [change for name in names for change in _many(name, 8)]          # 80 stock jumps, no ETF at all
    selection = _select(changes)
    stock = selection.measurement["pools"]["STOCK"]
    # 40 own slots, then the 40 the ETF pools did not use; the per-name limit of 6 still holds: 10 names x 6.
    assert (stock["selected"], stock["borrowed"], stock["discarded"]) == (60, 20, 20)
    fixed = _select(changes, policy=_all_on(allocation__borrow_unused_slots=False)).measurement["pools"]["STOCK"]
    assert (fixed["selected"], fixed["borrowed"]) == (40, 0)


def test_relative_only_candidates_have_a_small_reserve_of_their_own():
    baseline = _baseline({"MONEYNESS": [
        [name, "CALL", "14:00", "22-60", label, *_stats(20, 5.0, 20.0, 50.0)]
        for name in ("NVDA", "AMD", "TSLA") for label in ("ITM>3%", "ITM1-3%", "ATM+-1%", "OTM1-3%", "OTM3-7%",
                                                         "OTM>7%")]})
    quiet = [_change(name, 40, strike=100 + index, oi=100000) for name in ("NVDA", "AMD", "TSLA")
             for index in range(5)]                                             # 15 relative-only contracts
    trailing = {change.observation.contract_ticker: v2.Trailing("OK", 900.0, 120.0, 24_000.0, "VWAP_DIFFERENCE")
                for change in quiet}
    selection = _select(quiet, baseline=baseline, trailing=trailing)
    stock = selection.measurement["pools"]["STOCK"]
    assert (stock["triggered"], stock["selected"], stock["reserved_used"], stock["discarded"]) == (15, 8, 8, 7)
    assert all(item.sources == ("RELATIVE_ACTIVITY",) for item in selection.candidates)
    # Shipped: the route is in RECORD, so none is a candidate; the line says what it would add.
    recorded = _select(quiet, policy=POLICY, baseline=baseline, trailing=trailing)
    assert recorded.candidates == [] and recorded.measurement["routes"]["RELATIVE_ACTIVITY"]["would_add"] == 15


# ---- what stays outside the pools --------------------------------------------------------------------------------------

def test_monitored_top_up_and_retained_contracts_are_additional_to_the_pools():
    jump = _change("NVDA", 600, oi=100000)
    monitored = _change("NVDA", 0, strike=150, oi=100000)
    top_up = _change("NVDA", 0, strike=160, oi=100000)
    old = _change("NVDA", 0, strike=170, oi=100000)
    streamed = _change("NVDA", 9000, strike=180, oi=100000)
    selection = _select(
        [jump, monitored, top_up, old, streamed], monitored={monitored.observation.contract_ticker},
        bound_quote={top_up.observation.contract_ticker, streamed.observation.contract_ticker},
        bound_trade={streamed.observation.contract_ticker}, retained={old.observation.contract_ticker: 3})
    sources = {item.contract_ticker: item.sources for item in selection.candidates}
    assert sources == {
        jump.observation.contract_ticker: ("BROAD_JUMP",), monitored.observation.contract_ticker: ("MONITORED",),
        top_up.observation.contract_ticker: ("QUOTE_ONLY_TOP_UP",), old.observation.contract_ticker: ("RETAINED",)}
    # Required work is requested before discoveries.
    assert [item.sources[0] for item in selection.candidates] == ["MONITORED", "QUOTE_ONLY_TOP_UP", "BROAD_JUMP",
                                                                  "RETAINED"]
    assert selection.retained == {jump.observation.contract_ticker: 6, old.observation.contract_ticker: 2}
    assert selection.measurement["pools"]["STOCK"]["selected"] == 1


def test_a_pool_whose_capture_was_partial_is_marked():
    selection = _select([_change("NVDA", 600, oi=100000), _change("SPY", 1200, oi=100000)],
                        incomplete_underlyings={"SPY"})
    pools = selection.measurement["pools"]
    assert pools["ETF_OTHER"]["outside"]["partial_capture"] is True
    assert pools["STOCK"]["outside"]["partial_capture"] is False


# ---- the recorder's wiring --------------------------------------------------------------------------------------------

def test_the_history_keeps_the_trail_only_for_v2_and_the_observation_carries_delta():
    plain = scan.ChainHistory()
    plain.observe([_obs("NVDA", BEFORE, 1000)], SESSION)
    assert plain.trail is None
    history = scan.ChainHistory(v2.Trail())
    for index, volume in enumerate((1000, 1100, 1300, 1900)):
        history.observe([_obs("NVDA", NOW - timedelta(minutes=5 * (3 - index)), volume, delta=0.45)], SESSION)
    ticker = _ticker("NVDA", OTHER, "call", 100)
    points = history.trail.points(ticker)
    assert [point.volume for point in points] == [1000, 1100, 1300, 1900]
    assert v2.trailing_activity(points, policy=POLICY, session_date=SESSION).volume == 900.0
    assert history.latest(ticker).delta == 0.45
    assert scan.OBSERVATION_COLUMNS.endswith(",delta,implied_volatility")
    assert scan.Observation.__slots__[-2:] == ("delta", "implied_volatility")      # SEED_SQL is positional
    assert "delta::double precision,implied_volatility::double precision " in scan.SEED_SQL
    # v1's own policy document is unchanged by the new source names.
    assert scan.POLICY["sources"] == ["MONITORED", "STOCK_SIGNAL", "QUOTE_ONLY_TOP_UP", "BROAD_JUMP",
                                      "UNUSUAL_PARTICIPATION", "RETAINED"]
