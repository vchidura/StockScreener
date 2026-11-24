from datetime import date, datetime, timezone
from uuid import UUID

import pytest

from realtime.options_tide_read import TideCache, build_tide, tide_from_events_cursor

COHORT = UUID("11111111-1111-1111-1111-111111111111")
NOW = datetime(2026, 11, 23, 15, 0, tzinfo=timezone.utc)
FIRST, SECOND = 1795530600, 1795530900


def row(bucket, right, side, premium, contracts, prints=1, newest=NOW):
    return (bucket, right, side, premium, contracts, prints, newest)


def test_net_is_ask_minus_bid_for_calls_and_for_puts():
    tide = build_tide([
        row(FIRST, "C", "AT_OR_ABOVE_ASK", 15000, 100), row(FIRST, "C", "AT_OR_BELOW_BID", 10000, 60),
        row(FIRST, "P", "AT_OR_ABOVE_ASK", 10000, 50), row(FIRST, "P", "AT_OR_BELOW_BID", 20000, 90),
    ])
    first = tide["buckets"][0]
    assert (first["call_net_premium"], first["put_net_premium"]) == (5000.0, -10000.0)
    # volume: (100 - 60) more calls at the ask, (50 - 90) more puts at the ask -> 40 - (-40)
    assert first["cumulative_net_volume"] == 80
    assert tide["totals"]["premium_in_net_fraction"] == 1.0 and tide["totals"]["prints_in_net"] == 4


def test_running_totals_follow_the_buckets_in_time_order():
    tide = build_tide([
        row(SECOND, "C", "AT_OR_BELOW_BID", 3000, 10), row(FIRST, "C", "AT_OR_ABOVE_ASK", 5000, 20),
        row(SECOND, "P", "AT_OR_ABOVE_ASK", 2000, 5),
    ])
    assert [bucket["time"] for bucket in tide["buckets"]] == [FIRST, SECOND]
    assert [bucket["cumulative_call_net_premium"] for bucket in tide["buckets"]] == [5000.0, 2000.0]
    assert [bucket["cumulative_put_net_premium"] for bucket in tide["buckets"]] == [0.0, 2000.0]
    assert [bucket["cumulative_net_volume"] for bucket in tide["buckets"]] == [20, 5]
    assert tide["totals"]["net_volume"] == 5


def test_prints_outside_the_net_are_reported_and_not_summed():
    tide = build_tide([
        row(FIRST, "C", "AT_OR_ABOVE_ASK", 6000, 10),
        row(FIRST, "C", "INSIDE_SPREAD", 3000, 10), row(FIRST, "P", "MULTI_LEG", 2000, 10),
        row(FIRST, "P", "NO_QUOTE", 1000, 10), row(FIRST, None, "AT_OR_ABOVE_ASK", 500, 1),
    ])
    totals = tide["totals"]
    assert totals["call_net_premium"] == 6000.0 and totals["put_net_premium"] == 0.0
    assert (totals["premium_inside_spread"], totals["premium_multi_leg"], totals["premium_other"]) == (3000.0, 2000.0, 1500.0)
    assert totals["premium_in_net_fraction"] == pytest.approx(6000 / 12500, abs=1e-4)
    assert (totals["prints"], totals["prints_in_net"]) == (5, 1)
    assert tide["observed_through"] == NOW.isoformat()


class Cursor:
    def __init__(self, answers):
        self.answers, self.executed = list(answers), []

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetchall(self):
        return self.answers.pop(0)

    def fetchone(self):
        rows = self.answers.pop(0)
        return rows[0] if rows else None


def test_read_stays_on_the_cohort_and_the_session_of_its_newest_print():
    cursor = Cursor([[("QQQ",), ("SPY",)], [(date(2026, 11, 23),)], [row(FIRST, "C", "AT_OR_ABOVE_ASK", 100, 1)]])
    result = tide_from_events_cursor(cursor, cohort_id=COHORT, underlyer="SPY", available_by=NOW)
    assert result["available"] is True and result["session_date"] == "2026-11-23"
    assert result["underlyers"] == ["QQQ", "SPY"] and result["bucket_seconds"] == 300
    sql, params = cursor.executed[-1]
    assert params[2:] == (str(COHORT), "SPY", datetime(2026, 11, 23, tzinfo=timezone.utc), NOW, date(2026, 11, 23))
    assert "trade_treatment='INCLUDED' AND revision=1" in sql and "cohort_id=%s AND underlyer=%s" in sql
    assert all("cohort_id=%s" in statement for statement, _ in cursor.executed)


def test_an_underlying_without_stored_prints_is_unavailable_not_an_error():
    result = tide_from_events_cursor(Cursor([[("SPY",)], []]), cohort_id=COHORT, underlyer="XLF", available_by=NOW)
    assert result["available"] is False and result["reason"] == "NO_STORED_PRINTS" and result["buckets"] == []
    unclassified = tide_from_events_cursor(
        Cursor([[("SPY",)], [(date(2026, 11, 23),)], [row(FIRST, "C", "INSIDE_SPREAD", 100, 1)]]),
        cohort_id=COHORT, underlyer="SPY", available_by=NOW)
    assert unclassified["available"] is False and unclassified["reason"] == "NO_CLASSIFIED_PRINTS"


def test_cache_answers_again_within_its_window_and_reloads_after_it():
    clock, loads = [0.0], []

    def load():
        loads.append(1)
        return len(loads)

    cache = TideCache(clock=lambda: clock[0], seconds=60, entries=2)
    assert cache.get(("c", "SPY"), load) == 1 and cache.get(("c", "SPY"), load) == 1
    clock[0] = 61
    assert cache.get(("c", "SPY"), load) == 2
    cache.get(("c", "QQQ"), load)
    cache.get(("c", "IWM"), load)
    assert len(cache._values) == 2


def test_levels_only_keeps_the_levels_and_drops_the_tables():
    from realtime.options_exposure_read import levels_only

    read = {"contract": "options-exposure-read-v1", "available": True, "reason": None, "underlyer": "SPY", "spot": "700",
            "levels": {"regime_at_spot": "POSITIVE_GAMMA", "flip_spot": "690"}, "observed_at": "2026-11-23T20:55:00+00:00",
            "strikes": [1, 2], "expiries": [3], "grid": [[0, 0, 1, 1]], "largest_levels": [], "totals": {"net": 1}}
    small = levels_only(read)
    assert small["levels"] == read["levels"] and small["spot"] == "700" and small["available"] is True
    assert not {"strikes", "expiries", "grid", "largest_levels", "totals"} & set(small)
    assert levels_only({"available": False, "reason": "NO_CHAIN_CAPTURE"}) == {"available": False, "reason": "NO_CHAIN_CAPTURE"}
