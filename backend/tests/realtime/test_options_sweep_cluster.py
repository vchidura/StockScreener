"""G106 F-SWEEP (D3) + F-BLOCK (D4) (Nov 23): sweep-like call / put clusters and large single prints on the streamed
contracts, RECORD only, behind REALTIME_V3_SWEEP_CLUSTER (OFF / RECORD). OFF returns at once (no read, no line); RECORD
logs one SWEEP_CLUSTER_RECORD line per window; ON and anything else stop the window service at start; it never fails
the window."""
from __future__ import annotations

import inspect
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime import advanced_options_gsqueeze as gs
from realtime import advanced_options_sweep_cluster as sw
from realtime.advanced_options_f0dte import F0DTETally

UTC = timezone.utc
SWITCH = sw.SWEEP_CLUSTER_SETTING
SESSION = date(2026, 11, 19)
OPEN = datetime(2026, 11, 19, 14, 30, tzinfo=UTC)
CLOSE = datetime(2026, 11, 19, 21, 0, tzinfo=UTC)
CUTOFF = datetime(2026, 11, 19, 19, 30, tzinfo=UTC)
POLICY = sw.SweepClusterPolicy()


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)


def contract(strike, kind="C", *, name="AVGO", days=1, instrument=None):
    expiry = SESSION + timedelta(days=days)
    return sw.WatchedContract(instrument_id=instrument or int(strike * 10) + (0 if kind == "C" else 1), contract_id=1,
                              catalog_version_id=1,
                              contract_ticker=f"O:{name}{expiry:%y%m%d}{kind}{int(strike * 1000):08d}",
                              underlyer=name, call_put=kind, strike=Decimal(str(strike)), expiration_date=expiry)


CALL = contract(362.5)                     # 0.7% OTM call
PUT = contract(355, "P")                   # 1.4% OTM put
QUIET = contract(365)                      # 10 contracts in the window: below the floor
FAR = contract(420)                        # 16.7% OTM: outside the band
LEAP = contract(360, "P", days=40)         # 40 DTE: every DTE is in scope
CONTRACTS = (CALL, PUT, QUIET, FAR, LEAP)
SPOT = {"AVGO": Decimal("360")}
# 59 windows before 19:30 (14:35-19:25); volumes before this window are spread over them.
VOLUMES = {CALL.contract_ticker: 6_500, PUT.contract_ticker: 3_600, QUIET.contract_ticker: 2_000,
           FAR.contract_ticker: 9_000, LEAP.contract_ticker: 1_700}
PREVIOUS = {CALL.contract_ticker: 6_000, PUT.contract_ticker: 3_000, QUIET.contract_ticker: 1_990,
            FAR.contract_ticker: 1_000, LEAP.contract_ticker: 1_200}


def tally(ask=147_500, bid=500, volume=600, trades=42, inside=0):
    return F0DTETally(trades=trades, volume=volume, premium=Decimal(ask + bid + inside), ask_premium=Decimal(ask),
                      bid_premium=Decimal(bid), inside_premium=Decimal(inside), last_price=Decimal("3.15"))


def window(*, previous=True, tallies=None, stats=None, blocks=None, spot_before=Decimal("359.0"), quotes=None,
           read_error=None, cutoff=CUTOFF):
    seen = {"journal": []}

    def read_tallies(selected, block_only=()):
        seen["journal"].append([item.contract_ticker for item in selected])
        seen.setdefault("block_only", []).append(list(block_only))
        if read_error is not None:
            raise read_error
        found = tallies if tallies is not None else {CALL.contract_ticker: tally()}
        exchanges = stats if stats is not None else {
            key: gs.ExchangeStats(prints=40, exchanges=17, max_exchanges_in_span=16) for key in found}
        return found, exchanges, blocks or {}, {"events_read": 10, "read_ms": 1.0, "budget_skipped": []}

    document = sw.run_window(
        session_date=SESSION, cutoff=cutoff, window_id="w", contracts=CONTRACTS, spot=SPOT, volumes=VOLUMES,
        incomplete=set(),
        quotes=quotes if quotes is not None else {CALL.instrument_id: (3.1, 3.2), PUT.instrument_id: (2.0, 2.1)},
        previous=None if not previous else {"volumes": PREVIOUS, "spots": {"AVGO": spot_before},
                                            "committed_at": cutoff - timedelta(minutes=5)},
        committed_at=cutoff, read_tallies=read_tallies, session_bounds=(OPEN, CLOSE))
    return document, seen


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD")])
def test_mode_values(raw, expected):
    assert sw.sweep_cluster_mode({} if raw is None else {SWITCH: raw}).value == expected


@pytest.mark.parametrize("raw", ["ON", "on", "SHADOW", "1"])
def test_on_and_any_other_value_are_refused(raw):
    with pytest.raises(ValueError, match=SWITCH):
        sw.sweep_cluster_mode({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        sw.prepare_sweep_cluster({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        sw.parse_sweep_cluster_mode(2)


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch, capsys):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    for bad in ("ON", "YES"):
        monkeypatch.setenv(SWITCH, bad)
        with pytest.raises(ValueError, match=SWITCH):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    monkeypatch.setenv(SWITCH, "OFF")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    assert "SWEEP_CLUSTER_SETTING" not in capsys.readouterr().err
    monkeypatch.setenv(SWITCH, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    assert capsys.readouterr().err.count("SWEEP_CLUSTER_SETTING ") == 1


def test_the_window_records_after_g_squeeze():
    from realtime import advanced_options_p8_window as window_module

    source = inspect.getsource(window_module.build_and_run_p8_serial_window)
    run = source.index("report = orchestrator.run_window(binding.window_id)")
    call_at = source.index("record_sweep_clusters(")
    assert run < source.index("record_gsqueeze(") < call_at < source.index(
        "if started.enabled != frozenset(runners):")


def test_off_returns_at_once_and_touches_nothing(capsys):
    class Explodes:
        def __getattr__(self, name):
            raise AssertionError(f"touched {name}")

    for environ in ({}, {SWITCH: ""}, {SWITCH: "OFF"}):
        assert sw.record_sweep_clusters(provider=Explodes(), binding=Explodes(), rolling=Explodes(), marks=Explodes(),
                                        reference=Explodes(), flow_environment=Explodes(), barrier_offset=None,
                                        cutoff=CUTOFF, environ=environ) is None
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_an_invalid_value_inside_a_window_is_treated_as_off(capsys):
    assert sw.record_sweep_clusters(provider=None, binding=None, rolling=None, marks=None, reference=None,
                                    flow_environment=None, barrier_offset=None, cutoff=CUTOFF,
                                    environ={SWITCH: "ON"}) is None
    assert capsys.readouterr().err == ""


def test_policy_is_hashed_and_record_only():
    document, sha = sw.policy()
    assert len(sha) == 64 and document["applied"] is False and document["execution_permission"] is False
    assert document["sweep_min_exchanges"] == 3 and document["sweep_span_ms"] == 1000
    assert document["max_journal_contracts"] == 8 and document["journal_budget_seconds"] == 0.5
    assert (document["block_min_size_index"], document["block_min_size_stock"]) == (250, 200)
    assert (document["block_min_premium_index"], document["block_min_premium_stock"]) == (250_000, 100_000)
    assert document["detectors"] == ["F-SWEEP (D3)", "F-BLOCK (D4)"]
    assert set(document["reasons"]) <= set(document) | {"min_window_volume", "min_window_premium",
                                                        "min_bought_premium", "block_min_size", "block_min_premium",
                                                        "block_stage_one"}


# ---- pure parts -------------------------------------------------------------------------------------------------------

def test_side_and_direction():
    assert sw.side_of("C", "BOUGHT") == "CALL_BOUGHT" and sw.side_of("P", "SOLD") == "PUT_SOLD"
    assert sw.side_of("C", "UNCLEAR") is None


def test_stage_one_keeps_calls_and_puts_of_every_dte_inside_the_band():
    candidates, counts = sw.stage_one(
        CONTRACTS, session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES,
        previous=PREVIOUS, gap_seconds=300.0, incomplete=set(),
        mids={CALL.instrument_id: 3.15, PUT.instrument_id: 2.05}, policy_value=POLICY)
    # CALL: 500 vs 6,000 / 59; PUT: 600 vs 3,000 / 59; LEAP (40 DTE put): 500 vs 1,200 / 59; QUIET: 10 < floor; FAR:
    # outside the band.
    assert [item["contract"] for item in candidates] == [CALL, PUT, LEAP]  # by estimated premium (LEAP unmarked: 0)
    assert counts["in_scope"] == 4 and counts["in_scope_calls"] == 2 and counts["in_scope_puts"] == 2
    assert counts["outside_band"] == 1 and counts["below_floor"] == 1 and counts["passed"] == 3
    assert counts["passed_calls"] == 1 and counts["passed_puts"] == 2 and counts["prior_windows"] == 59
    assert counts["passed_sweep_rule"] == 3 and counts["passed_block_rule"] == 3 and counts["journal_block_only"] == 0
    assert candidates[0]["rules"] == ["SWEEP", "BLOCK"]
    put = candidates[1]
    assert put["otm_pct"] == pytest.approx(1.389, abs=0.001) and put["estimate"] == 600
    capped, counts = sw.stage_one(
        CONTRACTS, session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES,
        previous=PREVIOUS, gap_seconds=300.0, incomplete=set(), mids={},
        policy_value=sw.SweepClusterPolicy(max_journal_contracts=1))
    assert len(capped) == 1 and counts["journal"] == 1 and counts["passed"] == 3
    none, counts = sw.stage_one(CONTRACTS, session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT,
                                volumes=VOLUMES, previous=None, gap_seconds=None, incomplete=set(), mids={},
                                policy_value=POLICY)
    assert none == [] and counts["no_previous"] == 4


def test_stage_one_drops_cheap_and_ordinary_contracts():
    _none, counts = sw.stage_one(
        (CALL,), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES,
        previous=PREVIOUS, gap_seconds=300.0, incomplete=set(), mids={CALL.instrument_id: 0.05}, policy_value=POLICY)
    assert counts["below_premium"] == 1
    _none, counts = sw.stage_one(
        (CALL,), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT,
        volumes={CALL.contract_ticker: 60_000}, previous={CALL.contract_ticker: 59_500}, gap_seconds=300.0,
        incomplete=set(), mids={}, policy_value=POLICY)
    assert counts["below_multiple"] == 1  # 500 vs ~1,000 per window: no burst, no excess


def test_a_volume_jump_passes_on_the_block_rule_after_the_sweep_passes():
    busy = contract(360, name="AVGO")
    volumes = {**VOLUMES, busy.contract_ticker: 61_000}
    previous = {**PREVIOUS, busy.contract_ticker: 59_000}  # 2,000 vs ~1,000 per window: 2x, an excess of ~1,000
    candidates, counts = sw.stage_one(
        (busy, CALL), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=volumes,
        previous=previous, gap_seconds=300.0, incomplete=set(), mids={busy.instrument_id: 5.0, CALL.instrument_id: 3.15},
        policy_value=POLICY)
    # The block-only pass has the larger estimated premium ($1.0M vs $157k) and still reads after the sweep pass.
    assert [item["contract"] for item in candidates] == [CALL, busy]
    assert candidates[1]["rules"] == ["BLOCK"] and counts["journal_block_only"] == 1
    capped, counts = sw.stage_one(
        (busy, CALL), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=volumes,
        previous=previous, gap_seconds=300.0, incomplete=set(), mids={}, policy_value=sw.SweepClusterPolicy(
            max_journal_contracts=1))
    assert [item["contract"] for item in capped] == [CALL] and counts["journal_block_only"] == 0



def test_block_only_passes_need_2x_the_baseline_and_take_at_most_two_slots():
    jumps = [contract(350 + step, name="AVGO") for step in range(4)]
    volumes = {item.contract_ticker: 61_000 for item in jumps}
    previous = {item.contract_ticker: 59_000 for item in jumps}           # 2,000 vs 1,000: 2x, block-only
    flat = contract(345, name="AVGO")
    volumes[flat.contract_ticker], previous[flat.contract_ticker] = 80_500, 79_000  # 1,500 vs ~1,317: 1.1x
    candidates, counts = sw.stage_one(
        (*jumps, flat), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=volumes,
        previous=previous, gap_seconds=300.0, incomplete=set(), mids={}, policy_value=POLICY)
    assert counts["passed_block_rule"] == 4 and counts["below_multiple"] == 1
    assert len(candidates) == 2 and counts["journal_block_only"] == 2 and counts["journal"] == 2

def test_contract_verdicts_bought_sold_and_the_sweep_span():
    candidate = {"contract": CALL, "dte": 1, "otm_pct": 0.694, "estimate": 500.0, "day_volume": 6_500}
    put_candidate = {"contract": PUT, "dte": 1, "otm_pct": 1.389, "estimate": 600.0, "day_volume": 3_600}
    (bought,) = sw.evaluate_contracts([candidate], {CALL.contract_ticker: tally()},
                                      {CALL.contract_ticker: gs.ExchangeStats(42, 17, 16)}, prints_reason=None,
                                      prior_windows=59, quotes={CALL.instrument_id: (3.1, 3.2)}, policy_value=POLICY)
    assert bought["verdict"] == sw.SWEEP_CLUSTER and bought["side"] == "CALL_BOUGHT"
    assert bought["direction"] == sw.BULLISH and bought["cutoff_ask"] == 3.2 and bought["max_exchanges_1s"] == 16
    (sold,) = sw.evaluate_contracts([put_candidate], {PUT.contract_ticker: tally(ask=1_000, bid=90_000, volume=600)},
                                    {PUT.contract_ticker: gs.ExchangeStats(42, 6, 4)}, prints_reason=None,
                                    prior_windows=59, quotes={}, policy_value=POLICY)
    assert sold["verdict"] == sw.SWEEP_CLUSTER and sold["side"] == "PUT_SOLD" and sold["direction"] == sw.BULLISH
    (narrow,) = sw.evaluate_contracts([candidate], {CALL.contract_ticker: tally()},
                                      {CALL.contract_ticker: gs.ExchangeStats(42, 2, 2)}, prints_reason=None,
                                      prior_windows=59, quotes={}, policy_value=POLICY)
    assert narrow["verdict"] == sw.REJECTED and narrow["reasons"] == ["SWC_NOT_MULTI_EXCHANGE"]
    (weak,) = sw.evaluate_contracts([candidate], {CALL.contract_ticker: tally(ask=20_000, volume=150, trades=3)}, {},
                                    prints_reason=None, prior_windows=59, quotes={}, policy_value=POLICY)
    assert weak["reasons"] == ["SWC_NOT_MULTI_EXCHANGE", "SWC_AGGRESSOR_UNCLEAR", "SWC_SURGE_BELOW",
                               "SWC_PREMIUM_BELOW", "SWC_FEW_PRINTS"]
    (budget,) = sw.evaluate_contracts([candidate], {}, {}, prints_reason=None, prior_windows=59, quotes={},
                                      policy_value=POLICY, skipped=[CALL.contract_ticker])
    assert budget["reasons"] == ["SWC_JOURNAL_BUDGET"]


def test_names_net_the_two_directions():
    bull = {"verdict": sw.SWEEP_CLUSTER, "underlyer": "AVGO", "direction": sw.BULLISH, "aggressor": "BOUGHT",
            "ask_premium": 150_000, "bid_premium": 0, "side": "CALL_BOUGHT", "contract": "c"}
    bear = {"verdict": sw.SWEEP_CLUSTER, "underlyer": "AVGO", "direction": sw.BEARISH, "aggressor": "BOUGHT",
            "ask_premium": 100_000, "bid_premium": 0, "side": "PUT_BOUGHT", "contract": "p"}
    (mixed,) = sw.evaluate_names([bull, bear], spot=SPOT, spot_before={"AVGO": Decimal("359")}, policy_value=POLICY)
    assert mixed["direction"] == sw.MIXED and mixed["stock_agrees"] is None and mixed["by_side"] == {
        "CALL_BOUGHT": 1, "PUT_BOUGHT": 1}
    (up,) = sw.evaluate_names([bull], spot=SPOT, spot_before={"AVGO": Decimal("359")}, policy_value=POLICY)
    assert up["direction"] == sw.BULLISH and up["move_5m_bp"] == pytest.approx(27.9, abs=0.1) and up["stock_agrees"]
    (against,) = sw.evaluate_names([bull], spot=SPOT, spot_before={"AVGO": Decimal("361")}, policy_value=POLICY)
    assert against["stock_agrees"] is False


# ---- the window -------------------------------------------------------------------------------------------------------

def test_a_bought_call_sweep_is_recorded_with_its_side_and_the_stock_move():
    document, seen = window()
    assert seen["journal"] == [[CALL.contract_ticker, PUT.contract_ticker, LEAP.contract_ticker]]
    assert document["status"] == "OK" and document["clusters"] == 1 and document["bullish"] == ["AVGO"]
    assert document["by_side"] == {"CALL_BOUGHT": 1, "CALL_SOLD": 0, "PUT_BOUGHT": 0, "PUT_SOLD": 0}
    assert document["rejected"] == {"SWC_PRINTS_UNAVAILABLE": 2}
    (name,) = document["names"]
    assert name["stock_agrees"] is True and name["contracts"] == [CALL.contract_ticker]
    assert document["applied"] is False and document["execution_permission"] is False


def test_a_put_bought_sweep_is_bearish():
    document, _ = window(tallies={PUT.contract_ticker: tally(ask=120_000, bid=0, volume=600)},
                         spot_before=Decimal("361"))
    assert document["bearish"] == ["AVGO"] and document["by_side"]["PUT_BOUGHT"] == 1
    assert document["names"][0]["stock_agrees"] is True


def test_no_previous_reads_no_journal_and_a_journal_failure_is_a_reason():
    document, seen = window(previous=False)
    assert document["status"] == "NO_PREVIOUS_CHECKPOINT" and seen["journal"] == []
    document, _ = window(read_error=gs.SqueezePrintsUnavailable("JOURNAL_FILE_MISSING"))
    assert document["journal"]["reason"] == "JOURNAL_FILE_MISSING" and document["clusters"] == 0
    assert document["contracts"][0]["reasons"] == ["SWC_PRINTS_UNAVAILABLE"]


def test_outside_the_entry_time_nothing_is_read():
    document, seen = window(cutoff=OPEN + timedelta(minutes=10))
    assert document["status"] == "OUTSIDE_TIME" and seen == {"journal": []}


def test_the_window_passes_the_block_only_contracts_to_the_read():
    document, seen = window()
    assert seen["block_only"] == [[]]  # every candidate passed the sweep rule
    assert document["stage1"]["journal_block_only"] == 0


# ---- F-BLOCK (pure) ------------------------------------------------------------------------------------------------

def _events(rows):
    from realtime.advanced_options_f0dte import JournalEvent

    events, exchanges = [], {}
    for offset, (kind, ms, price, size, bid, ask, codes, exchange) in enumerate(rows, 1):
        if kind == "Q":
            events.append(JournalEvent(offset=offset, kind="Q", ms=ms, bid=Decimal(bid), ask=Decimal(ask)))
        else:
            events.append(JournalEvent(offset=offset, kind="T", ms=ms, price=Decimal(price), size=size,
                                       conditions=tuple(codes)))
            exchanges[offset] = exchange
    return events, exchanges


class _Semantics:
    def classify(self, conditions):
        return SimpleNamespace(known=True, volume_eligible=7 not in conditions, is_multi_leg=99 in conditions,
                               is_cross=88 in conditions, is_floor=False)


def test_largest_prints_places_each_print_against_the_quote_before_its_millisecond():
    events, exchanges = _events([
        ("Q", 1_000, None, None, "2.00", "2.10", (), None),
        ("T", 2_000, "2.10", 300, None, None, (1,), 4),      # at the ask: 300 x 2.10
        ("T", 2_100, "2.15", 500, None, None, (1,), 5),      # through the ask: the largest bought print
        ("T", 2_200, "2.12", 900, None, None, (99,), 6),     # multi-leg: never a block
        ("T", 2_300, "2.12", 900, None, None, (88,), 6),     # cross: never a block
        ("T", 2_400, "2.12", 900, None, None, (7,), 6),      # not volume-eligible
        ("T", 2_500, "2.05", 900, None, None, (1,), 6),      # inside the quote
        ("Q", 3_000, None, None, "1.95", "2.05", (), None),
        ("T", 3_000, "2.00", 700, None, None, (1,), 7),      # same millisecond as the quote: placed on 2.00 / 2.10
        ("T", 3_500, "1.95", 200, None, None, (1,), 8),      # at the new bid
        ("T", 9_500, "1.90", 999, None, None, (1,), 9),      # quote 6.5 s old: stale, not placed
        ("T", 20_000, "3.00", 999, None, None, (1,), 9),     # after the window
    ])
    best = sw.largest_prints(events, exchanges, start_ms=1_500, end_ms=10_000, multiplier=100,
                             semantics=_Semantics(), stale_quote_ms=5_000)
    assert best["ASK"] == {"size": 500, "price": 2.15, "premium": 107500.0, "ms": 2_100, "bid": 2.0, "ask": 2.1,
                           "quote_age_ms": 1_100, "through": True, "exchange": 5}
    # 700 at 2.00 in the quote's own millisecond is at the OLD bid (2.00 / 2.10): the largest sold print.
    assert best["BID"]["size"] == 700 and best["BID"]["through"] is False and best["BID"]["bid"] == 2.0
    assert sw.largest_prints([], {}, start_ms=0, end_ms=1, multiplier=100, semantics=None, stale_quote_ms=5_000) == {}


def _print(size, price):
    return {"size": size, "price": price, "premium": size * price * 100, "ms": 1_763_580_000_000,
            "bid": price - 0.05, "ask": price, "quote_age_ms": 10, "through": False, "exchange": 4}


def test_blocks_need_the_tier_s_size_and_premium():
    put_candidate = {"contract": PUT, "dte": 1, "otm_pct": 1.389, "estimate": 600.0, "day_volume": 3_600,
                     "rules": ["SWEEP", "BLOCK"]}
    spy_put = contract(650, "P", name="SPY")
    spy_candidate = {"contract": spy_put, "dte": 1, "otm_pct": 1.0, "estimate": 900.0, "day_volume": 9_000,
                     "rules": ["BLOCK"]}
    blocks = {PUT.contract_ticker: {"ASK": _print(250, 4.2), "BID": _print(150, 9.0)},
              spy_put.contract_ticker: {"ASK": _print(400, 5.0)}}
    found, counts = sw.evaluate_blocks(
        [put_candidate, spy_candidate], blocks, {PUT.contract_ticker: tally(volume=600)}, cutoff=CUTOFF,
        quotes={PUT.instrument_id: (4.1, 4.2)}, spot=SPOT, spot_before={"AVGO": Decimal("361")}, policy_value=POLICY)
    # AVGO put bought: 250 x $420 = $105k >= $100k and >= 200 contracts; its bid side 150 < 200. SPY: 400 contracts but
    # $200k < $250k.
    assert counts == {"sides_with_print": 3, "below_size": 1, "below_premium": 1, "blocks": 1}
    (block,) = found
    assert block["detector"] == "F-BLOCK (D4)" and block["side"] == "PUT_BOUGHT" and block["direction"] == sw.BEARISH
    assert block["premium"] == 105_000 and block["share_of_window_volume"] == pytest.approx(0.417, abs=0.001)
    assert block["stock_agrees"] is True and block["cutoff_ask"] == 4.2 and block["verdict"] == sw.BLOCK


def test_a_block_is_on_the_line_with_both_detector_ids():
    big = {"size": 400, "price": 3.2, "premium": 128_000.0, "ms": int(CUTOFF.timestamp() * 1000) - 60_000,
           "bid": 3.1, "ask": 3.2, "quote_age_ms": 5, "through": False, "exchange": 11}
    document, _ = window(blocks={CALL.contract_ticker: {"ASK": big}})
    assert document["detectors"] == ["F-SWEEP (D3)", "F-BLOCK (D4)"]
    assert document["block_count"] == 1 and document["block_by_side"]["CALL_BOUGHT"] == 1
    block = document["blocks"][0]
    assert block["detector"] == "F-BLOCK (D4)" and block["at"].startswith("2026-11-19T19:29")
    assert document["contracts"][0]["detector"] == "F-SWEEP (D3)" and document["clusters"] == 1
    document, _ = window(blocks={CALL.contract_ticker: {"ASK": big}},
                         read_error=gs.SqueezePrintsUnavailable("JOURNAL_FILE_MISSING"))
    assert document["block_count"] == 0


# ---- the journal read: one pass per contract (G-SQUEEZE's read + the largest prints) ------------------------------

def test_the_one_pass_read_tallies_a_put_and_finds_its_largest_print(tmp_path):
    generation = uuid5(NAMESPACE_URL, "journal")
    start = CUTOFF - timedelta(minutes=5)
    ms = int(start.timestamp() * 1000)
    path = tmp_path / "options.sqlite"
    connection = sqlite3.connect(path)
    connection.executescript(
        "CREATE TABLE journal_metadata (singleton INTEGER PRIMARY KEY CHECK (singleton = 1), "
        "journal_generation TEXT NOT NULL, schema_version INTEGER NOT NULL, created_at TEXT NOT NULL);"
        "CREATE TABLE normalized_events (event_offset INTEGER PRIMARY KEY AUTOINCREMENT, instrument_id INTEGER NOT NULL,"
        " event_kind TEXT NOT NULL, source_timestamp INTEGER NOT NULL, price_text TEXT, size_text TEXT, bid_text TEXT,"
        " ask_text TEXT, conditions_json TEXT NOT NULL, exchange INTEGER);"
        "CREATE INDEX idx_normalized_event_instrument_time ON normalized_events (instrument_id, source_timestamp,"
        " event_offset);")
    connection.execute("INSERT INTO journal_metadata VALUES (1, ?, 1, 'x')", (str(generation),))
    i = PUT.instrument_id
    connection.executemany(
        "INSERT INTO normalized_events (instrument_id,event_kind,source_timestamp,price_text,size_text,bid_text,"
        "ask_text,conditions_json,exchange) VALUES (?,?,?,?,?,?,?,?,?)", [
            (i, "Q", ms - 30_000, None, None, "1.00", "1.10", "[]", None),   # in the 60 s lookback, superseded
            (i, "Q", ms + 500, None, None, "2.00", "2.10", "[]", None),
            (i, "T", ms + 1_000, "2.00", "200", None, None, "[1]", 1),
            (i, "T", ms + 1_100, "2.00", "200", None, None, "[1]", 2),
            (i, "Q", ms + 1_200, None, None, "2.00", "2.10", "[]", None),
            (i, "T", ms + 1_300, "1.95", "600", None, None, "[1]", 3),   # through the bid: $117k, 600 contracts
        ])
    connection.commit()
    connection.close()
    tallies, stats, blocks, read = sw.read_contract_tallies(
        path, contracts=(PUT, CALL), window_start=start, window_end=CUTOFF, barrier_offset=None,
        journal_generation=generation, semantics=_Semantics(), policy_value=POLICY)
    put = tallies[PUT.contract_ticker]
    assert put.bid_premium == Decimal("197000.00") and put.ask_premium == 0 and put.trades == 3
    assert stats[PUT.contract_ticker].max_exchanges_in_span == 3
    assert gs.classify_aggressor(put, index=False, policy_value=POLICY) == "SOLD"
    assert blocks[PUT.contract_ticker]["BID"]["size"] == 600 and blocks[PUT.contract_ticker]["BID"]["through"]
    assert blocks[PUT.contract_ticker]["BID"]["exchange"] == 3 and "ASK" not in blocks[PUT.contract_ticker]
    assert blocks[CALL.contract_ticker] == {} and read["events_read"] == 6 and read["budget_skipped"] == []
    with pytest.raises(gs.SqueezePrintsUnavailable, match="JOURNAL_GENERATION_MISMATCH"):
        sw.read_contract_tallies(path, contracts=(PUT,), window_start=start, window_end=CUTOFF, barrier_offset=None,
                                 journal_generation=uuid5(NAMESPACE_URL, "other"), policy_value=POLICY)
    with pytest.raises(gs.SqueezePrintsUnavailable, match="JOURNAL_FILE_MISSING"):
        sw.read_contract_tallies(tmp_path / "missing.sqlite", contracts=(PUT,), window_start=start, window_end=CUTOFF,
                                 barrier_offset=None, journal_generation=None, policy_value=POLICY)
    spent = sw.SweepClusterPolicy(journal_budget_seconds=0.0)
    tallies, _stats, blocks, read = sw.read_contract_tallies(
        path, contracts=(PUT, CALL), window_start=start, window_end=CUTOFF, barrier_offset=None,
        journal_generation=None, semantics=_Semantics(), policy_value=spent)
    assert tallies == {} and blocks == {} and read["budget_skipped"] == [PUT.contract_ticker, CALL.contract_ticker]
    # Block-only contracts (read last) run under their own, shorter budget: spent, they are skipped; the rest is read.
    tallies, _stats, blocks, read = sw.read_contract_tallies(
        path, contracts=(PUT, CALL), window_start=start, window_end=CUTOFF, barrier_offset=None,
        journal_generation=None, semantics=_Semantics(),
        policy_value=sw.SweepClusterPolicy(block_only_budget_seconds=0.0),
        block_only=[CALL.contract_ticker])
    assert list(tallies) == [PUT.contract_ticker] and read["budget_skipped"] == [CALL.contract_ticker]


# ---- the hook ---------------------------------------------------------------------------------------------------------

def test_record_never_fails_the_window(capsys):
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(session_date=SESSION),
                                                         activity_selection=None))
    result = sw.record_sweep_clusters(provider=None, binding=binding, rolling=None, marks=(), reference=None,
                                      flow_environment=None, barrier_offset=None, cutoff=CUTOFF, window_id="w",
                                      environ={SWITCH: "RECORD"})
    assert result == {"status": "RECORD_FAILED"}
    line = capsys.readouterr().err.strip()
    assert line.startswith("SWEEP_CLUSTER_RECORD_FAILED ")
    document = json.loads(line.split(" ", 1)[1])
    assert document["status"] == "RECORD_FAILED" and document["session"] == str(SESSION)


def test_record_logs_one_line_from_the_window_inputs(capsys, monkeypatch):
    row = lambda c: SimpleNamespace(call_put=c.call_put, instrument_id=c.instrument_id, contract_id=1,  # noqa: E731
                                    catalog_version_id=1, contract_ticker=c.contract_ticker, underlyer=c.underlyer,
                                    strike=c.strike, expiration_date=c.expiration_date, multiplier=100)
    binding = SimpleNamespace(enrollment=SimpleNamespace(
        control_plane=SimpleNamespace(session_date=SESSION, cohort_id="c"),
        activity_selection=SimpleNamespace(contracts=[row(c) for c in CONTRACTS])))
    monkeypatch.setattr(gs, "read_previous", lambda *a, **k: {"volumes": PREVIOUS, "spots": {"AVGO": Decimal("359")},
                                                               "committed_at": CUTOFF - timedelta(minutes=5)})
    monkeypatch.setattr(sw, "_session_bounds", lambda session: (OPEN, CLOSE))
    rolling = SimpleNamespace(underlying_ticks=[SimpleNamespace(ticker="AVGO", evidence=SimpleNamespace(price=360))],
                              contract_volumes=[], committed_at=CUTOFF, state_id="s")
    result = sw.record_sweep_clusters(provider=None, binding=binding, rolling=rolling, marks=(), reference=None,
                                      flow_environment=None, barrier_offset=None, cutoff=CUTOFF, window_id="w",
                                      environ={SWITCH: "RECORD"})
    assert result["status"] == "OK" and result["clusters"] == 0
    line = capsys.readouterr().err.strip()
    assert line.startswith("SWEEP_CLUSTER_RECORD {")
    document = json.loads(line.split(" ", 1)[1])
    assert document["stage1"]["baseline_incomplete"] == 4 and document["total_seconds"] >= 0
    assert document["detectors"] == ["F-SWEEP (D3)", "F-BLOCK (D4)"] and document["block_count"] == 0


def test_the_line_fits_docker_s_limit():
    from realtime.advanced_options_levels import render_line

    document, _ = window()
    document["contracts"] = document["contracts"] * 40
    document["names"] = document["names"] * 60
    document["blocks"] = [{"detector": "F-BLOCK (D4)", "contract": "x" * 40, "premium": 1}] * 300
    line = render_line(sw.SWEEP_CLUSTER_RECORD_EVENT, document, sw.LINE_BYTE_LIMIT)
    assert len(line.encode("utf-8")) <= sw.LINE_BYTE_LIMIT
