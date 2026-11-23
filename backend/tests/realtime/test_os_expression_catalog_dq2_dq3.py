"""G106 DQ2 + DQ3 step 1 (Nov 21 2026): the chain expression catalog and the cost-aware OS expression ranking
(realtime/advanced_options_os_expression_catalog.py; design docs/g106/G106_DQ2_DQ3_DESIGN_20261121.md). Pure, no DB."""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from realtime import advanced_options_os_expression_catalog as cat

UTC = timezone.utc
CUTOFF = datetime(2026, 11, 16, 18, 0, tzinfo=UTC)   # Monday Nov 16, exchange date Nov 16
EXP = date(2026, 11, 27)                             # 11 DTE: preferred band 7-14


def row(ticker="O:NVDA261127C00100000", *, cp="C", strike=100.0, bid=1.99, ask=2.01, delta=0.45, iv=0.288,
        exp=EXP, oi=1000, vol=1000, quote_age_s=10, observed_age_s=5, spot=100.0, underlying="NVDA"):
    return cat.CatalogRow(ticker, underlying, cp, exp, strike, bid, ask, CUTOFF - timedelta(seconds=quote_age_s),
                          CUTOFF - timedelta(seconds=observed_age_s), oi, vol, iv, delta, spot)


def _rank(rows, direction=1, **kw):
    kw.setdefault("spot", 100.0)
    kw.setdefault("target", 102.2 if direction == 1 else 97.8)
    kw.setdefault("stop", 100.0 - 1.0 * direction)
    return cat.rank_expressions(direction, rows, cutoff=CUTOFF, **kw)


# --- parsing ---------------------------------------------------------------------------------------------------------

def test_a_qr4_chain_copy_row_parses_with_the_local_greeks():
    raw = {"session_date": "2026-11-20", "contract_ticker": "O:SPY261120C00570000", "underlying": "SPY",
           "contract_type": "call", "expiration_date": "2026-11-20", "strike_price": "570.00000000",
           "day_volume": "4", "open_interest": "16", "bid": "138.20000000", "ask": "140.95000000",
           "quote_at": "2026-11-20T15:26:46.974646+00:00", "implied_volatility": "2.93", "delta": "0.99",
           "local_iv": "3.727", "local_delta": "0.9913", "spot": "709.36110000", "underlying_price": "709.33",
           "observed_at": "2026-11-20T15:27:03.045982+00:00"}
    parsed = cat.row_from_breadth(raw)
    assert parsed.call_put == "C" and parsed.expiration == date(2026, 11, 20) and parsed.strike == 570.0
    assert parsed.iv == pytest.approx(3.727) and parsed.delta == pytest.approx(0.9913) and parsed.spot == 709.3611
    assert parsed.open_interest == 16 and parsed.day_volume == 4
    assert parsed.quote_at == datetime(2026, 11, 20, 15, 26, 46, 974646, tzinfo=UTC)
    assert cat.row_from_breadth({**raw, "local_delta": "", "local_iv": None}).delta == pytest.approx(0.99)
    assert cat.row_from_breadth({**raw, "contract_type": "stock"}) is None


# --- DQ2: the catalog --------------------------------------------------------------------------------------------------

def test_the_catalog_is_cutoff_safe_and_counts_every_elimination_stage():
    rows = [
        row("O:NVDA261127C00100000"),                                        # kept
        row("O:NVDA261127C00101000", strike=101, observed_age_s=-30),         # observed after the cutoff: never
        row("O:NVDA270219C00100000", exp=date(2027, 2, 19)),                  # DTE 95: out of band
        row("O:NVDA261127C00130000", strike=130),                             # strike +30%: out of band
        row("O:NVDA261127C00102000", strike=102, bid=0.0),                    # one-sided
        row("O:NVDA261127C00103000", strike=103, quote_age_s=400),            # NBBO older than 300 s
        row("O:NVDA261127C00104000", strike=104, oi=50),                      # below the floor
        row("O:NVDA261127C00105000", strike=105, bid=0.1, ask=0.2),           # mid below $0.25
        row("O:NVDA261127C00106000", strike=106, bid=1.0, ask=1.3),           # spread 26% of mid
        row("O:NVDA261127P00098000", cp="P", strike=98),                      # kept
        row("O:AMD261127C00100000", underlying="AMD"),                        # another underlying
    ]
    catalog = cat.expression_catalog("nvda", rows, cutoff=CUTOFF)
    assert [r.contract_ticker for r in catalog.rows] == ["O:NVDA261127C00100000", "O:NVDA261127P00098000"]
    assert catalog.stages == {"total": 9, "in_band": 7, "quoted": 6, "fresh": 5, "floor": 4, "mid": 3, "spread": 2}
    assert catalog.spot == 100.0 and catalog.newest_observed_at == CUTOFF - timedelta(seconds=5)
    record = catalog.record()
    assert record["policy"] == "os_expression_catalog_v1" and record["kept"] == 2
    # (total = rows observed by the cutoff: the one observed after it is not even counted.)
    # The sha names exactly what was kept: a quote change on a kept row changes it, a dropped row does not.
    moved = cat.expression_catalog("NVDA", [replace(rows[0], ask=2.02), *rows[1:]], cutoff=CUTOFF)
    assert moved.catalog_sha256 != catalog.catalog_sha256
    same = cat.expression_catalog("NVDA", [*rows[:-3], replace(rows[-3], ask=1.4), *rows[-2:]], cutoff=CUTOFF)
    assert same.catalog_sha256 == catalog.catalog_sha256


def test_policy_hashes_change_with_any_seed():
    assert cat.CatalogPolicy().sha256 != cat.CatalogPolicy(max_quote_age_s=120).sha256
    assert cat.RankingPolicy().sha256 != cat.RankingPolicy(fee_per_contract=0.5).sha256
    assert cat.RankingPolicy().identity()["thresholds"] == "UNCALIBRATED_SEEDS"


# --- DQ3: tiers, cost, scenarios ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("abs_delta,dte,tier", [
    (0.45, 11, "A"), (0.32, 11, "B"), (0.45, 30, "B"), (0.32, 30, "C"), (0.25, 11, None), (0.45, 0, None),
    (0.45, 50, None), (0.60, 45, "C"), (0.35, 7, "A"), (0.55, 14, "A"),
])
def test_suitability_tiers(abs_delta, dte, tier):
    assert cat.suitability_tier(abs_delta, dte, cat.RankingPolicy()) == tier


def test_round_trip_cost_and_buckets():
    policy = cat.RankingPolicy()
    assert cat.round_trip_cost_pct(1.99, 2.01, policy) == pytest.approx((0.02 + 0.013) / 2.01 * 100)
    assert cat.round_trip_cost_pct(1.90, 2.10, policy) == pytest.approx((0.20 + 0.013) / 2.10 * 100)
    slipped = cat.RankingPolicy(slippage_spread_fraction=0.25)
    assert cat.round_trip_cost_pct(1.90, 2.10, slipped) == pytest.approx((0.20 + 0.10 + 0.013) / 2.10 * 100)
    assert [cat.cost_bucket(value, policy) for value in (1.0, 3.0, 3.01, 6.0, 9.9, 10.5)] == [0, 0, 1, 1, 2, 3]


def test_scenarios_order_and_missing_iv():
    returns = cat.scenario_returns(row(), spot=100.0, target=102.2, stop=99.0, cutoff=CUTOFF,
                                   policy=cat.RankingPolicy())
    assert returns["TARGET"] > returns["FLAT"] > returns["STOP"]
    assert returns["DELAYED"] < returns["TARGET"] and returns["IV_DOWN"] < returns["TARGET"]
    assert returns["FLAT"] < 0  # half the spread, fees and theta
    assert set(cat.scenario_returns(row(iv=None), spot=100, target=102, stop=99, cutoff=CUTOFF,
                                    policy=cat.RankingPolicy()).values()) == {None}


# --- DQ3: the ranking -----------------------------------------------------------------------------------------------------

def test_the_review_reproducer_case_picks_the_one_percent_contract():
    """G106_DETECTOR_QUALITY_REPRO_20261121.py: wide 1.90/2.10 at delta .4500 vs tight 1.99/2.01 at .4510. v1 sorts by
    the delta distance to 0.45 first and takes the wide one; v2 ranks by the cost bucket inside the tier."""
    wide = row("O:NVDA261127C00101000", strike=101, bid=1.90, ask=2.10, delta=0.4500)
    tight = row("O:NVDA261127C00100000", strike=100, bid=1.99, ask=2.01, delta=0.4510)
    result = _rank([tight, wide])
    assert result["status"] == "TOP" and result["contract"] == tight.contract_ticker
    assert result["chosen"]["tier"] == "A" and result["chosen"]["cost_bucket"] == 0
    loser = next(item for item in result["ranked"] if item["contract"] == wide.contract_ticker)
    assert loser["lost"] == cat.LOST_COST and loser["cost_bucket"] == 3
    # v1 on the same inputs (the reviewed behaviour) still picks the wide one.
    from options.dual_origin import ActivityLiquidityFloorPolicy
    from realtime.advanced_options_os_stock_arm import StockArmContract, select_stock_expression

    def arm(item):
        return StockArmContract(item.contract_ticker, "NVDA", "C", EXP, Decimal(str(item.strike)), 11,
                                Decimal(str(item.bid)), Decimal(str(item.ask)), 1000, 1000)
    deltas = {wide.contract_ticker: 0.4500, tight.contract_ticker: 0.4510}
    v1 = select_stock_expression(1, [arm(tight), arm(wide)], floor=ActivityLiquidityFloorPolicy(
        minimum_prior_open_interest=100, minimum_day_volume=500), delta_of=lambda r: deltas[r.contract_ticker],
        packageable=lambda _: True)
    assert v1["contract"] == wide.contract_ticker


def test_the_tier_ranks_before_cost_and_the_target_response_inside_a_bucket():
    preferred_but_costlier = row("O:NVDA261127C00100000", bid=1.90, ask=2.02, delta=0.45)            # A, ~6.6%
    cheap_but_far = row("O:NVDA261218C00100000", exp=date(2026, 12, 18), bid=3.99, ask=4.01, delta=0.32)  # C
    result = _rank([cheap_but_far, preferred_but_costlier])
    assert result["contract"] == preferred_but_costlier.contract_ticker
    assert {item["contract"]: item.get("lost") for item in result["ranked"]}[cheap_but_far.contract_ticker] == (
        cat.LOST_TIER)
    # Same tier and bucket: the higher TARGET return wins (a cheaper, nearer-the-money call responds more per $).
    near = row("O:NVDA261127C00100000", strike=100, bid=1.99, ask=2.01, delta=0.50)
    farther = row("O:NVDA261127C00102000", strike=102, bid=1.19, ask=1.21, delta=0.40)
    result = _rank([near, farther])
    first, second = result["ranked"]
    assert first["scenarios"]["TARGET"] > second["scenarios"]["TARGET"] and second["lost"] == cat.LOST_TARGET


def test_statuses_put_side_and_packageable_fallback():
    put = row("O:NVDA261127P00100000", cp="P", delta=-0.45)
    put2 = row("O:NVDA261127P00099000", cp="P", strike=99, delta=-0.40, bid=1.49, ask=1.51)
    assert _rank([row()], direction=-1)["status"] == "NO_CANDIDATES"
    assert _rank([replace(put, delta=-0.20)], direction=-1)["status"] == "NONE_SUITABLE"
    first = _rank([put, put2], direction=-1)["contract"]
    second = ({put.contract_ticker, put2.contract_ticker} - {first}).pop()
    result = _rank([put, put2], direction=-1, packageable=lambda ticker: ticker == second)
    assert result["status"] == "NEXT" and result["contract"] == second
    assert result["losers"][0]["lost"] == cat.LOST_NOT_PACKAGEABLE
    assert _rank([put], direction=-1, packageable=lambda _: False)["status"] == "NONE_PACKAGEABLE"
    many = [row(f"O:NVDA261127P00{90 + i:03d}000", cp="P", strike=90 + i, delta=-0.45) for i in range(8)]
    assert _rank(many, direction=-1, packageable=lambda _: False)["status"] == "BUDGET_EXHAUSTED"
    assert _rank([replace(put, delta=None)], direction=-1)["reasons"] == {"DELTA_UNAVAILABLE": 1}


def test_a_watched_contract_ranks_through_the_same_rule():
    from realtime.advanced_options_os_stock_arm import StockArmContract

    contract = StockArmContract("O:NVDA261127C00100000", "NVDA", "C", EXP, Decimal("100"), 11, Decimal("1.99"),
                                Decimal("2.01"), 1000, 1000)
    as_row = cat.row_from_stock_arm(contract, delta=0.45, iv=0.4, quote_at=CUTOFF)
    result = _rank([as_row])
    assert result["status"] == "TOP" and result["chosen"]["quote_age_s"] == 0.0
    assert result["policy"] == "os_stock_only_expression_v2"


def test_several_captures_keep_the_newest_row_observed_by_the_cutoff():
    older = row("O:NVDA261127C00100000", bid=1.50, ask=1.52, observed_age_s=300, quote_age_s=290)
    newer = row("O:NVDA261127C00100000", bid=1.99, ask=2.01, observed_age_s=5)
    after = row("O:NVDA261127C00100000", bid=2.50, ask=2.52, observed_age_s=-60)
    catalog = cat.expression_catalog("NVDA", [older, after, newer], cutoff=CUTOFF)
    assert catalog.stages["total"] == 1 and catalog.rows[0].bid == 1.99
