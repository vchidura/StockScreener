"""r205 (Dec 3): the equivalent continuous dividend yield is no longer capped at one.

Dec 2: BAC's $0.32 dividend (ex-date Dec 4) on the BAC Dec 4 expiry at spot 49.17 gave q = 1.19 (2.38 on Dec 3); the
reference state rejected q > 1 and stopped the Options session, and the r196b hotfix capped q at one, understating the
dividend (about 0.27 of the 0.32 on Dec 2, 0.13 on Dec 3). q > 1 is exact: over the T it was derived for,
S*exp(-q*T) = S - PV(dividends), and Black-Scholes reads q only through exp(-q*T), so prices, IV and vega equal the
discrete cash-dividend (escrowed) model, computed here independently of the platform code. q is applied over the T
it was derived for (whole days in the advanced readers; rescaled in the package-horizon record and wherever a
nearest-expiry fallback borrows another expiry's q).

Tolerances: forwards rel 1e-12; prices abs 1e-10 (per share, prices 0.01-3); IV abs max(1e-6, 1e-6 / vega per
vol unit): the solver stops within 1e-6 per share of the mark, so its IV error is at most that over vega.
"""
import json
import math
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[2]
for _path in (BACKEND_DIR, BACKEND_DIR / "tests" / "realtime"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from options.analytics import OptionValuationInput, solve_local_greeks  # noqa: E402
from options.analytics.greeks import black_scholes_delta, black_scholes_gamma, price_and_greeks  # noqa: E402
from options.domain import ContractType  # noqa: E402
from options.model_inputs import (  # noqa: E402
    TREASURY_CURVE_SOURCE,
    TREASURY_PRIOR_SESSION_PUBLICATION_POLICY,
    DefaultedExpirationValuationInput,
    DividendCashFlow,
    ExpirationValuationCandidate,
    RiskFreeRateObservation,
    equivalent_continuous_dividend_yield,
    prepare_expiration_valuation_candidate,
    rescale_equivalent_dividend_yield,
)

UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
YEAR_SECONDS = 365.0 * 86400.0
SPOT = Decimal("49.17")
CASH = Decimal("0.32")
EX_DATE = date(2026, 12, 4)
EXPIRY = date(2026, 12, 4)
EXPIRY_CLOSE = datetime(2026, 12, 4, 16, 0, tzinfo=NEW_YORK)
RATE = 0.039
DEC2 = date(2026, 12, 2)
DEC3 = date(2026, 12, 3)


def _curve(rate_date=date(2026, 12, 1), received=datetime(2026, 12, 1, 23, 0, tzinfo=UTC)):
    return tuple(
        RiskFreeRateObservation(
            rate_observation_id=UUID(int=tenor), rate_date=rate_date, tenor_days=tenor, annual_rate=RATE,
            source=TREASURY_CURVE_SOURCE, source_key=f"{rate_date.isoformat()}:{tenor}d",
            source_observed_at=received - timedelta(minutes=5), first_observed_at=received,
            availability_mode="LIVE_OBSERVED", replay_available_at=None, payload_sha256=f"{tenor:064x}")
        for tenor in (30, 60)
    )


def _candidate(valuation_date, *, spot=SPOT, cash=CASH, ex_date=EX_DATE, expiration=EXPIRY):
    selected = datetime.combine(valuation_date, datetime.min.time(), UTC) + timedelta(hours=14, minutes=25)
    flows = () if cash is None else (DividendCashFlow(ex_date, cash),)
    return prepare_expiration_valuation_candidate(
        curve=_curve(), expected_rate_date=date(2026, 12, 1), valuation_date=valuation_date,
        expiration_date=expiration, spot=spot, selected_at=selected, maximum_age_seconds=86_400,
        cash_flows=flows, dividend_coverage_start=valuation_date,
        dividend_coverage_end=expiration + timedelta(days=60), dividend_coverage_complete=True,
        dividend_received_at=selected - timedelta(hours=1), dividend_source_key="BAC:DIVIDEND:fixture",
        dividend_payload_sha256="b" * 64, treasury_freshness_policy=TREASURY_PRIOR_SESSION_PUBLICATION_POLICY,
        dividend_maximum_age_seconds=86_400)


def _pv(valuation_date, *, cash=float(CASH), rate=RATE, ex_date=EX_DATE):
    """The cash dividend's present value, discounted over whole days to the ex-date (the platform's convention)."""
    return cash * math.exp(-rate * (ex_date - valuation_date).days / 365.0)


def _norm_cdf(value):
    return 0.5 * math.erfc(-value / math.sqrt(2.0))


def _escrowed(call, spot, pv, strike, years, rate, sigma):
    """Independent reference: European Black-Scholes on the escrowed spot S - PV(dividends), no dividend yield."""
    escrowed = spot - pv
    root = sigma * math.sqrt(years)
    d1 = (math.log(escrowed / strike) + (rate + 0.5 * sigma * sigma) * years) / root
    d2 = d1 - root
    discount = math.exp(-rate * years)
    if call:
        return escrowed * _norm_cdf(d1) - strike * discount * _norm_cdf(d2)
    return strike * discount * _norm_cdf(-d2) - escrowed * _norm_cdf(-d1)


def _assert_recovers(solved, sigma):
    assert solved.converged
    vega = solved.local_vega_per_vol_point * 100.0
    assert solved.local_iv == pytest.approx(sigma, abs=max(1e-6, 1e-6 / vega))


def _solve(call, spot, strike, years, q, mark):
    (result,) = solve_local_greeks((OptionValuationInput(
        ContractType.CALL if call else ContractType.PUT, Decimal(repr(spot)), Decimal(repr(strike)),
        Decimal(repr(mark)), float(years), RATE, float(q)),))
    return result


# --- the BAC cases -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("valuation_date,expected_q,capped_pv", [(DEC2, 1.1914, 0.2687), (DEC3, 2.3828, 0.1346)])
def test_bac_dec4_yield_exceeds_one_and_reproduces_the_cash_dividend_forward(valuation_date, expected_q, capped_pv):
    candidate = _candidate(valuation_date)
    q = candidate.dividend_yield
    years = (EXPIRY - valuation_date).days / 365.0
    pv = _pv(valuation_date)

    assert q > 1 and q == pytest.approx(expected_q, abs=5e-4)
    assert candidate.risk_free_rate == RATE
    # Exact over the T it was derived for: S*exp(-qT) = S - PV(D).
    assert float(SPOT) * math.exp(-q * years) == pytest.approx(float(SPOT) - pv, rel=1e-12)
    # What the r196b cap min(q, 1) did: the dividend it priced in was too small.
    assert float(SPOT) * (1 - math.exp(-min(q, 1.0) * years)) == pytest.approx(capped_pv, abs=5e-4)
    assert pv - capped_pv > 0.05


def test_reference_state_accepts_the_uncapped_yield_and_round_trips():
    from advanced_options_reference_support import (
        KNOWN, SECURITY, SESSION, equity_metrics, open_interest, valuation, volatility,
    )
    from realtime.advanced_options_reference_repository import decode_advanced_options_reference_state
    from realtime.advanced_options_reference_state import (
        build_advanced_options_reference_state, valuation_reference_from_candidate,
    )
    from realtime.contracts import canonical_json

    base = valuation()[0]
    q = _candidate(DEC3).dividend_yield
    curve = tuple(RiskFreeRateObservation(
        row.observation_id, row.rate_date, row.tenor_days, float(row.annual_rate), row.source, row.source_key,
        row.observed_at, row.received_at, "LIVE_OBSERVED", None, row.payload_sha256) for row in base.rate_observations)
    candidate = ExpirationValuationCandidate(
        SESSION, base.expiration_date, Decimal("49.17"), float(base.risk_free_rate), q, date(2026, 10, 15),
        tuple(row.rate_observation_id for row in curve), tuple(row.payload_sha256 for row in curve),
        (DividendCashFlow(SESSION + timedelta(days=1), CASH),), SESSION, base.expiration_date, "BAC:DIVIDEND:x",
        base.dividend_coverage.payload_sha256, KNOWN)
    # The live path (reference producer -> valuation_reference_from_candidate): rejected before r205.
    adapted = valuation_reference_from_candidate(
        candidate, security_id=SECURITY, ticker="SPY", curve=curve, dividend_coverage=base.dividend_coverage,
        model_version=base.model_version, model_bundle_sha256=base.model_bundle_sha256,
        valuation_policy_sha256=base.valuation_policy_sha256)
    assert adapted.dividend_yield == Decimal(repr(q)) and adapted.dividend_yield > 1
    state = build_advanced_options_reference_state(
        reference_generation=7, session_date=SESSION, known_at=KNOWN,
        valid_until=KNOWN + timedelta(hours=9), reference_policy_sha256="f" * 64,
        data_membership_sha256="1" * 64, contract_scope_sha256="0" * 64, underlyings=("SPY",),
        open_interest=open_interest(KNOWN, SESSION), historical_volatility=volatility(KNOWN),
        valuation_inputs=(adapted,), equity_metrics=equity_metrics(KNOWN, short_interest=Decimal("0.08"),
                                                                   session_date=SESSION))
    document = json.loads(canonical_json(state.identity))
    assert decode_advanced_options_reference_state(
        state_id=state.state_id, state_sha256=state.state_sha256, document=document) == state
    for value in (Decimal("100"), Decimal("1E+3")):
        assert replace(base, dividend_yield=value).dividend_yield == value
    for value in (Decimal("-0.01"), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(ValueError, match="dividend_yield must be finite"):
            replace(base, dividend_yield=value)


# --- T consistency -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("at", [
    datetime(2026, 12, 2, 9, 35, tzinfo=NEW_YORK), datetime(2026, 12, 3, 9, 35, tzinfo=NEW_YORK),
    datetime(2026, 12, 3, 12, 0, tzinfo=NEW_YORK), datetime(2026, 12, 3, 15, 59, tzinfo=NEW_YORK),
])
def test_intraday_timestamp_maturity_reproduces_the_forward_and_rescales_exactly(at):
    valuation_date = at.date()
    timestamp_years = (EXPIRY_CLOSE - at).total_seconds() / YEAR_SECONDS
    date_years = (EXPIRY - valuation_date).days / 365.0
    pv = _pv(valuation_date)
    common = dict(spot=SPOT, valuation_date=valuation_date, expiration_date=EXPIRY, risk_free_rate=RATE,
                  cash_flows=(DividendCashFlow(EX_DATE, CASH),))
    by_date = equivalent_continuous_dividend_yield(**common)
    by_timestamp = equivalent_continuous_dividend_yield(**common, maturity_years=timestamp_years)

    assert float(SPOT) * math.exp(-by_timestamp * timestamp_years) == pytest.approx(float(SPOT) - pv, rel=1e-12)
    assert rescale_equivalent_dividend_yield(
        by_date, derived_years=date_years, applied_years=timestamp_years) == pytest.approx(by_timestamp, rel=1e-12)
    # Applied over the wrong T the dividend scales by T_applied / T_derived: up to +27 % at the open a day before.
    mis_scaled = float(SPOT) * (1 - math.exp(-by_date * timestamp_years))
    assert mis_scaled / pv == pytest.approx(timestamp_years / date_years, rel=2e-3)


def test_rescale_is_identity_for_zero_yield_and_non_positive_maturities():
    assert rescale_equivalent_dividend_yield(0.0, derived_years=1 / 365, applied_years=0.5 / 365) == 0.0
    assert rescale_equivalent_dividend_yield(2.0, derived_years=0.0, applied_years=1 / 365) == 2.0
    assert rescale_equivalent_dividend_yield(2.0, derived_years=1 / 365, applied_years=-1.0) == 2.0
    assert rescale_equivalent_dividend_yield(2.0, derived_years=1 / 365, applied_years=1 / 365) == 2.0
    assert rescale_equivalent_dividend_yield(2.0, derived_years=2 / 365, applied_years=1 / 365) == pytest.approx(4.0)


def test_advanced_consumers_apply_the_reference_yield_over_the_whole_day_it_was_derived_for():
    """O3 / OA1 (`option_alert_valuation`), the projection / breadth / IV reads and the producers count whole days
    from the session date for a later expiry, the same T as the reference's q: q*T is the exact log discount."""
    from realtime.advanced_options_projection import _time_to_expiration_years
    from realtime.option_alert_valuation import time_to_expiration_years

    q = _candidate(DEC3).dividend_yield
    log_discount = -math.log1p(-_pv(DEC3) / float(SPOT))
    for at in (datetime(2026, 12, 3, 14, 31, tzinfo=UTC), datetime(2026, 12, 3, 20, 59, tzinfo=UTC)):
        for years in (time_to_expiration_years(EXPIRY, at), _time_to_expiration_years(EXPIRY, at),
                      (EXPIRY - DEC3).days / 365.0):
            assert q * years == pytest.approx(log_discount, rel=1e-12)
    # On the ex-date / expiry day the dividend is out of the window (spot is already ex): q = 0.
    assert _candidate(EXPIRY).dividend_yield == 0.0


def test_pkg_horizon_rescales_the_reference_yield_to_its_timestamp_maturity():
    from realtime.advanced_options_pkg_horizon import HorizonLeg, horizon_dividend, solve_ivs, years_to_expiry

    cutoff = datetime(2026, 12, 3, 10, 0, tzinfo=NEW_YORK)
    q = _candidate(DEC3).dividend_yield
    years = years_to_expiry(EXPIRY, cutoff)
    assert years == pytest.approx(30 * 3600 / YEAR_SECONDS)
    assert horizon_dividend(q, EXPIRY, years, DEC3) * years == pytest.approx(q / 365.0, rel=1e-12)
    assert horizon_dividend(q, EXPIRY, years, None) == q  # a policy fallback yield is applied as given
    assert horizon_dividend(0.0, EXPIRY, years, DEC3) == 0.0

    mark = _escrowed(True, float(SPOT), _pv(DEC3), 49.0, years, RATE, 0.3)
    leg = HorizonLeg(ticker="O:BAC261204C00049000", side=1, ratio=1, call=True, strike=Decimal("49"),
                     expiration=EXPIRY, multiplier=100, bid=None, ask=None, mid=Decimal(repr(mark)),
                     quote_time=cutoff, quote_source="M", package_mark=Decimal(repr(mark)), rate=RATE, dividend=q)
    ((matched, _),) = solve_ivs([leg], spot=SPOT, at=cutoff, rates=[(RATE, q)], derived_on=[DEC3])
    ((unmatched, _),) = solve_ivs([leg], spot=SPOT, at=cutoff, rates=[(RATE, q)])
    assert matched == pytest.approx(0.3, abs=1e-6)
    assert abs(unmatched - 0.3) > 0.01  # before r205: the dividend over-scaled by 30 h / 24 h


# --- prices and IV against the discrete-dividend reference ----------------------------------------------------------

@pytest.mark.parametrize("valuation_date,at", [
    (DEC2, None), (DEC3, None),
    (DEC2, datetime(2026, 12, 2, 15, 0, tzinfo=NEW_YORK)), (DEC3, datetime(2026, 12, 3, 9, 35, tzinfo=NEW_YORK)),
])
def test_prices_and_iv_equal_the_discrete_dividend_reference(valuation_date, at):
    pv = _pv(valuation_date)
    if at is None:  # the reference state's whole-day T and its q
        years = (EXPIRY - valuation_date).days / 365.0
        q = _candidate(valuation_date).dividend_yield
    else:  # the solver's timestamp T and the q derived for it
        years = (EXPIRY_CLOSE - at).total_seconds() / YEAR_SECONDS
        q = equivalent_continuous_dividend_yield(
            spot=SPOT, valuation_date=valuation_date, expiration_date=EXPIRY, risk_free_rate=RATE,
            cash_flows=(DividendCashFlow(EX_DATE, CASH),), maturity_years=years)
    spot = float(SPOT)
    for call in (True, False):
        for strike in (47.0, 48.5, 49.0, 50.0, 51.0):
            for sigma in (0.2, 0.35):
                reference = _escrowed(call, spot, pv, strike, years, RATE, sigma)
                kind = ContractType.CALL if call else ContractType.PUT
                platform = price_and_greeks(kind, spot=spot, strike=strike, maturity=years, rate=RATE,
                                            dividend=q, volatility=sigma)
                assert platform[0] == pytest.approx(reference, abs=1e-10)
                if reference < 0.01:
                    continue  # too far out of the money to identify an IV
                solved = _solve(call, spot, strike, years, q, reference)
                _assert_recovers(solved, sigma)


def test_the_cap_mispriced_the_near_the_money_iv():
    """Documents the r196b error the fix removes: on Dec 3 the capped q missed 0.19 of the 0.32 dividend."""
    years = 1 / 365.0
    mark = _escrowed(True, float(SPOT), _pv(DEC3), 49.0, years, RATE, 0.25)
    exact = _solve(True, float(SPOT), 49.0, years, _candidate(DEC3).dividend_yield, mark)
    capped = _solve(True, float(SPOT), 49.0, years, 1.0, mark)
    _assert_recovers(exact, 0.25)
    assert capped.local_iv is None or abs(capped.local_iv - 0.25) > 0.05


# --- numerical stability -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("q", [1.19, 2.38, 10.0, 50.0, 100.0])
def test_solver_is_stable_for_large_yields_with_hours_to_expiry(q):
    """A 0.6 % dividend with T shrinking so q*T stays its log discount: q = 100 is about 32 minutes to expiry."""
    spot, ratio = float(SPOT), 0.006
    years = -math.log1p(-ratio) / q
    pv = ratio * spot
    forward_strike = round((spot - pv) * math.exp(RATE * years), 2)
    for call in (True, False):
        for strike in (forward_strike - 0.25, forward_strike, forward_strike + 0.25):
            for sigma in (0.3, 0.8):
                reference = _escrowed(call, spot, pv, strike, years, RATE, sigma)
                kind = ContractType.CALL if call else ContractType.PUT
                values = price_and_greeks(kind, spot=spot, strike=strike, maturity=years, rate=RATE, dividend=q,
                                          volatility=sigma)
                assert all(math.isfinite(value) for value in values)
                assert values[0] == pytest.approx(reference, abs=1e-10)
                if reference < 0.01:
                    continue
                solved = _solve(call, spot, strike, years, q, reference)
                _assert_recovers(solved, sigma)
                assert all(math.isfinite(value) for value in (
                    solved.local_delta, solved.local_gamma, solved.local_theta_per_day,
                    solved.local_vega_per_vol_point, solved.local_rho_per_rate_point))
    import numpy as np

    arrays = [np.asarray([value]) for value in (spot, forward_strike, years, RATE, q, 0.3)]
    assert np.isfinite(black_scholes_gamma(*arrays)).all()
    assert np.isfinite(black_scholes_delta(*arrays, np.asarray([True]))).all()


def test_a_large_yield_over_a_longer_t_stays_finite():
    """q = 100 applied over a whole day (a mismatch the consumers avoid): q*T = 0.27, finite and solvable."""
    forward = 49.17 * math.exp((RATE - 100.0) / 365.0)  # about 37.5
    for strike in (40.0, round(forward, 1)):
        values = price_and_greeks(ContractType.PUT, spot=49.17, strike=strike, maturity=1 / 365.0, rate=RATE,
                                  dividend=100.0, volatility=0.3)
        assert all(math.isfinite(value) for value in values) and values[0] > 0
    _assert_recovers(_solve(False, 49.17, round(forward, 1), 1 / 365.0, 100.0, values[0]), 0.3)


# --- what is still rejected ----------------------------------------------------------------------------------------

def test_present_value_at_or_above_spot_is_rejected():
    for cash in (Decimal("49.17") * Decimal("1.01"), Decimal("60")):
        with pytest.raises(ValueError, match="below spot"):
            _candidate(DEC3, cash=cash)
    with pytest.raises(ValueError, match="below spot"):
        equivalent_continuous_dividend_yield(
            spot=SPOT, valuation_date=DEC3, expiration_date=EXPIRY, risk_free_rate=float("nan"),
            cash_flows=(DividendCashFlow(EX_DATE, CASH),))
    with pytest.raises(ValueError, match="finite"):
        equivalent_continuous_dividend_yield(
            spot=SPOT, valuation_date=DEC3, expiration_date=EXPIRY, risk_free_rate=RATE,
            cash_flows=(DividendCashFlow(EX_DATE, CASH),), maturity_years=5e-324)


def test_bounds_that_keep_zero_to_one_are_annual_yields_not_equivalent_yields():
    from options.orchestration import _resolve_dividend_yield
    from options.domain import DataQualityFlag

    with pytest.raises(ValueError):
        DefaultedExpirationValuationInput(0.04, 1.5)  # the configured default, bounded [0, 1] in OptionSettings
    assert DefaultedExpirationValuationInput(0.04, 0.02).dividend_yield == 0.02
    evidence = (SimpleNamespace(market_time=datetime(2026, 12, 2, tzinfo=UTC),
                                observed_at=datetime(2026, 12, 2, tzinfo=UTC),
                                payload_json=json.dumps({"dividend_yield": 1.5})),)
    assert _resolve_dividend_yield(evidence, 0.0) == (0.0, (DataQualityFlag.DIVIDEND_YIELD_DEFAULTED,))


def test_package_leg_terms_accept_any_finite_non_negative_yield():
    from pydantic import ValidationError

    from options.outcome_contracts import OptionPackageLegTerms

    leg = dict(leg_index=0, snapshot_id=uuid4(), contract_id=1, contract_ticker="O:BAC261204C00049000", side="BUY",
               ratio=1, multiplier=100, expiration_date=EXPIRY, strike=Decimal("49"), contract_type="CALL",
               spot=Decimal("49.17"), entry_mark=Decimal("0.5"), time_to_expiration_years=1 / 365.0,
               risk_free_rate=RATE, entry_iv=0.25, source_market_time=datetime(2026, 12, 3, 15, tzinfo=UTC),
               mark_source="QUOTE_MIDPOINT", model_version="black_scholes_european_v2",
               valuation_policy_version="v1", valuation_policy_sha256="c" * 64)
    for value in (0.0, 0.012, 1.0, 2.3828, 100.0):
        assert OptionPackageLegTerms(**leg, dividend_yield=value).dividend_yield == value
    for value in (-0.01, float("nan"), float("inf")):
        with pytest.raises(ValidationError):
            OptionPackageLegTerms(**leg, dividend_yield=value)


# --- ordinary days: the cap was a no-op, results are unchanged ------------------------------------------------------

def test_ordinary_yields_are_exactly_the_uncapped_function_value():
    seen = 0
    for spot in (Decimal("12.5"), Decimal("49.17"), Decimal("187.3"), Decimal("612.04")):
        for cash in (None, Decimal("0.05"), Decimal("0.32"), Decimal("1.75")):
            for days_to_ex, days_to_expiry in ((3, 3), (3, 10), (9, 30), (20, 60), (40, 45)):
                expiration = DEC2 + timedelta(days=days_to_expiry)
                ex_date = DEC2 + timedelta(days=days_to_ex)
                candidate = _candidate(DEC2, spot=spot, cash=cash, ex_date=ex_date, expiration=expiration)
                base = equivalent_continuous_dividend_yield(
                    spot=spot, valuation_date=DEC2, expiration_date=expiration, risk_free_rate=RATE,
                    cash_flows=() if cash is None else (DividendCashFlow(ex_date, cash),))
                if base > 1:
                    continue
                seen += 1
                assert min(base, 1.0) == base  # the r196b cap did nothing here...
                assert repr(candidate.dividend_yield) == repr(base)  # ...and r205 returns the same float
    assert seen >= 70


# --- nearest-expiry fallbacks (breadth, its quote spot, the OS stock arm) -------------------------------------------

def test_a_borrowed_yield_keeps_the_dividend_its_own_expiry_priced():
    from options.model_inputs import nearest_expiry_dividend_yield

    q = _candidate(DEC3).dividend_yield  # Dec 4, one day

    def borrowed(target, source=EXPIRY, value=q):
        return nearest_expiry_dividend_yield(value, valuation_date=DEC3, source_expiration=source,
                                             target_expiration=target)

    assert borrowed(date(2026, 12, 11)) * 8 == pytest.approx(q * 1, rel=1e-12)  # later: same log discount
    assert borrowed(date(2026, 12, 18)) * 15 == pytest.approx(q * 1, rel=1e-12)
    assert borrowed(DEC3) == 0.0  # same day: no ex-date after today precedes today's close
    assert borrowed(date(2026, 12, 4), source=date(2026, 12, 11), value=0.3) == 0.3  # earlier: unchanged
    assert borrowed(date(2026, 12, 11), value=0.0) == 0.0


def test_breadth_prices_a_later_expiry_with_the_borrowed_dividend_not_an_extrapolated_one():
    import realtime.advanced_options_breadth as breadth

    now = datetime(2026, 12, 3, 15, 0, tzinfo=UTC)
    q = _candidate(DEC3).dividend_yield
    later = date(2026, 12, 11)
    years = (later - DEC3).days / 365.0
    mark = _escrowed(True, float(SPOT), _pv(DEC3), 49.0, years, RATE, 0.3)  # the Dec 4 dividend precedes Dec 11
    row = breadth.BreadthRow(
        contract_ticker="O:BAC261211C00049000", underlying="BAC", contract_type="call", expiration_date=later,
        strike_price=Decimal("49"), day_volume=10, open_interest=10, last_trade_price=None, last_trade_at=None,
        bid=Decimal(repr(mark)), ask=Decimal(repr(mark)), quote_at=now, implied_volatility=None, delta=None,
        gamma=None, theta=None, vega=None, underlying_price=SPOT)
    inputs = ({"ticker": "BAC", "expiration_date": "2026-12-04", "risk_free_rate": RATE, "dividend_yield": q},)
    local = breadth.breadth_local_greeks((row,), spot=SPOT, valuation_inputs=inputs, observed_at=now)[row.contract_ticker]
    assert local["valuation_basis"] == "NEAREST_EXPIRY"
    assert local["dividend_yield"] * years == pytest.approx(q / 365.0, rel=1e-12)
    assert local["local_iv"] == pytest.approx(0.3, abs=max(1e-6, 1e-4 / local["local_vega_per_vol_point"]))


def test_breadth_quote_spot_and_stock_arm_use_the_same_borrowing_rule():
    from options.model_inputs import nearest_expiry_dividend_yield
    from realtime.advanced_options_o3_producer import ValuationInput
    from realtime.advanced_options_os_stock_arm import StockArmWindow
    from realtime.options_breadth_spot import _carry, valuation_lookup

    q = _candidate(DEC3).dividend_yield
    later = date(2026, 12, 11)
    expected = nearest_expiry_dividend_yield(q, valuation_date=DEC3, source_expiration=EXPIRY, target_expiration=later)
    lookup = valuation_lookup(({"ticker": "BAC", "expiration_date": "2026-12-04", "risk_free_rate": RATE,
                                "dividend_yield": q},))
    assert _carry(lookup, "BAC", later, DEC3) == (RATE, expected)
    assert _carry(lookup, "BAC", EXPIRY, DEC3) == (RATE, q)  # exact expiry: as stored
    assert _carry(lookup, "BAC", later) == (RATE, q)  # no valuation date given: unchanged (old behaviour)
    window = StockArmWindow(applied=True, cutoff=datetime(2026, 12, 3, 15, 0, tzinfo=UTC), floor=None,
                            valuations={("BAC", EXPIRY): ValuationInput(Decimal(repr(RATE)), Decimal(repr(q)), "m")})
    exact, basis = window._valuation("BAC", EXPIRY)
    assert basis == "REFERENCE" and exact.dividend_yield == Decimal(repr(q))
    borrowed, basis = window._valuation("BAC", later)
    assert basis == "NEAREST_EXPIRY" and float(borrowed.dividend_yield) == pytest.approx(expected, rel=1e-15)
    assert borrowed.risk_free_rate == Decimal(repr(RATE)) and borrowed.model_version == "m"
