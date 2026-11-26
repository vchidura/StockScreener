"""Nov 26 2026 (user): tracked companies whose SIC code lands in another sector than the published one are corrected
by a hand-checked override, both when a reference is stored and when a stored (immutable) reference is read."""
from __future__ import annotations

from research.gics_sectors import (
    IT_HARDWARE,
    IT_SOFTWARE,
    MANUAL_SECTORS,
    SECTOR_BENCHMARK_ETF,
    SECTOR_OVERRIDES,
    SECTORS,
    effective_sector,
    sector_for_sic,
    sector_for_ticker,
)
from realtime.market_board import SECTOR_PROXY


def test_every_override_is_a_known_sector_with_a_sector_etf():
    assert set(SECTOR_OVERRIDES.values()) <= set(SECTORS)
    assert all(SECTOR_PROXY.get(sector) for sector in SECTOR_OVERRIDES.values())
    assert all(SECTOR_BENCHMARK_ETF.get(sector) for sector in SECTOR_OVERRIDES.values())
    assert all(ticker == ticker.strip().upper() for ticker in SECTOR_OVERRIDES)
    assert not set(SECTOR_OVERRIDES) & set(MANUAL_SECTORS)


def test_the_override_wins_over_the_sic_sector():
    # SIC 7389 (business services), 5331 (variety stores), 7370 (computer services), 6324 (medical plans), 3021.
    cases = {
        ("V", "7389"): "Financials", ("MA", "7389"): "Financials", ("PYPL", "7389"): "Financials",
        ("ACN", "7389"): IT_SOFTWARE, ("WMT", "5331"): "Consumer Staples", ("COST", "5331"): "Consumer Staples",
        ("META", "7370"): "Communication Services", ("GOOGL", "7370"): "Communication Services",
        ("UNH", "6324"): "Health Care", ("NKE", "3021"): "Consumer Discretionary", ("LRCX", "3559"): IT_HARDWARE,
    }
    for (ticker, sic), sector in cases.items():
        assert sector_for_sic(sic) != sector, ticker
        assert sector_for_ticker(ticker, sic) == sector, ticker
        assert sector_for_ticker(ticker.lower(), sic) == sector, ticker


def test_names_without_an_override_keep_the_sic_or_manual_sector():
    assert sector_for_ticker("AAPL", "3571") == IT_HARDWARE
    assert sector_for_ticker("UBER", "7389") == "Industrials"   # Industrials is its published sector as well
    assert sector_for_ticker("NU", None) == "Financials"        # a foreign filer with no SIC code
    assert sector_for_ticker("ZZZZ", None) is None
    assert sector_for_ticker(None, "6021") == "Financials"


def test_stored_rows_read_with_the_override():
    assert effective_sector("V", "Industrials") == "Financials"
    assert effective_sector("meta", IT_SOFTWARE) == "Communication Services"
    assert effective_sector("MSFT", IT_SOFTWARE) == IT_SOFTWARE
    assert effective_sector("SPY", None) is None                 # an ETF keeps no sector
    assert effective_sector(None, "Energy") == "Energy"
