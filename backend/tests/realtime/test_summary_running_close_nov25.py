"""Nov 25: while a session runs, the workspace summary's overview rows carried yesterday's close as today's price
(Dashboard, Market Conditions, market board). REALTIME_V2_SUMMARY_RUNNING_CLOSE = ON puts the quote's price there for
a running session; unset, and at the close, every row is exactly what it was."""
from dataclasses import replace
from datetime import date, timedelta

import pytest

from realtime import ticker_projection as projection
from realtime.ticker_projection import (
    SUMMARY_PERIOD_RETURNS_SWITCH, SUMMARY_RUNNING_CLOSE_SWITCH, produce_realtime_ticker_workspace_summary,
    summary_running_close_enabled, summary_running_price,
)
from test_ticker_vertical_slice import ticker_fixture, ticker_projection


def test_switch_unset_blank_or_off_is_off_and_other_values_refuse():
    assert not summary_running_close_enabled({})
    assert not summary_running_close_enabled({SUMMARY_RUNNING_CLOSE_SWITCH: " "})
    assert not summary_running_close_enabled({SUMMARY_RUNNING_CLOSE_SWITCH: "off"})
    assert summary_running_close_enabled({SUMMARY_RUNNING_CLOSE_SWITCH: " on "})
    with pytest.raises(ValueError, match=SUMMARY_RUNNING_CLOSE_SWITCH):
        summary_running_close_enabled({SUMMARY_RUNNING_CLOSE_SWITCH: "RECORD"})


def test_the_running_price_is_the_quotes_and_its_chart_basis_follows_the_days_move():
    # SPY on Nov 25: yesterday's close 718.78, live 703.53, -2.12 %.
    shown, basis = summary_running_price({"price": 703.53, "change_percent": -2.12}, 718.78)
    assert shown == 703.53 and basis == pytest.approx(718.78 * (1 - 0.0212))
    # An adjusted chart (last close 359.39 after a 2:1 split basis) keeps its own basis; the shown price is the quote's.
    shown, basis = summary_running_price({"price": 703.53, "change_percent": -2.12}, 359.39)
    assert shown == 703.53 and basis == pytest.approx(359.39 * (1 - 0.0212))
    # No previous close, so no chg_pct: the quote's price is all there is.
    assert summary_running_price({"price": 12.5, "change_percent": None}, 12.0) == (12.5, 12.5)
    for unusable in (None, 0, -1.0, True, "703.53"):
        assert summary_running_price({"price": unusable, "change_percent": 1.0}, 100.0) is None


def _snapshots(*, running, price=None, change_percent=None):
    """The fixture's snapshots with the quote dated the session after the 1d chart's last one (running), or on it."""
    built = ticker_projection()
    snapshots = []
    for snapshot in built.snapshots:
        payload = snapshot.payload
        chart_date = date.fromisoformat(str(payload["chart_market_times"]["1d"])[:10])
        last_close = float(built.summary_charts[snapshot.snapshot_key]["1d"][-1]["close"])
        quote = dict(payload["quote"])
        quote["trade_date"] = str(chart_date + timedelta(days=1) if running else chart_date)
        if running:
            move = 5.0 if change_percent is None else change_percent
            quote["change_percent"] = move
            quote["price"] = round(last_close * (1 + move / 100), 2) if price is None else price
        snapshots.append(replace(snapshot, payload={**payload, "quote": quote}))
    return built, tuple(snapshots)


def _rows(snapshots, built):
    summary = produce_realtime_ticker_workspace_summary(ticker_fixture(), snapshots, built.summary_charts)
    return {row["ticker"]: row for row in summary.payload["overview"]}


def test_off_the_rows_are_what_they_were_running_or_not(monkeypatch):
    monkeypatch.delenv(SUMMARY_RUNNING_CLOSE_SWITCH, raising=False)
    built, snapshots = _snapshots(running=True)
    for ticker, row in _rows(snapshots, built).items():
        latest = built.summary_charts[ticker]["1d"][-1]
        assert row["close"] == float(latest["close"]) and "bar_date" not in row     # yesterday's close, as before


def test_on_a_running_session_shows_the_live_price_and_measures_from_it(monkeypatch):
    built, snapshots = _snapshots(running=True)
    monkeypatch.delenv(SUMMARY_RUNNING_CLOSE_SWITCH, raising=False)
    before = _rows(snapshots, built)
    monkeypatch.setenv(SUMMARY_RUNNING_CLOSE_SWITCH, "ON")
    after = _rows(snapshots, built)
    assert set(after) == set(before) and after
    quotes = {snapshot.snapshot_key: snapshot.payload["quote"] for snapshot in snapshots}
    for ticker, row in after.items():
        old = before[ticker]
        chart = built.summary_charts[ticker]["1d"]
        last_close = float(chart[-1]["close"])
        basis = last_close * 1.05
        assert row["close"] == quotes[ticker]["price"] != old["close"]              # today's price, not yesterday's
        assert row["date"] == quotes[ticker]["trade_date"] and row["chg_pct"] == 5.0
        # The last completed session's bar stays, labelled with its date. Nothing is invented for today's range.
        assert [row[key] for key in ("open", "high", "low", "volume")] == [
            old[key] for key in ("open", "high", "low", "volume")]
        assert row["bar_date"] == str(snapshots[0].payload["chart_market_times"]["1d"])[:10] < row["date"]
        # The 52-week range includes the live price, and the distances are measured from it on the chart's basis.
        recent = chart[-252:]
        high = max(max(point["high"] for point in recent), basis)
        low = min(min(point["low"] for point in recent), basis)
        assert row["high_52w"] == round(high, 2) and row["low_52w"] == round(low, 2)
        assert row["pct_from_high"] == round((basis / high - 1) * 100, 2)
        assert row["pct_from_low"] == round((basis / low - 1) * 100, 2)
        if old["dist_200"] is not None:
            assert row["dist_200"] == pytest.approx((1 + old["dist_200"] / 100) * 1.05 * 100 - 100, abs=0.02)
        # Everything else in the row is untouched.
        changed = {"close", "bar_date", "high_52w", "low_52w", "pct_from_high", "pct_from_low", "dist_200",
                   "dist_200w"}
        assert {key: value for key, value in row.items() if key not in changed} == {
            key: value for key, value in old.items() if key not in changed}


def test_on_at_the_close_the_row_is_unchanged(monkeypatch):
    built, snapshots = _snapshots(running=False)
    monkeypatch.delenv(SUMMARY_RUNNING_CLOSE_SWITCH, raising=False)
    before = _rows(snapshots, built)
    monkeypatch.setenv(SUMMARY_RUNNING_CLOSE_SWITCH, "ON")
    assert _rows(snapshots, built) == before
    assert all("bar_date" not in row for row in before.values())


def test_on_a_quote_without_a_usable_price_leaves_the_row_as_it_was(monkeypatch):
    built, snapshots = _snapshots(running=True, price=0)
    monkeypatch.delenv(SUMMARY_RUNNING_CLOSE_SWITCH, raising=False)
    before = _rows(snapshots, built)
    monkeypatch.setenv(SUMMARY_RUNNING_CLOSE_SWITCH, "ON")
    assert _rows(snapshots, built) == before


def test_the_period_returns_are_the_same_with_and_without_the_running_close(monkeypatch):
    built, snapshots = _snapshots(running=True, change_percent=-2.12)
    monkeypatch.setenv(SUMMARY_PERIOD_RETURNS_SWITCH, "ON")
    monkeypatch.delenv(SUMMARY_RUNNING_CLOSE_SWITCH, raising=False)
    before = _rows(snapshots, built)
    monkeypatch.setenv(SUMMARY_RUNNING_CLOSE_SWITCH, "ON")
    after = _rows(snapshots, built)
    for ticker in before:
        assert after[ticker]["period_returns"] == before[ticker]["period_returns"]
        assert after[ticker]["close"] == pytest.approx(
            float(built.summary_charts[ticker]["1d"][-1]["close"]) * (1 - 0.0212), abs=0.006)


def test_the_readers_use_the_row_close_so_the_api_needs_no_change():
    """market_board appends (row date, row close) as the newest point and retained_market_context prices from
    row["close"]: with the producer fixed, both show the live price."""
    import inspect

    from realtime import market_board, retained_market_context

    assert 'row.get("date"), _number(row.get("close"))' in inspect.getsource(market_board)
    assert 'close = float(row["close"])' in inspect.getsource(retained_market_context)
    assert projection.TICKER_WORKSPACE_SUMMARY_VERSION == "TICKER_WORKSPACE_SUMMARY_V1"
