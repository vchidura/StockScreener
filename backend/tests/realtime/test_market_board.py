from datetime import date, datetime, timedelta, timezone

import pytest

from realtime.market_board import (
    MarketBoardReader, bar_date, build_market_board, rotation_state, seasonality,
)

SESSION = "2026-11-20"


def sessions(count, last=SESSION):
    days, day = [], date.fromisoformat(last)
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day -= timedelta(days=1)
    return list(reversed(days))


def daily(closes, last=SESSION):
    return [
        {"time": int(datetime(day.year, day.month, day.day, 14, 30, tzinfo=timezone.utc).timestamp()),
         "open": close, "high": close, "low": close, "close": close, "volume": 1000}
        for day, close in zip(sessions(len(closes), last), closes)
    ]


def monthly(closes, last=(2026, 11)):
    points, (year, month) = [], last
    for close in reversed(closes):
        points.append({"time": int(datetime(year, month, 1, tzinfo=timezone.utc).timestamp()), "close": close})
        year, month = (year, month - 1) if month > 1 else (year - 1, 12)
    return list(reversed(points))


def row(ticker, sector, close, change=0.0, **extra):
    return dict(ticker=ticker, sector=sector, date=SESSION, close=close, chg_pct=change, rel_vol=1.2,
                high_52w=close * 1.1, low_52w=close * 0.7, sma_20=close * 0.99, sma_50=close * 0.98,
                sma_200=close * 1.05, **extra)


def summary(rows, status="READY"):
    return {
        "overview": rows,
        "publication": {
            "status": status, "session": SESSION, "expected_market_time": f"{SESSION}T21:00:00+00:00",
            "market_time": f"{SESSION}T21:00:00+00:00", "generated_at": f"{SESSION}T21:01:00+00:00",
            "snapshot_id": "snapshot-1", "cohort_id": "cohort-1", "price_basis": "ADJUSTED",
        },
    }


def growth(rate, count=120, start=100.0):
    return [start * (1 + rate) ** index for index in range(count)]


@pytest.fixture
def board():
    rows = [
        row("SPY", "ETF", growth(0.001)[-1], 0.1), row("QQQ", "ETF", growth(0.002)[-1], 0.2),
        row("XLF", "ETF", growth(0.0005)[-1], 0.05),
        row("JPM", "Financials", growth(0.003)[-1], 0.3), row("GS", "Financials", growth(-0.001)[-1], -0.1),
        row("NEW", "Energy", 50.0, 1.0),
    ]
    bars = {
        "SPY": daily(growth(0.001)), "QQQ": daily(growth(0.002)), "XLF": daily(growth(0.0005)),
        "JPM": daily(growth(0.003)), "GS": daily(growth(-0.001)),
    }
    return build_market_board(summary(rows), bars, {"SPY": monthly(growth(0.01, 40))})


def by_key(board, key):
    return next(item for item in board["instruments"] if item["key"] == key)


def test_bar_date_reads_midnight_utc_as_the_date_and_other_stamps_as_new_york():
    assert bar_date(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp()) == "2026-11-20"
    assert bar_date(datetime(2026, 11, 20, 5, tzinfo=timezone.utc).timestamp()) == "2026-11-20"
    assert bar_date(datetime(2026, 11, 21, 2, tzinfo=timezone.utc).timestamp()) == "2026-11-20"


def test_returns_and_strength_against_both_benchmarks(board):
    jpm = by_key(board, "JPM")
    assert jpm["kind"] == "STOCK" and jpm["proxy"] == "XLF" and jpm["sector_key"] == "SECTOR:Financials"
    assert jpm["returns"]["20"] == pytest.approx(1.003 ** 20 - 1, abs=1e-6)
    assert jpm["returns"]["250"] is None
    assert jpm["relative"]["SPY"]["20"] == pytest.approx(1.003 ** 20 - 1.001 ** 20, abs=1e-6)
    assert jpm["relative"]["QQQ"]["20"] == pytest.approx(1.003 ** 20 - 1.002 ** 20, abs=1e-6)
    # one session comes from the summary row's own change, as the rest of the page shows it
    assert jpm["relative"]["SPY"]["1"] == pytest.approx(0.003 - 0.001)
    assert len(jpm["series"]) == len(board["calendar"]) == 120
    assert "SPY" not in by_key(board, "SPY")["relative"] and "QQQ" in by_key(board, "SPY")["relative"]
    assert board["benchmarks"] == ["SPY", "QQQ"]


def test_rotation_trail_ends_at_the_session_and_names_the_quadrant(board):
    rotation = by_key(board, "JPM")["rotation"]["SPY"]
    assert [point["session"] for point in rotation["trail"]][-1] == SESSION
    assert len(rotation["trail"]) == 5
    assert rotation["trail"][-1]["strength"] > 0
    assert rotation["state"] == rotation_state(rotation["trail"][-1]["strength"], rotation["trail"][-1]["change"])
    assert by_key(board, "GS")["rotation"]["SPY"]["state"].startswith("LAGGING")
    assert rotation_state(0.01, -0.01) == "LEADING_WEAKENING"
    assert rotation_state(-0.01, 0.01) == "LAGGING_IMPROVING"


def test_sector_is_an_equal_weight_composite_of_its_stocks(board):
    sector = by_key(board, "SECTOR:Financials")
    assert sector["kind"] == "SECTOR" and sector["members"] == ["GS", "JPM"] and sector["proxy"] == "XLF"
    assert sector["return1"] == pytest.approx((0.003 - 0.001) / 2)
    assert (sector["advancing"], sector["declining"]) == (1, 1)
    expected = (1 + (0.003 - 0.001) / 2) ** 20 - 1
    assert sector["returns"]["20"] == pytest.approx(expected, abs=1e-6)


def test_a_member_without_daily_bars_keeps_its_row_and_is_named(board):
    assert board["unavailable"] == {"NEW": "NO_DAILY_BARS"}
    assert board["unclassified"] == []
    other = build_market_board(summary([row("SPY", "ETF", 100.0), row("SMH", None, 50.0), row("ADR", None, 9.0)]), {}, {})
    assert other["unclassified"] == ["ADR", "SMH"]
    new = by_key(board, "NEW")
    assert new["return1"] == pytest.approx(0.01) and "returns" not in new
    assert by_key(board, "SECTOR:Energy")["members"] == ["NEW"]


def test_breadth_counts_stocks_only(board):
    breadth = board["breadth"]
    assert breadth["stocks"] == 3 and (breadth["advancing"], breadth["declining"]) == (2, 1)
    assert breadth["sma50"] == {"above": 3, "evaluated": 3} and breadth["sma200"]["above"] == 0
    last = breadth["history"][-1]
    assert last["session"] == SESSION and last["above_average50"] == 0.5
    assert (last["advancing"], last["declining"]) == (1, 1)


def test_statistics_need_enough_paired_sessions(board):
    assert by_key(board, "JPM")["statistics"]["SPY"]["sessions"] == 60
    short = build_market_board(
        summary([row("SPY", "ETF", 100.0), row("JPM", "Financials", 100.0)]),
        {"SPY": daily(growth(0.001, 12)), "JPM": daily(growth(0.002, 12))}, {},
    )
    assert by_key(short, "JPM")["statistics"]["SPY"]["beta"] is None
    assert by_key(short, "JPM")["returns"]["20"] is None


def test_the_summary_price_replaces_the_session_bar_or_extends_past_it():
    bars = {"SPY": daily([100.0, 101.0, 102.0], last="2026-11-19"), "JPM": daily([50.0, 50.0, 50.0])}
    result = build_market_board(
        summary([row("SPY", "ETF", 110.0), row("JPM", "Financials", 55.0)]), bars, {})
    assert result["calendar"][-1] == SESSION and by_key(result, "SPY")["series"][-1] == 110.0
    assert by_key(result, "JPM")["series"][-1] == 55.0


def test_seasonality_leaves_the_forming_month_out_of_the_statistics():
    closes = [100.0]
    for index in range(1, 38):
        closes.append(closes[-1] * (1.05 if (index % 12) == 0 else 0.99))
    result = seasonality(monthly(closes), SESSION, live_close=closes[-2] * 1.02)
    assert result["current"] == {"month": 11, "year": 2026, "value": pytest.approx(0.02)}
    november = result["months"][10]
    assert november["observations"] == 3 and [year for year, _ in november["years"]] == [2023, 2024, 2025]
    assert sum(item["observations"] for item in result["months"]) == result["observations"] == 36
    assert all(item["positive_fraction"] in (0.0, 1.0) for item in result["months"])
    assert result["first_month"] == "2023-10"


def test_seasonality_skips_a_gap_between_months():
    points = monthly([100.0, 110.0, 121.0])
    del points[1]
    assert seasonality(points, SESSION)["observations"] == 0


def test_reader_loads_the_bars_once_per_session_and_builds_a_board_per_snapshot():
    loads, clock = [], [0.0]
    bars = {"1d": {"SPY": daily(growth(0.001, 30))}, "1mo": {}}

    def load_series():
        loads.append(1)
        return bars

    reader = MarketBoardReader(clock=lambda: clock[0], ttl=60)
    first = summary([row("SPY", "ETF", 103.0), row("BAD", "Energy", 10.0)])
    board = reader.read(first, load_series)
    assert board["unavailable"] == {"BAD": "NO_DAILY_BARS"}
    assert reader.read(first, load_series) is board and len(loads) == 1

    second = summary([row("SPY", "ETF", 104.0), row("BAD", "Energy", 10.0)])
    second["publication"]["snapshot_id"] = "snapshot-2"
    assert by_key(reader.read(second, load_series), "SPY")["close"] == 104.0 and len(loads) == 1
    clock[0] = 61.0
    second["publication"]["snapshot_id"] = "snapshot-3"
    reader.read(second, load_series)
    assert len(loads) == 2

    forever = MarketBoardReader(clock=lambda: clock[0])
    forever.read(first, load_series)
    clock[0] = 1e9
    forever.read(second, load_series)
    assert len(loads) == 3
    grown = summary([row("SPY", "ETF", 104.0), row("NEW", "Energy", 10.0)])
    grown["publication"]["snapshot_id"] = "snapshot-4"
    forever.read(grown, load_series)
    assert len(loads) == 4


def test_reader_does_not_keep_a_failed_load():
    attempts = []

    def load_series():
        attempts.append(1)
        if len(attempts) == 1:
            raise TimeoutError
        return {"1d": {"SPY": daily(growth(0.001, 30))}, "1mo": {}}

    reader = MarketBoardReader()
    with pytest.raises(TimeoutError):
        reader.read(summary([row("SPY", "ETF", 100.0)]), load_series)
    assert not reader.read(summary([row("SPY", "ETF", 100.0)]), load_series)["unavailable"]


def test_market_board_route_reads_every_member_in_one_bulk_load():
    from fastapi.testclient import TestClient

    from tests.realtime.test_ticker_vertical_slice import COHORT_ID, _numeric, stored_bars, ticker_app, ticker_fixture

    app, store = ticker_app()
    instruments = {int(member["instrument_id"]): member["ticker"] for member in ticker_fixture().members}
    plain, bulk = store.execute, []

    def execute(sql, params=()):
        if sql.startswith("SELECT snapshot.snapshot_key AS ticker, snapshot.source_manifest->'reference' AS reference"):
            store.statements.append(sql)
            store.result = [
                dict(ticker=found["snapshot_key"], reference=found["source_manifest"]["reference"])
                for snapshot_id in params[2]
                if (found := store.snapshots.get(str(snapshot_id))) and found["cohort_id"] == params[0]
            ]
        elif isinstance(params, dict) and "ids" in params:
            bulk.append((params["interval"], params["basis"], len(params["ids"])))
            store.statements.append(sql)
            store.result = [
                dict(key_text=str(instrument), instrument_id=instrument, interval=params["interval"],
                     adjustment_basis=params["basis"], bar_revision_id=bar["bar_revision_id"], bar_start=bar["bar_start"],
                     bar_end=bar["bar_end"], session_date=bar["bar_start"].date(), observed_at=bar["bar_end"],
                     source_kind="NATIVE_REST", provider_tier="MASSIVE_ADVANCED", open_price=_numeric(bar["open"]),
                     high_price=_numeric(bar["high"]), low_price=_numeric(bar["low"]), close_price=_numeric(bar["close"]),
                     volume=_numeric(bar["volume"]), vwap=None, transaction_count=None, payload_sha256=bar["payload_sha256"])
                for instrument in params["ids"]
                for bar in stored_bars().get((instruments[instrument], params["interval"], params["basis"]), [])
                if params["start"] <= bar["bar_start"] and bar["bar_end"] <= params["end"]
            ]
        else:
            plain(sql, params)

    store.execute = execute
    with TestClient(app) as client:
        response = client.get("/api/stocks/market-board", params={"cohort_id": str(COHORT_ID)})
        again = client.get("/api/stocks/market-board", params={"cohort_id": str(COHORT_ID)})
    assert response.status_code == again.status_code == 200
    board = response.json()
    assert board["contract"] == "market-board-v1" and board["provider_fetch_performed"] is False
    assert board["benchmarks"] == ["SPY", "QQQ"] and board["calendar"][-1] == board["session"]
    spy = next(item for item in board["instruments"] if item["key"] == "SPY")
    assert spy["returns"]["20"] is not None and spy["rotation"]["QQQ"]["trail"]
    assert len(spy["series"]) == len(board["calendar"])
    assert not board["unavailable"]
    assert board["seasonality"]["SPY"]["observations"] > 0
    # two bar reads for the whole cohort, once: not one per member, and not again for the second request
    assert bulk == [("1d", "ADJUSTED", len(instruments)), ("1mo", "ADJUSTED", len(instruments))]


# Dec 2 2026 (user): the market regime block.

def _regime_board(spy, qqq=None, stocks=None):
    """A board with SPY (and optionally QQQ and stocks) on the given closes; the summary row is each one's last close."""
    series = {"SPY": spy, **({"QQQ": qqq} if qqq else {}), **(stocks or {})}
    rows = [row(ticker, "ETF" if ticker in ("SPY", "QQQ") else "Financials", closes[-1]) for ticker, closes in series.items()]
    return build_market_board(summary(rows), {ticker: daily(closes) for ticker, closes in series.items()}, {})


def test_regime_trend_counts_the_sessions_since_the_cross_and_says_when_it_cannot_see_further():
    rising = growth(0.001, 260)
    market = _regime_board(rising)["regime"]["markets"][0]
    assert market["ticker"] == "SPY" and market["label"] == "S&P 500"
    trend = market["trend"]
    # the 200-session average exists from the 200th session on: 61 sessions, all above, the cross is not in view
    assert trend["above"] is True and trend["sessions"] == 61 and trend["complete"] is False
    assert trend["distance"] == pytest.approx(rising[-1] / (sum(rising[-200:]) / 200) - 1, abs=1e-6)
    assert len(market["average_series"]) == 252 and market["average_series"][-61] is not None
    assert market["average_series"][-62] is None
    # Dec 5 (user): the 20- and 50-day averages ride with the 200-day.
    for days in (20, 50):
        line = market[f"average{days}_series"]
        assert len(line) == 252 and line[-1] == pytest.approx(sum(rising[-days:]) / days, abs=1e-3)

    fell = rising[:250] + [rising[249] * 0.80] * 10  # ten sessions below after a long run above
    trend = _regime_board(fell)["regime"]["markets"][0]["trend"]
    assert trend["above"] is False and trend["sessions"] == 10 and trend["complete"] is True
    assert trend["since"] == sessions(260)[250].isoformat()


def test_regime_needs_two_hundred_sessions_for_the_trend_and_enough_for_the_usual_move():
    short = _regime_board(growth(0.001, 100))["regime"]["markets"][0]
    assert short["trend"] is None
    assert short["day"]["state"] is None and short["day"]["usual_move"] is None and short["day"]["sessions"] == 98
    assert short["typical_move"] == {"calm": None, "volatile": None, "calm_sessions": 0, "volatile_sessions": 0}


def test_regime_day_is_volatile_when_the_move_is_larger_than_the_usual_move_before_it():
    closes = [100.0]
    for index in range(1, 200):  # alternating moves of 0.2% and 0.4%: the usual (median) size sits between them
        closes.append(closes[-1] * (1.002 if index % 2 else 0.996))
    calm = _regime_board(closes + [closes[-1] * 1.001])["regime"]["markets"][0]["day"]
    assert calm["state"] == "CALM" and calm["move"] == pytest.approx(0.001, abs=1e-6)
    assert 0.002 <= calm["usual_move"] <= 0.004 and calm["sessions"] == 199
    wild = _regime_board(closes + [closes[-1] * 0.97])["regime"]["markets"][0]
    assert wild["day"]["state"] == "VOLATILE" and wild["day"]["move"] == pytest.approx(-0.03, abs=1e-6)
    # today is not in its own yardstick, and not in the typical sizes either
    assert wild["day"]["usual_move"] == calm["usual_move"]
    assert wild["typical_move"]["volatile"] == pytest.approx(0.004, abs=2e-4)
    assert wild["typical_move"]["calm"] == pytest.approx(0.002, abs=2e-4)


def test_regime_reads_every_broad_index_against_the_first_benchmarks_days():
    closes = [100.0]
    for index in range(1, 200):
        closes.append(closes[-1] * (1.002 if index % 2 else 0.996))
    doubled = [100.0]
    for index in range(1, 200):  # QQQ moves twice as far on the same days
        doubled.append(doubled[-1] * (1.004 if index % 2 else 0.992))
    regime = _regime_board(closes, doubled)["regime"]
    assert regime["reference"] == "SPY" and [market["ticker"] for market in regime["markets"]] == ["SPY", "QQQ"]
    qqq = regime["markets"][1]["typical_move"]
    assert qqq["volatile"] == pytest.approx(0.008, abs=4e-4) and qqq["calm"] == pytest.approx(0.004, abs=4e-4)
    assert qqq["calm_sessions"] + qqq["volatile_sessions"] == regime["markets"][0]["typical_move"]["calm_sessions"] \
        + regime["markets"][0]["typical_move"]["volatile_sessions"]


def test_breadth_history_carries_the_share_above_the_two_hundred_session_average():
    up, down = growth(0.001, 260), growth(-0.001, 260)
    board = _regime_board(growth(0.0005, 260), stocks={"JPM": up, "GS": down, "MS": up})
    history = board["breadth"]["history"]
    assert history[-1]["above_average200"] == pytest.approx(2 / 3, abs=1e-4)
    assert history[-1]["above_average50"] == pytest.approx(2 / 3, abs=1e-4)
    assert board["definitions"]["regime_average"] == 200 and board["definitions"]["usual_move_minimum"] == 120
    young = _regime_board(growth(0.0005, 120), stocks={"JPM": growth(0.001, 120)})
    assert young["breadth"]["history"][-1]["above_average200"] is None


def test_regime_is_absent_without_a_benchmark():
    board = build_market_board(summary([row("JPM", "Financials", 10.0)]), {"JPM": daily(growth(0.001))}, {})
    assert board["regime"] is None
