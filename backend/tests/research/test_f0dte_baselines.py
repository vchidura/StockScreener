from datetime import date, datetime, timedelta, timezone
import csv
import json

import pytest

from realtime import options_alert_execution as oae
from realtime import options_alert_outcomes as oao
from scripts import evaluate_f0dte_baselines as cli
from research.f0dte_baselines import (
    ALERT_DELTA_UNAVAILABLE,
    ChainSnapshot,
    F0DTEBaselinePolicy,
    compare_f0dte_alert,
    select_matched_contract,
    summarize_sp6,
)
from research.options_opening_flow import StockBar

UTC = timezone.utc
SESSION = date(2026, 11, 20)
T0 = datetime(2026, 11, 20, 15, 0, tzinfo=UTC)
ALERTED = "O:NVDA261120C00150000"
WIDE = "O:NVDA261120C00155000"
LIQUID = "O:NVDA261120C00160000"


def alert(direction=1):
    kind = "CALL" if direction == 1 else "PUT"
    ticker = ALERTED if direction == 1 else "O:NVDA261120P00150000"
    return oao.OptionAlert(
        alert_id="f0-1",
        event_id="event-1",
        session_date=SESSION,
        detector="F0DTE",
        underlyer="NVDA",
        direction=direction,
        triggered_at=T0,
        market_data_time=T0,
        exit_deadline=T0 + timedelta(minutes=45),
        legs=(
            oao.Leg(0, "BUY", 1, 100, ticker, None, kind, 150.0, SESSION, 2.0),
        ),
        structure_type=f"LONG_{kind}",
        capital_at_risk=200,
        signal={"kind": "F0DTE_WINDOW", "id": f"{ticker}@{T0.isoformat()}", "at": T0.isoformat()},
    )


def snapshot(
    ticker,
    *,
    delta,
    bid=1.9,
    ask=2.1,
    observed=T0,
    quote_at=None,
    oi=1000,
    volume=1000,
):
    parsed = oao.parse_contract_ticker(ticker)
    return ChainSnapshot(
        ticker,
        parsed["root"],
        parsed["contract_type"],
        parsed["expiration_date"],
        parsed["strike"],
        bid,
        ask,
        quote_at or observed,
        observed,
        delta,
        oi,
        volume,
    )


def quote(ticker, minutes, bid, ask):
    at = T0 + timedelta(minutes=minutes)
    return oao.Quote(ticker, at, at, bid, ask, oao.SOURCE_CHAIN, ref=f"q-{minutes}")


def bars():
    return [
        StockBar("NVDA", T0 - timedelta(minutes=5), 100),
        StockBar("NVDA", T0, 101),
        StockBar("NVDA", T0 + timedelta(minutes=15), 102),
        StockBar("NVDA", T0 + timedelta(minutes=30), 103),
        StockBar("NVDA", T0 + timedelta(minutes=45), 104),
        StockBar("NVDA", datetime(2026, 11, 20, 21, tzinfo=UTC), 105),
    ]


def test_match_is_cost_first_inside_a_similar_delta_band():
    item = alert()
    selection = select_matched_contract(
        item,
        [
            snapshot(ALERTED, delta=0.40),
            snapshot(WIDE, delta=0.401, bid=1.80, ask=2.20),
            snapshot(LIQUID, delta=0.43, bid=1.98, ask=2.02),
        ],
    )
    assert selection.matched.contract_ticker == LIQUID
    assert selection.record(T0)["matched"]["delta_distance"] == pytest.approx(0.03)


def test_future_or_stale_quotes_cannot_enter_the_matched_baseline():
    item = alert()
    policy = F0DTEBaselinePolicy(maximum_delta_distance=0.10)
    selection = select_matched_contract(
        item,
        [
            snapshot(ALERTED, delta=0.40),
            snapshot(
                WIDE,
                delta=0.41,
                observed=T0,
                quote_at=T0 + timedelta(seconds=1),
            ),
            snapshot(
                LIQUID,
                delta=0.42,
                observed=T0,
                quote_at=T0 - timedelta(seconds=301),
            ),
        ],
        policy=policy,
    )
    assert selection.matched is None
    assert selection.stages["same_contract_role"] == 2
    assert selection.stages.get("causal_quote", 0) == 0


def test_alert_delta_is_required_instead_of_substituting_a_default():
    selection = select_matched_contract(
        alert(),
        [snapshot(ALERTED, delta=None), snapshot(LIQUID, delta=0.42)],
    )
    assert selection.matched is None and selection.reason == ALERT_DELTA_UNAVAILABLE


def test_comparison_reuses_dq6_and_reports_the_stock_direction():
    item = alert()
    snapshots = [
        snapshot(ALERTED, delta=0.40),
        snapshot(LIQUID, delta=0.43, bid=0.98, ask=1.02),
    ]
    quotes = [
        quote(ALERTED, 0, 1.9, 2.1),
        quote(ALERTED, 15, 2.4, 2.6),
        quote(ALERTED, 30, 2.9, 3.1),
        quote(ALERTED, 45, 3.4, 3.6),
        quote(ALERTED, 360, 3.9, 4.1),
        quote(LIQUID, 0, 0.98, 1.02),
        quote(LIQUID, 15, 1.18, 1.22),
        quote(LIQUID, 30, 1.38, 1.42),
        quote(LIQUID, 45, 1.58, 1.62),
        quote(LIQUID, 360, 1.78, 1.82),
    ]
    clock = oao.SessionClock(
        SESSION,
        datetime(2026, 11, 20, 14, 30, tzinfo=UTC),
        datetime(2026, 11, 20, 21, tzinfo=UTC),
        lambda day: datetime(day.year, day.month, day.day, 21, tzinfo=UTC),
    )
    record = compare_f0dte_alert(
        item,
        snapshots,
        oao.QuoteBook(quotes),
        bars(),
        clock=clock,
        execution_policy=oae.ExecutionPolicy(fee_per_contract=0),
    )
    assert record["selection"]["matched"]["contract_ticker"] == LIQUID
    assert record["stock_baseline"]["direction"] == 1
    assert record["stock_baseline"]["relation"] == "WITH_5M_TREND"
    assert record["alerted"]["execution"]["entry"]["cash"] == -210
    assert record["matched"]["execution"]["entry"]["cash"] == -102
    assert record["paired"]["+15"]["alerted_return_on_risk_pct"] == pytest.approx(
        (240 - 210) / 210 * 100,
        abs=1e-3,
    )
    assert record["paired"]["+15"]["matched_return_on_risk_pct"] == pytest.approx(
        (118 - 102) / 102 * 100,
        abs=1e-3,
    )
    assert record["paired"]["+15"]["stock_signed_return_pct"] == pytest.approx(
        (102 / 101 - 1) * 100,
    )
    assert not record["execution_permission"]


def test_summary_keeps_matched_coverage_and_preregistered_cells():
    base = {
        "session_date": SESSION.isoformat(),
        "product": "STOCK",
        "contract_type": "CALL",
        "selection": {"status": "MATCHED", "reason": None},
        "stock_baseline": {"relation": "WITH_5M_TREND"},
        "paired": {
            "+15": {
                "alerted_return_on_risk_pct": -10,
                "matched_return_on_risk_pct": -5,
                "matched_minus_alerted_pct": 5,
                "stock_signed_return_pct": 0.5,
            }
        },
    }
    missing = {
        **base,
        "selection": {"status": "UNAVAILABLE", "reason": "NO_MATCHED_CONTRACT"},
        "stock_baseline": {"relation": "AGAINST_5M_TREND"},
        "paired": {
            "+15": {
                "alerted_return_on_risk_pct": 2,
                "matched_return_on_risk_pct": None,
                "matched_minus_alerted_pct": None,
                "stock_signed_return_pct": -0.2,
            }
        },
    }
    summary = summarize_sp6([base, missing])
    assert summary["alerts"] == 2 and summary["matched"] == 1
    assert summary["selection_missing"] == {"NO_MATCHED_CONTRACT": 1}
    assert summary["all"]["+15"]["alerted"]["mean"] == -4
    assert summary["all"]["+15"]["matched"]["n"] == 1
    assert len(summary["groups"]) == 2
    assert not summary["execution_permission"]


def test_offline_cli_writes_a_paired_comparison(tmp_path):
    projection = {
        "session_date": SESSION.isoformat(),
        "detector_id": "F0DTE",
        "underlyer": "NVDA",
        "direction": 1,
        "triggered_at": T0.isoformat(),
        "exit_deadline": (T0 + timedelta(minutes=45)).isoformat(),
        "candidate_id": "candidate-1",
        "original_package": {
            "market_data_time": T0.isoformat(),
            "status": "AVAILABLE",
            "structure_type": "LONG_CALL",
            "capital_at_risk": "200",
            "legs": [
                {
                    "leg_index": 0,
                    "side": "BUY",
                    "ratio": 1,
                    "multiplier": 100,
                    "contract_ticker": ALERTED,
                    "contract_type": "CALL",
                    "expiration_date": SESSION.isoformat(),
                    "strike": "150",
                    "model_mark": "2.0",
                }
            ],
        },
        "observation": {
            "contract_ticker": ALERTED,
            "window_start": (T0 - timedelta(minutes=5)).isoformat(),
        },
    }
    alerts = tmp_path / "alerts.jsonl"
    alerts.write_text(
        json.dumps(
            {
                "alert_id": "f0-1",
                "event_id": "event-1",
                "lifecycle": "OPEN",
                "projection": projection,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    chain = tmp_path / "NVDA.csv"
    fields = (
        "session_date",
        "contract_ticker",
        "underlying",
        "contract_type",
        "expiration_date",
        "strike_price",
        "bid",
        "ask",
        "quote_at",
        "observed_at",
        "local_delta",
        "open_interest",
        "day_volume",
        "equity_cutoff",
    )
    with chain.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for ticker, strike, delta, bid, ask in (
            (ALERTED, 150, 0.40, 1.9, 2.1),
            (LIQUID, 160, 0.43, 0.98, 1.02),
        ):
            for minutes, move in ((0, 0), (15, 0.2), (30, 0.4), (45, 0.6), (360, 0.8)):
                at = T0 + timedelta(minutes=minutes)
                writer.writerow(
                    {
                        "session_date": SESSION,
                        "contract_ticker": ticker,
                        "underlying": "NVDA",
                        "contract_type": "call",
                        "expiration_date": SESSION,
                        "strike_price": strike,
                        "bid": bid + move,
                        "ask": ask + move,
                        "quote_at": at.isoformat(),
                        "observed_at": at.isoformat(),
                        "local_delta": delta,
                        "open_interest": 1000,
                        "day_volume": 1000,
                        "equity_cutoff": at.isoformat(),
                    }
                )
    bars_file = tmp_path / "bars.csv"
    with bars_file.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("ticker", "bar_end", "open_price", "close_price", "observed_at"))
        for row in bars():
            writer.writerow(("NVDA", row.bar_end.isoformat(), row.open or "", row.close, row.bar_end.isoformat()))
    out = tmp_path / "out"
    assert cli.main(
        [
            "--session-date",
            SESSION.isoformat(),
            "--alerts-file",
            str(alerts),
            "--chain-file",
            str(chain),
            "--bars-file",
            str(bars_file),
            "--out-dir",
            str(out),
            "--no-calendar",
            "--fee-per-contract",
            "0",
        ]
    ) == 0
    comparison = json.loads((out / "comparisons.jsonl").read_text(encoding="utf-8"))
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    run = json.loads((out / "run.json").read_text(encoding="utf-8"))
    assert comparison["selection"]["matched"]["contract_ticker"] == LIQUID
    assert summary["matched"] == 1
    assert run["execution_permission"] is False


def test_cli_reads_native_f0dte_alert_records_and_aggregates_minute_bars(tmp_path):
    ticker = ALERTED
    records = tmp_path / "window.jsonl"
    records.write_text(
        json.dumps(
            {
                "tag": "F0DTE_ALERT_RECORD",
                "doc": {
                    "contract_ticker": ticker,
                    "underlyer": "NVDA",
                    "cutoff": T0.isoformat(),
                    "window_start": (T0 - timedelta(minutes=5)).isoformat(),
                    "exit_deadline": (T0 + timedelta(minutes=45)).isoformat(),
                    "entry_limit": "2.10",
                    "bid": "1.90",
                    "ask": "2.10",
                    "event_id": "event-1",
                    "candidate_id": "candidate-1",
                    "direction": 1,
                    "structure_type": "LONG_CALL",
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    parsed = cli._alerts(records, SESSION)
    assert len(parsed) == 1
    assert parsed[0].legs[0].contract_ticker == ticker
    assert parsed[0].signal["id"] == f"{ticker}@{(T0 - timedelta(minutes=5)).isoformat()}"
    assert parsed[0].signal["entry_ask"] == "2.10"

    bars_file = tmp_path / "bars1m.csv"
    with bars_file.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("ticker", "interval", "bar_end", "open_price", "close_price", "observed_at"))
        for minute in range(1, 11):
            at = T0 - timedelta(minutes=10) + timedelta(minutes=minute)
            writer.writerow(("NVDA", "1m", at.isoformat(), 100 + minute / 10, 100 + minute / 10, at.isoformat()))
    aggregated = cli._bars([bars_file])
    assert [(row.bar_end, row.close) for row in aggregated] == [
        (T0 - timedelta(minutes=5), 100.5),
        (T0, 101.0),
    ]
