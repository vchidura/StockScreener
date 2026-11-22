from datetime import date, datetime, timedelta, timezone
import csv
import json

import pytest

from scripts import evaluate_options_opening_flow as cli
from research.options_opening_flow import (
    ASK,
    BID,
    OpeningFlowPolicy,
    OpeningFlowPrint,
    StockBar,
    score_opening_flow,
    stock_outcome,
    summarize_opening_flow,
)

UTC = timezone.utc
SESSION = date(2026, 11, 19)
OPEN = datetime(2026, 11, 19, 14, 30, tzinfo=UTC)


def flow(
    event_id,
    minutes,
    *,
    contract_type="CALL",
    side=ASK,
    premium=100_000,
    confidence="HIGH",
    multi=False,
    revision=1,
    treatment="INCLUDED",
    expiration=date(2026, 11, 27),
):
    return OpeningFlowPrint(
        event_id,
        SESSION,
        OPEN + timedelta(minutes=minutes),
        "NVDA",
        f"O:NVDA{expiration:%y%m%d}{'C' if contract_type == 'CALL' else 'P'}00150000",
        contract_type,
        expiration,
        premium,
        10,
        treatment,
        revision,
        multi,
        side,
        confidence,
    )


@pytest.mark.parametrize(
    "contract_type,side,bull,bear,direction",
    [
        ("CALL", ASK, 100_000, 0, 1),
        ("CALL", BID, 0, 100_000, -1),
        ("PUT", ASK, 0, 100_000, -1),
        ("PUT", BID, 100_000, 0, 1),
    ],
)
def test_the_four_signed_premium_cases(contract_type, side, bull, bear, direction):
    observation = score_opening_flow(
        [flow("one", 5, contract_type=contract_type, side=side)],
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN,
    )
    assert (observation.bullish_premium, observation.bearish_premium) == (bull, bear)
    assert observation.direction == direction


def test_half_open_window_deduplication_and_coverage():
    prints = [
        flow("before", -1),
        flow("open", 0, premium=200_000),
        flow("duplicate", 5, premium=50_000),
        flow("duplicate", 5, premium=50_000),
        flow("end", 30, premium=1_000_000),
    ]
    observation = score_opening_flow(
        prints,
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN + timedelta(minutes=4),
    )
    assert observation.classified_premium == 250_000
    assert observation.classified_prints == 2
    record = observation.record()
    assert record["minutes_observed"] == 26
    assert "OPENING_CAPTURE_PARTIAL" in record["reasons"]
    assert not record["execution_permission"]


def test_unknown_and_complex_premium_reduce_coverage_without_inventing_direction():
    observation = score_opening_flow(
        [
            flow("bull", 5, premium=100_000),
            flow("inside", 6, premium=500_000, side="INSIDE_SPREAD"),
            flow("complex", 7, premium=400_000, contract_type="PUT", multi=True),
            flow("low", 8, premium=300_000, contract_type="PUT", confidence="LOW"),
            flow("excluded", 9, premium=900_000, treatment="EXCLUDED"),
            flow("revision", 10, premium=900_000, revision=2),
        ],
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN,
    )
    assert observation.retained_premium == 1_300_000
    assert observation.classified_premium == 100_000
    assert observation.classified_share == pytest.approx(1 / 13)
    assert "CLASSIFIED_SHARE_BELOW_RESEARCH_FLOOR" in observation.reasons


def test_zero_dte_is_an_explicit_policy_cell():
    zero = flow("zero", 5, premium=300_000, expiration=SESSION)
    later = flow("later", 6, contract_type="PUT", premium=100_000)
    included = score_opening_flow(
        [zero, later], session_date=SESSION, underlyer="NVDA", session_open=OPEN, available_from=OPEN
    )
    excluded = score_opening_flow(
        [zero, later],
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN,
        policy=OpeningFlowPolicy(include_zero_dte=False),
    )
    assert included.score == pytest.approx(0.5)
    assert excluded.score == -1
    assert included.policy_sha256 != excluded.policy_sha256


def test_stock_outcomes_compare_flow_with_the_same_rows_momentum_control():
    observation = score_opening_flow(
        [flow("bear", 5, contract_type="PUT", premium=500_000)],
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN,
    )
    bars = [
        StockBar("NVDA", OPEN + timedelta(minutes=5), 101, open=100),
        StockBar("NVDA", OPEN + timedelta(minutes=30), 102),
        StockBar("NVDA", OPEN + timedelta(minutes=90), 104.04),
        StockBar("NVDA", datetime(2026, 11, 19, 21, tzinfo=UTC), 99.96),
    ]
    outcome = stock_outcome(
        observation,
        bars,
        session_close=datetime(2026, 11, 19, 21, tzinfo=UTC),
    )
    assert outcome["flow_direction"] == -1
    assert outcome["momentum_direction"] == 1
    assert outcome["relation"] == "AGAINST_MOVE"
    assert outcome["points"]["+60"]["flow_signed_return_pct"] == pytest.approx(-2)
    assert outcome["points"]["+60"]["momentum_signed_return_pct"] == pytest.approx(2)
    assert outcome["points"]["close"]["flow_signed_return_pct"] == pytest.approx(2)


def test_summary_uses_only_preregistered_research_candidates():
    strong = score_opening_flow(
        [flow("strong", 5, premium=500_000)],
        session_date=SESSION,
        underlyer="NVDA",
        session_open=OPEN,
        available_from=OPEN,
    )
    weak = score_opening_flow(
        [flow("weak-call", 5, premium=60_000), flow("weak-put", 6, contract_type="PUT", premium=40_000)],
        session_date=SESSION,
        underlyer="AMD",
        session_open=OPEN,
        available_from=OPEN,
    )
    outcomes = [
        {
            "session_date": SESSION.isoformat(),
            "underlyer": "NVDA",
            "points": {
                "+60": {"flow_signed_return_pct": 1.5, "momentum_signed_return_pct": 1.0},
                "close": {"flow_signed_return_pct": -0.5, "momentum_signed_return_pct": 0.25},
            },
        }
    ]
    summary = summarize_opening_flow([strong, weak], outcomes)
    assert summary["name_days"] == 2
    assert summary["research_candidates"] == 1
    assert summary["flow"]["+60"]["mean"] == 1.5
    assert summary["flow"]["close"]["win"] == 0
    assert not summary["execution_permission"]


def test_offline_cli_writes_versioned_observations_and_summary(tmp_path):
    prints = tmp_path / "prints.csv"
    with prints.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=(
                "session_date",
                "event_id",
                "event_time",
                "underlyer",
                "contract_ticker",
                "premium",
                "size",
                "trade_treatment",
                "revision",
                "is_multi_leg",
                "side_class",
                "side_confidence",
            ),
        )
        writer.writeheader()
        writer.writerow(
            {
                "session_date": SESSION.isoformat(),
                "event_id": "e-1",
                "event_time": (OPEN + timedelta(minutes=5)).isoformat(),
                "underlyer": "NVDA",
                "contract_ticker": "O:NVDA261127C00150000",
                "premium": 500_000,
                "size": 100,
                "trade_treatment": "INCLUDED",
                "revision": 1,
                "is_multi_leg": "false",
                "side_class": ASK,
                "side_confidence": "HIGH",
            }
        )
    bars = tmp_path / "bars.csv"
    with bars.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("ticker", "bar_end", "open_price", "close_price", "observed_at"))
        for minutes, opening, close in ((5, 100, 101), (30, "", 102), (90, "", 104), (390, "", 105)):
            at = OPEN + timedelta(minutes=minutes)
            writer.writerow(("NVDA", at.isoformat(), opening, close, at.isoformat()))
    out = tmp_path / "out"
    assert cli.main(
        [
            "--prints",
            str(prints),
            "--bars",
            str(bars),
            "--out-dir",
            str(out),
        ]
    ) == 0
    observation = json.loads((out / "observations.jsonl").read_text(encoding="utf-8"))
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    run = json.loads((out / "run.json").read_text(encoding="utf-8"))
    assert observation["contract"] == "g106-opening-flow-observation-v1"
    assert summary["research_candidates"] == 1
    assert run["execution_permission"] is False
