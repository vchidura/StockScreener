from datetime import date, datetime, timedelta, timezone
import csv
import json

import pytest

from scripts import evaluate_options_false_breakouts as cli
from research.options_false_breakouts import (
    AGREE,
    ALL_DTE,
    DISAGREE,
    EX_0DTE,
    OS_BAND,
    DailyBar,
    FalseBreakoutPolicy,
    daily_bar_from_session,
    label_name_day,
    os_band_context,
    summarize_false_breakouts,
    wilson_interval,
)
from research.options_opening_flow import ASK, BID, OpeningFlowPrint, StockBar

UTC = timezone.utc
SESSION = date(2026, 11, 19)
OPEN = datetime(2026, 11, 19, 14, 30, tzinfo=UTC)

# OR15 = [99, 101]; up breakout at bar 3, back inside at bar 5, below the range low at bar 8, then flat.
CLOSES = [100.0, 100.2, 100.5, 101.5, 101.2, 100.8, 100.2, 99.5, 98.5] + [98.5] * 21
FIRST_BARS = {0: (100.0, 101.0, 99.0), 1: (100.0, 100.8, 99.2), 2: (100.2, 100.9, 99.5), 3: (100.5, 101.6, 100.4)}


def session_bars(closes=CLOSES, *, name="NVDA", volume=None, first=FIRST_BARS):
    rows = []
    for index, close in enumerate(closes):
        if index in first:
            opening, high, low = first[index]
        else:
            opening = closes[index - 1]
            high, low = max(opening, close) + 0.1, min(opening, close) - 0.1
        rows.append(
            StockBar(
                name,
                OPEN + timedelta(minutes=5 * (index + 1)),
                close,
                open=opening,
                high=high,
                low=low,
                volume=volume,
            )
        )
    return rows


def daily_history(name="NVDA", sessions=15, close=100.0):
    first = date(2026, 10, 29)
    return [DailyBar(name, first + timedelta(days=offset), close, close + 1, close - 1, close) for offset in range(sessions)]


def label(bars=None, *, name="NVDA", prints=None, daily=None, closes=CLOSES, policy=FalseBreakoutPolicy()):
    bars = session_bars(closes, name=name) if bars is None else bars
    return label_name_day(
        bars,
        session_date=SESSION,
        underlyer=name,
        session_open=OPEN,
        session_close=OPEN + timedelta(minutes=5 * len(bars)),
        daily=daily_history(name) if daily is None else daily,
        prints=prints,
        available_from=OPEN,
        policy=policy,
    )


def find(name_day, kind, direction):
    return next(row for row in name_day.breakouts if row.level_kind == kind and row.direction == direction)


def flow(event_id, minutes, *, contract_type="CALL", side=ASK, premium=100_000, expiration=date(2026, 11, 27)):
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
        "INCLUDED",
        1,
        False,
        side,
        "HIGH",
    )


def test_policy_identity_is_versioned_and_never_grants_execution():
    policy = FalseBreakoutPolicy()
    identity = policy.identity()
    assert identity["version"] == "g106-opening-false-breakout-v1"
    assert identity["execution_permission"] is False
    assert policy.levels == ("OR15", "OR30", OS_BAND)
    assert "FADE_WITHIN_30M" in policy.guards and "LEAD_CONTRACT_SOLD" in policy.guards
    assert FalseBreakoutPolicy(giveback_arm_bp=50).sha256 != policy.sha256
    with pytest.raises(ValueError):
        FalseBreakoutPolicy(opening_range_minutes=(12,))
    with pytest.raises(ValueError):
        FalseBreakoutPolicy(flow_minimum_absolute_score=2)


def test_os_band_context_uses_fourteen_true_ranges_and_refuses_short_or_split_history():
    policy = FalseBreakoutPolicy()
    assert os_band_context(daily_history(), SESSION, policy) == (100.0, 2.0)
    assert os_band_context(daily_history(sessions=14), SESSION, policy) == "ATR_HISTORY_SHORT"
    split = daily_history()
    split[-1] = DailyBar("NVDA", split[-1].session_date, 50, 51, 49, 50)
    assert os_band_context(split, SESSION, policy) == "SPLIT_IN_ATR_WINDOW"
    rebuilt = daily_bar_from_session(session_bars(), SESSION)
    assert (rebuilt.open, rebuilt.high, rebuilt.low, rebuilt.close) == (100.0, 101.6, 98.4, 98.5)


def test_opening_range_breakout_fade_and_reversal_labels():
    name_day = label()
    assert name_day.status == "LABELED"
    assert name_day.levels["OR15"] == {"high": 101.0, "low": 99.0}
    up = find(name_day, "OR15", 1)
    assert up.breakout_at == OPEN + timedelta(minutes=20)
    assert up.entry_price == 101.5
    assert (up.bars_to_fade, up.bars_to_reversal) == (2, 5)
    assert up.false_within == {"30m": True, "60m": True}
    assert up.reversal_within == {"30m": True, "60m": True, "session": True}
    assert up.returns_bp["+30"] == pytest.approx((98.5 / 101.5 - 1) * 1e4)
    assert not up.worked_close
    record = up.record()
    assert record["contract"] == "g106-opening-breakout-label-v1"
    assert record["execution_permission"] is False
    # the range low is broken by the same bar that reverses the up breakout
    down = find(name_day, "OR15", -1)
    assert down.breakout_at == OPEN + timedelta(minutes=45)
    assert down.bars_to_fade is None and down.false_within == {"30m": False, "60m": False}


def test_after_the_fade_exits_at_the_next_open_and_classifies_the_path():
    up = find(label(), "OR15", 1)
    after = up.after_fade
    assert after["bars_to_fade"] == 2
    assert after["exit_price"] == 100.8
    assert after["exit_return_bp"] == pytest.approx((100.8 / 101.5 - 1) * 1e4, abs=1e-3)
    assert after["points"]["+30"]["position"] == "REVERSAL"
    assert after["points"]["+30"]["regret_bp"] == pytest.approx((98.5 / 100.8 - 1) * 1e4, abs=1e-3)


def test_os_band_breakout_needs_the_previous_close_inside_the_band():
    name_day = label()
    assert name_day.levels[OS_BAND]["upper"] == 101.0
    assert find(name_day, OS_BAND, 1).breakout_at == OPEN + timedelta(minutes=20)
    assert find(name_day, OS_BAND, -1).breakout_at == OPEN + timedelta(minutes=45)
    # a gap above the band is not a breakout until a close comes back inside and leaves again
    gap = [101.5, 101.6, 100.5, 101.4] + [101.4] * 8
    first = {0: (101.4, 101.7, 101.3)}
    rows = session_bars(gap, first=first)
    ups = [row for row in label(rows).breakouts if row.level_kind == OS_BAND and row.direction == 1]
    assert [row.breakout_at for row in ups] == [OPEN + timedelta(minutes=20)]


def test_windows_are_censored_when_the_session_ends_first():
    closes = [100.0, 100.2, 100.5] + [100.4] * 6 + [101.5, 101.6, 101.7]
    late = find(label(session_bars(closes)), "OR15", 1)
    assert late.bars_after == 2
    assert late.false_within == {"30m": None, "60m": None}
    assert late.returns_bp["+30"] is None


def test_incomplete_sessions_are_not_labeled():
    bars = session_bars()
    name_day = label(bars[:5] + bars[6:])
    assert name_day.status == "INCOMPLETE_SESSION"
    assert name_day.breakouts == ()
    assert name_day.record()["execution_permission"] is False


def test_stock_guards_fire_on_the_first_qualifying_bar():
    guards = find(label(), "OR15", 1).guards
    assert guards["FADE_WITHIN_5M"]["fired"] is False
    assert guards["FADE_WITHIN_15M"]["bars_after"] == 2
    assert guards["FADE_TWO_CLOSES"]["bars_after"] == 3
    assert guards["BREAKOUT_BAR_LOST"]["bars_after"] == 3
    assert guards["REVERSAL_OPPOSITE_SIDE"]["bars_after"] == 5
    assert guards["GIVEBACK_50"]["fired"] is False  # never armed: the peak was 10 bp
    assert guards["VWAP_CLOSE_AGAINST"] == {"available": False}
    assert guards["NAME_FLOW_AGAINST"] == {"available": False}
    fade = guards["FADE_WITHIN_15M"]
    assert fade["exit_return_bp"] == pytest.approx((100.8 / 101.5 - 1) * 1e4, abs=1e-3)
    assert fade["delta_close_bp"] == pytest.approx(fade["exit_return_bp"] - (98.5 / 101.5 - 1) * 1e4, abs=1e-2)


def test_vwap_and_giveback_guards_with_volume():
    closes = [100.0, 100.2, 100.5, 101.5, 101.9, 101.8, 101.7, 101.4] + [101.4] * 6
    guards = find(label(session_bars(closes, volume=1_000)), "OR15", 1).guards
    assert guards["VWAP_CLOSE_AGAINST"]["available"] is True
    # entry 101.5, peak = bar 4 high 102.0 (+49 bp, armed); half given back at the 101.7 close (bar 6),
    # all of it at the 101.4 close (bar 7)
    assert guards["GIVEBACK_50"]["bars_after"] == 3
    assert guards["GIVEBACK_100"]["bars_after"] == 4


def test_flow_at_the_breakout_is_causal_and_split_by_zero_dte():
    prints = [
        flow("bull", 10, premium=200_000),
        flow("zero-put", 11, contract_type="PUT", premium=500_000, expiration=SESSION),
        flow("after", 22, contract_type="PUT", premium=1_000_000),
        flow("sold-lead", 27, side=BID, premium=30_000),
    ]
    up = find(label(prints=prints), "OR15", 1)
    assert up.flow[ALL_DTE]["to_breakout"]["relation"] == DISAGREE
    assert up.flow[ALL_DTE]["to_breakout"]["classified_premium"] == 700_000
    assert up.flow[EX_0DTE]["to_breakout"]["relation"] == AGREE
    assert up.flow[ALL_DTE]["opening_window"]["causal"] is False
    assert up.flow["lead_contract"] == "O:NVDA261127C00150000"
    assert up.guards["NAME_FLOW_AGAINST"]["bars_after"] == 1
    assert up.guards["LEAD_CONTRACT_SOLD"]["bars_after"] == 2


def test_flow_guards_are_unavailable_without_prints_for_the_name():
    up = find(label(prints=[]), "OR15", 1)
    assert up.flow["name_retained_prints"] == 0
    assert up.guards["NAME_FLOW_AGAINST"] == {"available": False}


def test_summary_counts_rates_and_deterministic_intervals():
    assert wilson_interval(5, 10) == [23.7, 76.3]
    assert wilson_interval(0, 0) is None
    name_days = [label(), label(name="AMD")]
    summary = summarize_false_breakouts(name_days)
    again = summarize_false_breakouts(name_days)
    assert summary == again
    assert summary["contract"] == "g106-false-breakout-summary-v1"
    assert summary["execution_permission"] is False
    or15 = summary["levels"]["OR15"]
    assert or15["frequencies"]["overall"]["false_30m"]["k"] == 2
    assert or15["frequencies"]["name_days_both_sides"] == 2
    assert or15["after_false_breakout"]["false_30m"]["n"] == 2
    assert or15["guards"]["FADE_WITHIN_15M"]["fired"]["pct"] == 50.0


def _write_csv(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def test_offline_cli_reads_history_and_nightly_formats(tmp_path):
    history = tmp_path / "history.csv"
    header = (
        "ticker", "interval", "session_date", "bar_start_utc", "bar_end_utc", "open_price", "high_price",
        "low_price", "close_price", "volume", "availability_mode", "observed_utc",
    )
    rows = []
    for offset in range(15):
        day = date(2026, 10, 29) + timedelta(days=offset)
        rows.append(("NVDA", "1d", day.isoformat(), f"{day} 14:30:00", f"{day} 21:00:00", 100, 101, 99, 100, 1, "LIVE_OBSERVED", f"{day} 21:05:00"))
    closes = CLOSES + [98.5] * (78 - len(CLOSES))
    for bar in session_bars(closes, volume=500):
        start = bar.bar_end - timedelta(minutes=5)
        rows.append(
            ("NVDA", "5m", SESSION.isoformat(), f"{start:%Y-%m-%d %H:%M:%S}", f"{bar.bar_end:%Y-%m-%d %H:%M:%S}",
             bar.open, bar.high, bar.low, bar.close, 500, "LIVE_OBSERVED", f"{bar.bar_end:%Y-%m-%d %H:%M:%S}")
        )
    _write_csv(history, header, rows)
    prints = tmp_path / "flow.csv"
    _write_csv(
        prints,
        ("session_date", "event_id", "event_time", "underlyer", "contract_ticker", "premium", "size",
         "trade_treatment", "revision", "is_multi_leg", "side_class", "side_confidence"),
        [(SESSION.isoformat(), "e-1", (OPEN + timedelta(minutes=5)).isoformat(), "NVDA", "O:NVDA261127C00150000",
          500_000, 100, "INCLUDED", 1, "f", ASK, "HIGH")],
    )
    out = tmp_path / "out"
    assert cli.main(["--bars", str(history), "--prints", str(prints), "--out-dir", str(out)]) == 0
    run = json.loads((out / "run.json").read_text(encoding="utf-8"))
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    breakouts = [json.loads(line) for line in (out / "breakouts.jsonl").read_text(encoding="utf-8").splitlines()]
    assert run["contract"] == "g106-false-breakout-run-v1"
    assert run["execution_permission"] is False
    assert run["sessions"] == ["2026-11-19"] and run["sessions_with_prints"] == ["2026-11-19"]
    assert summary["name_days_labeled"] == 1
    up = next(row for row in breakouts if row["level_kind"] == "OR15" and row["direction"] == 1)
    assert up["guards"]["VWAP_CLOSE_AGAINST"]["available"] is True
    assert up["flow"]["ALL_DTE"]["to_breakout"]["relation"] == "AGREE"
    assert any(row["level_kind"] == OS_BAND for row in breakouts)

    # the nightly 5m export (psql offsets, no volume) joins the history for a new session
    nightly = tmp_path / "bars5m_20261120.csv"
    next_open = OPEN + timedelta(days=1)
    nightly_rows = []
    for index, close in enumerate(closes):
        end = next_open + timedelta(minutes=5 * (index + 1))
        local = (end - timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S") + "-08"
        nightly_rows.append(("NVDA", "5m", local, local, close, close + 0.2, close - 0.2, close, "RTH", "RAW_UNADJUSTED", "{}", "LIVE_OBSERVED", "t", local))
    _write_csv(
        nightly,
        ("ticker", "interval", "bar_start", "bar_end", "open_price", "high_price", "low_price", "close_price",
         "session_scope", "adjustment_basis", "quality_codes", "availability_mode", "is_final", "observed_at"),
        nightly_rows,
    )
    out2 = tmp_path / "out2"
    assert cli.main(["--bars", str(history), str(nightly), "--out-dir", str(out2), "--sessions", "2026-11-20"]) == 0
    days = [json.loads(line) for line in (out2 / "name_days.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [(row["session_date"], row["status"]) for row in days] == [("2026-11-20", "LABELED")]
    assert "VWAP_UNAVAILABLE_NO_VOLUME" in days[0]["reasons"]
    assert OS_BAND in days[0]["levels"]  # ATR from the history's daily bars plus the rebuilt Nov 19 session
