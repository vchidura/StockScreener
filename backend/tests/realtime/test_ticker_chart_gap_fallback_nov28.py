"""Nov 28 2026 (fix session, P1-2 backend): a 5m chart whose session bar is missing is served with the gap labelled
(REALTIME_V2_API_CHART_GAP_FALLBACK), instead of the 503 RETAINED_INTERVAL_UNAVAILABLE of Nov 27 15:30-15:54."""
import logging
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest

import realtime.ticker_chart_gaps as gaps
from realtime.ticker_repository import RealtimeTickerWorkspaceRepository, TickerPublicationUnavailable

SWITCH = gaps.CHART_GAP_FALLBACK_SWITCH
OPEN = datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)  # Nov 27: early close 18:00 UTC
COHORT = UUID(int=7)


def bar(minutes, close=100.0):
    start = OPEN + timedelta(minutes=minutes)
    return dict(time=int(start.timestamp()), open=close, high=close, low=close, close=close, volume=10)


def five_minute(skip=(), last=70, day_before=True):
    points = []
    if day_before:
        previous = datetime(2026, 11, 25, 14, 30, tzinfo=timezone.utc)
        points += [dict(bar(0), time=int((previous + timedelta(minutes=5 * i)).timestamp())) for i in range(78)]
    points += [bar(minutes) for minutes in range(0, last + 5, 5) if minutes not in skip]
    return points


def payload(raw_history="NATIVE_5M_HISTORY_INCOMPLETE", count=100, **missing):
    return {
        "chart_refs": {"1d": "1d:ADJUSTED"},
        "chart_market_times": {"1d": "2026-11-25T21:00:00+00:00"},
        "missing_producers": dict({"raw_history": raw_history} if raw_history else {}, **missing),
        "patterns": {},
        "_chart_source": {
            "cohort_id": str(COHORT), "ticker": "XLB", "snapshot_id": str(UUID(int=9)),
            "provider_tier": "MASSIVE_ADVANCED", "instrument_id": 1, "security_id": str(UUID(int=2)),
            "bar_lineage": {"groups": {"5m:RAW_UNADJUSTED": {
                "count": count, "first_bar_start": "2026-11-25T14:30:00+00:00",
                "last_bar_end": "2026-11-27T15:45:00+00:00"}}},
        },
    }


def reader(monkeypatch, stored, points):
    repository = RealtimeTickerWorkspaceRepository(lambda: None, transaction_configured=True)
    loads = []
    monkeypatch.setattr(repository, "_snapshot", lambda *args, **kwargs: stored)

    def load_chart(source, group, times, interval):
        loads.append((group, times, interval))
        return points

    monkeypatch.setattr(repository, "_load_chart", load_chart)
    return repository, loads


def read(repository, interval="5m", period="1d", contract="chart"):
    return repository.read("XLB", contract, available_by=datetime(2026, 11, 27, 15, 46, tzinfo=timezone.utc),
                           cohort_id=COHORT, interval=interval, period=period, read_mode="retained")


def test_switch_values():
    assert gaps.chart_gap_fallback_mode({}) == "OFF"
    assert gaps.chart_gap_fallback_mode({SWITCH: "record"}) == "RECORD"
    assert gaps.chart_gap_fallback_mode({SWITCH: " ON "}) == "ON"
    with pytest.raises(ValueError):
        gaps.chart_gap_fallback_mode({SWITCH: "TRUE"})


def test_off_refuses_as_before_without_reading(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    repository, loads = reader(monkeypatch, payload(), five_minute(skip=(60,)))
    with pytest.raises(TickerPublicationUnavailable, match="RETAINED_INTERVAL_UNAVAILABLE"):
        read(repository)
    assert loads == []


def test_record_refuses_and_logs_once_per_snapshot(monkeypatch, caplog):
    monkeypatch.setenv(SWITCH, "RECORD")
    gaps._RECORDED.clear()
    repository, loads = reader(monkeypatch, payload(count=92), five_minute(skip=(60,)))
    with caplog.at_level(logging.WARNING):
        for _ in range(2):
            with pytest.raises(TickerPublicationUnavailable):
                read(repository)
    lines = [record.getMessage() for record in caplog.records if "TICKER_CHART_GAP_FALLBACK_RECORD" in record.getMessage()]
    # Nov 25 (78 bars) + Nov 27 14:30-15:45 (15 bars) = 93 expected; the group holds 92: one missing
    assert len(lines) == 1, lines
    assert "ticker=XLB interval=5m" in lines[0] and "bars=92 expected=93 missing=1" in lines[0]
    assert loads == []


def test_on_serves_the_lineage_group_with_each_hole_labelled(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    points = five_minute(skip=(0, 60, 65))  # the open bar and 15:30 / 15:35 missing
    repository, loads = reader(monkeypatch, payload(), points)
    chart = read(repository)
    assert loads == [("5m:RAW_UNADJUSTED", {"5m": "2026-11-27T15:45:00+00:00"}, "5m")]
    labelled = {point["time"]: point["gap_before"] for point in chart if "gap_before" in point}
    assert labelled == {bar(5)["time"]: 1, bar(70)["time"]: 2}
    assert all(set(point) == {"time", "open", "high", "low", "close", "volume"}
               for point in chart if point["time"] not in labelled)
    # the period filter is the published chart's: from the day before the last point
    assert min(point["time"] for point in chart) >= int(datetime(2026, 11, 26, tzinfo=timezone.utc).timestamp())
    assert read(repository) == chart and len(loads) == 1  # cached per snapshot under the gap key


@pytest.mark.parametrize("stored,interval,contract", [
    (payload(raw_history="RAW_SPLIT_WINDOW_REVIEW"), "5m", "chart"),     # mixed price scales keep the refusal
    (payload(raw_history="NATIVE_5M_HISTORY_NOT_RETAINED"), "5m", "chart"),
    (payload(**{"chart:5m": "SOMETHING"}), "5m", "chart"),               # a reason for the chart itself
    (payload(count=0), "5m", "chart"),                                    # nothing in the group
    (payload(), "15m", "chart"),                                          # only 5m
    (payload(), "30m", "patterns"),                                       # charts only
])
def test_on_keeps_every_other_refusal(monkeypatch, stored, interval, contract):
    monkeypatch.setenv(SWITCH, "ON")
    repository, loads = reader(monkeypatch, stored, five_minute(skip=(60,)))
    with pytest.raises(TickerPublicationUnavailable):
        read(repository, interval=interval, contract=contract)
    assert loads == []


def test_labels_and_counts():
    complete = five_minute()
    assert gaps.label_chart_gaps(complete, "5m") == complete
    assert all(a is b for a, b in zip(gaps.label_chart_gaps(complete, "5m"), complete))
    assert gaps.expected_bar_count("2026-11-27T14:30:00+00:00", "2026-11-27T18:00:00+00:00", "5m") == 42
    assert gaps.expected_bar_count("2026-11-26T14:30:00+00:00", "2026-11-28T00:00:00+00:00", "5m") == 42  # holiday
    assert gaps.gap_fallback_group({"chart_refs": {"5m": "x"}}, "5m") is None
