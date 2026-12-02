"""G106 RB8 (W11, Dec 2 2026): RB's own relative-activity baseline and the RECORD comparison
(options_relative_baseline)."""
from __future__ import annotations

import json
import random
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from realtime import options_relative_baseline as own
from realtime.contracts import canonical_sha256
from realtime.options_broad_scan import (
    DELTA_OK, ChainHistory, ContractChange, Observation, contract_change,
)
from realtime.options_broad_selector import (
    POLICY_DIRECTORY, Baseline, Trail, load_baseline, load_policy, select_candidates_v2, trailing_activity,
)

UTC = timezone.utc
DAY = date(2026, 12, 1)
OPEN = datetime(2026, 12, 1, 14, 30, tzinfo=UTC)
POLICY = load_policy()


def _observation(ticker, at, volume, vwap, *, underlying="AAPL", kind="call", strike="280", expiry=date(2026, 12, 18),
                 delta=0.35, spot="278", oi=1_000, updated=None):
    updated = (at - timedelta(seconds=3)) if updated is None and volume else updated
    return Observation(
        contract_ticker=ticker, underlying=underlying, contract_type=kind, expiration_date=expiry,
        strike_price=Decimal(strike), day_volume=volume, day_vwap=None if vwap is None else Decimal(vwap),
        day_last_updated=updated, open_interest=oi,
        last_trade_price=Decimal("2.00") if volume else None, last_trade_at=updated,
        bid=Decimal("1.95"), ask=Decimal("2.05"), quote_at=at - timedelta(seconds=1), underlying_price=Decimal(spot),
        observed_at=at, capture_id=f"c{at:%H%M}", capture_state="COMPLETE", equity_cutoff=at, delta=delta)


# ---- the switch ------------------------------------------------------------------------------------------------------

def test_the_switch_is_off_or_record_and_on_is_refused():
    assert own.relative_baseline_mode({}) == "OFF"
    assert own.relative_baseline_mode({own.RELATIVE_BASELINE_SETTING: " record "}) == "RECORD"
    assert own.start_relative_baseline_compare("OFF") is None
    with pytest.raises(ValueError, match="not accepted yet"):
        own.relative_baseline_mode({own.RELATIVE_BASELINE_SETTING: "ON"})
    with pytest.raises(ValueError, match="OFF or RECORD"):
        own.relative_baseline_mode({own.RELATIVE_BASELINE_SETTING: "V2"})


# ---- statistics ------------------------------------------------------------------------------------------------------

def test_percentiles_are_linear_like_numpy():
    numpy = pytest.importorskip("numpy")
    generator = random.Random(7)
    for size in (1, 2, 5, 37, 400):
        values = sorted(generator.uniform(0, 1_000) for _ in range(size))
        for q in (0.5, 0.95, 0.99):
            assert own.quantile(values, q) == pytest.approx(float(numpy.quantile(values, q)), rel=1e-12)
    assert own.quantile([], 0.5) == 0.0


# ---- the reconstruction is the live selector's trailing window -------------------------------------------------------

def _tape():
    """A synthetic AAPL chain: captures every 300 s from 09:35 New York, three contracts trading irregularly."""
    generator = random.Random(11)
    captures = [OPEN + timedelta(seconds=300 * index + 2) for index in range(1, 40)]
    state = {"O:AAPL261218C00280000": [0, Decimal("2"), None], "O:AAPL261218P00270000": [0, Decimal("1.5"), None],
             "O:AAPL261204C00300000": [0, Decimal("0.4"), None]}
    chain = []
    for at in captures:
        rows = []
        for ticker, values in state.items():
            if generator.random() < 0.6:
                traded = generator.choice((1, 5, 30, 80, 400))
                price = values[1] + Decimal(generator.choice((-5, 0, 5))) / 100
                values[1] = ((values[1] * values[0] + price * traded) / (values[0] + traded)).quantize(
                    Decimal("0.0001"))
                values[0] += traded
                values[2] = at - timedelta(seconds=generator.choice((1, 40, 200)))
            kind = "put" if "P0" in ticker else "call"
            expiry = date(2026, 12, 4) if "1204" in ticker else date(2026, 12, 18)
            rows.append(_observation(ticker, at, values[0] or None, str(values[1]) if values[0] else None,
                                     kind=kind, expiry=expiry, strike=ticker[-8:-3], updated=values[2]))
        chain.append((at, rows))
    return captures, chain


def test_the_stored_rows_give_the_live_trailing_window_at_every_traded_capture():
    captures, chain = _tape()
    history = ChainHistory(Trail())
    stored, live = [], {}
    for at, rows in chain:
        store, changes = history.observe(rows, DAY)
        stored.extend(store)
        for change in changes:
            ticker = change.observation.contract_ticker
            if change.state == DELTA_OK and change.volume:
                trailing = trailing_activity(history.trail.points(ticker), policy=POLICY, session_date=DAY,
                                             mid=change.observation.mid, last=change.observation.last_trade_price)
                live[(ticker, at)] = (change.volume, trailing.state, trailing.volume, trailing.premium)
    rebuilt = {(current.contract_ticker, current.observed_at): (change.volume, trailing.state, trailing.volume,
                                                                 trailing.premium)
               for current, change, trailing in own.trailing_points(
                   stored, [own.Capture(at, "COMPLETE") for at in captures], session_date=DAY, policy=POLICY)}
    assert len(stored) < sum(len(rows) for _at, rows in chain)          # only changed rows are stored
    assert rebuilt == live and sum(1 for value in live.values() if value[1] == "OK") > 30


def test_samples_round_trip_byte_for_byte_and_build_a_baseline_the_selector_loads(tmp_path):
    captures, chain = _tape()
    history = ChainHistory(Trail())
    stored = [row for _at, rows in chain for row in history.observe(rows, DAY)[0]]
    samples, reasons = own.session_samples(stored, [own.Capture(at, "COMPLETE") for at in captures],
                                           session_date=DAY, policy=POLICY)
    assert samples and "TRAIL_FIRST_15_MINUTES" in reasons
    first = own.write_samples(tmp_path / "a.csv.gz", samples)
    second = own.write_samples(tmp_path / "b.csv.gz", list(reversed(samples)))
    assert first == second and (tmp_path / "a.csv.gz").read_bytes() == (tmp_path / "b.csv.gz").read_bytes()
    back = own.read_samples(tmp_path / "a.csv.gz")
    assert len(back) == len(samples) and {row["contract_ticker"] for row in back} == {
        row["contract_ticker"] for row in samples}
    # Three more sessions of the same tape: a 4-session provisional file.
    days = [back] + [[{**row, "session": session} for row in back] for session in ("2026-11-25", "2026-11-27",
                                                                                   "2026-11-30")]
    document = own.build_document([row for rows in days for row in rows], name_volume={"AAPL": 868_066},
                                  etf_names=POLICY.broad_etf, names=["AAPL", "SPY"], sample_files={"a": first},
                                  daily_sessions=["2026-12-01"])
    assert document["provisional"] is True and document["minimum_expected_session"] == "2026-12-09"
    assert document["coverage"]["per_name"] == {"AAPL": {"sessions": 4, "samples": 4 * len(back)},
                                                "SPY": {"sessions": 0, "samples": 0}}
    assert document == own.build_document([row for rows in reversed(days) for row in rows],
                                          name_volume={"AAPL": 868_066}, etf_names=POLICY.broad_etf,
                                          names=["SPY", "AAPL"], sample_files={"a": first},
                                          daily_sessions=["2026-12-01"])
    baseline = Baseline(document, file_sha256=canonical_sha256(document))
    sample = back[-1]
    kwargs = dict(underlying="AAPL", instrument_class="STOCK", profile=sample["profile"],
                  contract_type=sample["contract_type"], slot=sample["slot"], group=sample["dte_group"], delta=0.35,
                  strike=Decimal(sample["contract_ticker"][-8:-3]), underlying_price=Decimal("278"),
                  lookup=POLICY.lookup)
    assert baseline.bucket(**kwargs, minimum_sessions=10) is None          # the policy minimum: not yet
    found = baseline.bucket(**kwargs, minimum_sessions=own.PROVISIONAL_MINIMUM_SESSIONS)
    assert found is not None and found.sessions == 4 and found.kind == "DELTA"


def test_the_minimum_session_count_and_its_expected_date():
    sessions = ["2026-11-25", "2026-11-27", "2026-11-30", "2026-12-01"]
    assert own.expected_minimum_session(sessions, minimum=10, holidays=own.NYSE_HOLIDAYS_2026_27) == "2026-12-09"
    assert own.expected_minimum_session(sessions, minimum=20, holidays=own.NYSE_HOLIDAYS_2026_27) == "2026-12-23"
    assert own.expected_minimum_session(sessions, minimum=3) == "2026-11-30"


# ---- the shipped file and its pin ------------------------------------------------------------------------------------

def test_the_shipped_own_file_is_pinned_provisional_and_covers_all_25_names(tmp_path):
    compare = own.start_relative_baseline_compare("RECORD")
    document = json.loads((POLICY_DIRECTORY / own.OWN_BASELINE_FILE).read_text(encoding="utf-8"))
    assert compare.sha256 == own.OWN_BASELINE_SHA256 == canonical_sha256(document)
    assert compare.provisional and document["source"]["sessions"] == ["2026-11-25", "2026-11-27", "2026-11-30",
                                                                      "2026-12-01"]
    assert document["coverage"]["names"] == document["coverage"]["names_with_samples"] == 25
    legacy = load_baseline(POLICY)
    assert len(legacy.name_volume) < len(document["name_median_daily_traded_volume"]) == 25
    changed = dict(document, provisional=False)
    (tmp_path / own.OWN_BASELINE_FILE).write_text(json.dumps(changed), encoding="utf-8")
    with pytest.raises(ValueError, match="is not the pinned"):
        own.start_relative_baseline_compare("RECORD", directory=tmp_path)


# ---- the RECORD comparison in the selector ---------------------------------------------------------------------------

def _changes():
    captures, chain = _tape()
    history = ChainHistory(Trail())
    trailing, changes = {}, []
    for at, rows in chain:
        _store, changes = history.observe(rows, DAY)
        trailing = {change.observation.contract_ticker: trailing_activity(
            history.trail.points(change.observation.contract_ticker), policy=POLICY, session_date=DAY,
            mid=change.observation.mid, last=change.observation.last_trade_price)
            for change in changes if change.state == DELTA_OK and change.volume}
        if any(item.state == "OK" for item in trailing.values()):
            last = (changes, trailing)
    return last


def test_off_changes_nothing_and_record_adds_only_its_key():
    changes, trailing = _changes()
    legacy = load_baseline(POLICY)
    off = select_candidates_v2(changes, session_date=DAY, policy=POLICY, baseline=legacy, trailing=trailing)
    assert "relative_baseline_compare" not in off.measurement
    compare = own.start_relative_baseline_compare("RECORD")
    record = select_candidates_v2(changes, session_date=DAY, policy=POLICY, baseline=legacy, trailing=trailing,
                                  relative_compare=compare)
    result = record.measurement.pop("relative_baseline_compare")
    assert record.measurement == off.measurement and record.candidates == off.candidates
    assert record.retained == off.retained
    assert result["mode"] == "RECORD" and result["applied"] is False and result["provisional"] is True
    assert result["minimum_sessions_policy"] == 10 and result["minimum_sessions_own"] == 3
    assert result["evaluated"] == sum(result["legacy"].values()) == sum(result["own"].values())
    assert result["own_at_policy_minimum"]["UNAVAILABLE"] == result["evaluated"]   # 4 sessions < 10


def test_a_failing_comparison_never_changes_the_selection():
    changes, trailing = _changes()
    legacy = load_baseline(POLICY)

    def broken(*_args, **_kwargs):
        raise RuntimeError("boom")

    off = select_candidates_v2(changes, session_date=DAY, policy=POLICY, baseline=legacy, trailing=trailing)
    record = select_candidates_v2(changes, session_date=DAY, policy=POLICY, baseline=legacy, trailing=trailing,
                                  relative_compare=broken)
    assert record.measurement.pop("relative_baseline_compare")["status"] == "FAILED"
    assert record.measurement == off.measurement and record.candidates == off.candidates


def test_the_broad_scan_reads_the_switch_at_start(monkeypatch):
    from realtime import options_broad_scan as scan

    lines = []
    monkeypatch.setenv("REALTIME_V3_OPTIONS_BROAD_SELECTOR", "V2")
    monkeypatch.delenv(own.RELATIVE_BASELINE_SETTING, raising=False)
    recorder = scan.start_broad_scan(emit=lambda event, document: lines.append((event, document)),
                                     fault=lambda **_k: None)
    assert recorder._relative_compare is None and "relative_baseline_compare" not in lines[-1][1]
    monkeypatch.setenv(own.RELATIVE_BASELINE_SETTING, "RECORD")
    recorder = scan.start_broad_scan(emit=lambda event, document: lines.append((event, document)),
                                     fault=lambda **_k: None)
    assert isinstance(recorder._relative_compare, own.RelativeBaselineCompare)
    assert lines[-1][1]["relative_baseline_compare"]["file_sha256"] == own.OWN_BASELINE_SHA256
    for selector in ("V1", "V2"):
        monkeypatch.setenv("REALTIME_V3_OPTIONS_BROAD_SELECTOR", selector)
        monkeypatch.setenv(own.RELATIVE_BASELINE_SETTING, "ON")
        with pytest.raises(ValueError, match="not accepted yet"):
            scan.start_broad_scan(emit=lambda *_a: None, fault=lambda **_k: None)
