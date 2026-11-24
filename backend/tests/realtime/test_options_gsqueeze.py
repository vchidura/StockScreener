"""G106 G-SQUEEZE (Nov 23): a 5-minute gamma-squeeze detector on the Options window, RECORD only, behind
REALTIME_V3_GSQUEEZE (OFF / RECORD). OFF returns at once (no read, no line); RECORD logs one GSQUEEZE_RECORD line per
window; ON and anything else stop the window service at start; it never fails the window."""
from __future__ import annotations

import inspect
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime import advanced_options_gsqueeze as gs
from realtime.advanced_options_f0dte import F0DTETally

UTC = timezone.utc
SWITCH = gs.GSQUEEZE_SETTING
SESSION = date(2026, 11, 18)
OPEN = datetime(2026, 11, 18, 14, 30, tzinfo=UTC)
CLOSE = datetime(2026, 11, 18, 21, 0, tzinfo=UTC)
CUTOFF = datetime(2026, 11, 18, 19, 30, tzinfo=UTC)
POLICY = gs.GsqueezePolicy()


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)


def call(strike, *, name="GOOGL", days=2, instrument=None):
    expiry = SESSION + timedelta(days=days)
    return gs.WatchedCall(instrument_id=instrument or int(strike * 10), contract_id=1, catalog_version_id=1,
                          contract_ticker=f"O:{name}{expiry:%y%m%d}C{int(strike * 1000):08d}", underlyer=name,
                          strike=Decimal(str(strike)), expiration_date=expiry)


LONG, SHORT, FAR, PUTISH = call(290), call(295), call(400), call(280)
CALLS = (LONG, SHORT, FAR, PUTISH)
SPOT = {"GOOGL": Decimal("284")}
# 60 windows before 19:30 (14:30-19:25); 6,000 contracts before this window = 100 per window on average.
VOLUMES = {LONG.contract_ticker: 6_700, SHORT.contract_ticker: 2_000, FAR.contract_ticker: 9_000,
           PUTISH.contract_ticker: 7_000}
PREVIOUS = {LONG.contract_ticker: 6_000, SHORT.contract_ticker: 1_990, FAR.contract_ticker: 1_000,
            PUTISH.contract_ticker: 6_000}


def tally(ask=104_000, bid=2_700, volume=700, trades=114, inside=0):
    return F0DTETally(trades=trades, volume=volume, premium=Decimal(ask + bid + inside), ask_premium=Decimal(ask),
                      bid_premium=Decimal(bid), inside_premium=Decimal(inside), last_price=Decimal("1.95"))


LEVELS = {"available": True, "spot": 284.0, "call_wall": "285", "call_wall_pct": 0.352, "flip": "300",
          "flip_pct": 5.6, "spot_vs_flip": "BELOW", "gex_sign": "NEGATIVE", "regime_at_spot": "NEGATIVE_GAMMA",
          "zero_dte_share": 0.1, "peak_gamma_strike": "285", "observed_at": "2026-11-18T19:28:00+00:00"}


def window(*, previous=True, tallies=None, levels=None, spot_before=Decimal("283.5"), quotes=None, metrics=(),
           read_error=None, cutoff=CUTOFF):
    seen = {"journal": [], "context": []}

    def read_tallies(selected):
        seen["journal"].append([item.contract_ticker for item in selected])
        if read_error is not None:
            raise read_error
        found = tallies if tallies is not None else {LONG.contract_ticker: tally()}
        stats = {key: gs.ExchangeStats(prints=10, exchanges=20, max_exchanges_in_span=20) for key in found}
        return found, stats, {"events_read": 10, "read_ms": 1.0, "budget_skipped": []}

    def read_context(names):
        seen["context"].append(list(names))
        return {name: (levels if levels is not None else LEVELS) for name in names}

    document = gs.run_window(
        session_date=SESSION, cutoff=cutoff, window_id="w", calls=CALLS, spot=SPOT, volumes=VOLUMES, incomplete=set(),
        quotes=quotes if quotes is not None else {LONG.instrument_id: (1.95, 2.01), SHORT.instrument_id: (0.9, 1.0)},
        previous=None if not previous else {"volumes": PREVIOUS, "spots": {"GOOGL": spot_before},
                                            "committed_at": cutoff - timedelta(minutes=5)},
        committed_at=cutoff, read_tallies=read_tallies, read_context=read_context, metrics=metrics,
        session_bounds=(OPEN, CLOSE))
    return document, seen


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD")])
def test_mode_values(raw, expected):
    assert gs.gsqueeze_mode({} if raw is None else {SWITCH: raw}).value == expected


@pytest.mark.parametrize("raw", ["ON", "on", "SHADOW", "1"])
def test_on_and_any_other_value_are_refused(raw):
    with pytest.raises(ValueError, match=SWITCH):
        gs.gsqueeze_mode({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        gs.prepare_gsqueeze({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        gs.parse_gsqueeze_mode(2)


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch, capsys):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    for bad in ("ON", "YES"):
        monkeypatch.setenv(SWITCH, bad)
        with pytest.raises(ValueError, match=SWITCH):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    monkeypatch.setenv(SWITCH, "OFF")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    assert "GSQUEEZE_SETTING" not in capsys.readouterr().err
    monkeypatch.setenv(SWITCH, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    assert capsys.readouterr().err.count("GSQUEEZE_SETTING ") == 1


def test_the_window_records_after_its_run():
    from realtime import advanced_options_p8_window as window_module

    source = inspect.getsource(window_module.build_and_run_p8_serial_window)
    run = source.index("report = orchestrator.run_window(binding.window_id)")
    call_at = source.index("record_gsqueeze(")
    assert run < source.index("record_vterm(") < call_at < source.index("if started.enabled != frozenset(runners):")


def test_off_returns_at_once_and_touches_nothing(capsys):
    class Explodes:
        def __getattr__(self, name):
            raise AssertionError(f"touched {name}")

    for environ in ({}, {SWITCH: ""}, {SWITCH: "OFF"}):
        assert gs.record_gsqueeze(provider=Explodes(), binding=Explodes(), rolling=Explodes(), marks=Explodes(),
                                  reference=Explodes(), flow_environment=Explodes(), barrier_offset=None,
                                  cutoff=CUTOFF, environ=environ) is None
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_policy_is_hashed_and_record_only():
    document, sha = gs.policy()
    assert len(sha) == 64 and document["applied"] is False and document["execution_permission"] is False
    assert document["max_dte"] == 5 and document["surge_multiple"] == 5.0 and document["min_prints"] == 5


# ---- pure parts -------------------------------------------------------------------------------------------------------

def test_exchange_stats_counts_exchanges_inside_one_second():
    stats = gs.exchange_stats([(1000, 1), (1100, 2), (1500, 3), (2600, 4), (2700, 1)], span_ms=1000)
    assert (stats.prints, stats.exchanges, stats.max_exchanges_in_span) == (5, 4, 3)
    assert gs.exchange_stats([], span_ms=1000).max_exchanges_in_span == 0


def test_stage_one_keeps_short_dated_otm_calls_with_a_volume_estimate_far_above_their_average():
    candidates, counts = gs.stage_one(
        CALLS, session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES, previous=PREVIOUS,
        gap_seconds=300.0, incomplete=set(), mids={LONG.instrument_id: 1.98}, policy_value=POLICY)
    # LONG: 700 in the window vs 6,000 / 59 earlier windows -> in; SHORT: 10 < floor; FAR: 41% OTM; PUTISH (280) is in
    # the money.
    assert [item["call"] for item in candidates] == [LONG]
    assert counts["calls_in_scope"] == 2 and counts["below_floor"] == 1 and counts["passed"] == 1
    assert candidates[0]["estimate"] == 700 and candidates[0]["average_before"] == 101.7
    assert counts["prior_windows"] == 59
    none, counts = gs.stage_one(CALLS, session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT,
                                volumes=VOLUMES, previous=None, gap_seconds=None, incomplete=set(), mids={},
                                policy_value=POLICY)
    assert none == [] and counts["no_previous"] == 2


def test_stage_one_drops_a_cheap_marked_contract_and_scales_a_long_gap():
    _none, counts = gs.stage_one(
        (LONG,), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES,
        previous=PREVIOUS, gap_seconds=300.0, incomplete=set(), mids={LONG.instrument_id: 0.05}, policy_value=POLICY)
    assert counts["below_premium"] == 1
    scaled, _counts = gs.stage_one(
        (LONG,), session_date=SESSION, session_open=OPEN, cutoff=CUTOFF, spot=SPOT, volumes=VOLUMES,
        previous={LONG.contract_ticker: 5_300}, gap_seconds=600.0, incomplete=set(), mids={}, policy_value=POLICY)
    assert scaled[0]["estimate"] == 700.0  # 1,400 over 10 minutes -> 700 per 5


def test_aggressor_and_contract_verdicts():
    assert gs.classify_aggressor(tally(), index=False, policy_value=POLICY) == "BOUGHT"
    assert gs.classify_aggressor(tally(ask=30_000, bid=20_000), index=False, policy_value=POLICY) == "UNCLEAR"
    assert gs.classify_aggressor(tally(ask=1_000, bid=60_000), index=False, policy_value=POLICY) == "SOLD"
    candidate = {"call": LONG, "dte": 2, "otm_pct": 2.1, "estimate": 700.0, "day_volume": 6_700}
    (entry,) = gs.evaluate_contracts([candidate], {LONG.contract_ticker: tally()},
                                     {LONG.contract_ticker: gs.ExchangeStats(114, 20, 20)}, prints_reason=None,
                                     prior_windows=60, policy_value=POLICY)
    assert entry["verdict"] == "BOUGHT_CLUSTER" and entry["surge"] == 7.0 and entry["sweep_like"] is True
    (weak,) = gs.evaluate_contracts([candidate], {LONG.contract_ticker: tally(ask=20_000, volume=300, trades=3)}, {},
                                    prints_reason=None, prior_windows=60, policy_value=POLICY)
    assert weak["reasons"] == ["GSQ_SURGE_BELOW", "GSQ_PREMIUM_BELOW", "GSQ_AGGRESSOR_UNCLEAR", "GSQ_FEW_PRINTS"]
    (budget,) = gs.evaluate_contracts([candidate], {}, {}, prints_reason=None, prior_windows=60, policy_value=POLICY,
                                      skipped=[LONG.contract_ticker])
    assert budget["reasons"] == ["GSQ_JOURNAL_BUDGET"]


def test_gamma_context_is_the_call_wall_not_the_gex_sign():
    at = gs.gamma_context(LEVELS, policy_value=POLICY, strikes=[285.0])
    assert at["state"] == gs.AMPLIFYING and at["pressing"] and at["bought_at_wall"]
    through = gs.gamma_context({**LEVELS, "call_wall_pct": -0.5, "gex_sign": "POSITIVE"}, policy_value=POLICY)
    assert through["state"] == gs.AMPLIFYING and through["through"]
    far = gs.gamma_context({**LEVELS, "call_wall_pct": 3.5}, policy_value=POLICY)
    assert far["state"] == gs.NOT_AT_WALL
    assert gs.gamma_context({"available": False, "reason": "X"}, policy_value=POLICY)["state"] == gs.UNAVAILABLE


# ---- the window -------------------------------------------------------------------------------------------------------

def test_a_bought_cluster_with_the_stock_up_at_the_call_wall_is_a_setup():
    float_metric = SimpleNamespace(ticker="GOOGL", metric_kind=SimpleNamespace(value="TOTAL_FLOAT"),
                                   availability=SimpleNamespace(value="UNAVAILABLE"), value=None,
                                   reason_codes=("TOTAL_FLOAT_UNAVAILABLE",))
    document, seen = window(metrics=[float_metric])
    assert seen["journal"] == [[LONG.contract_ticker]] and seen["context"] == [["GOOGL"]]
    assert document["status"] == "OK" and document["setups"] == ["GOOGL"] and document["clusters"] == 1
    (name,) = document["names"]
    assert name["move_5m_bp"] == pytest.approx(17.6, abs=0.1) and name["gamma"]["state"] == gs.AMPLIFYING
    structure = name["structure"]
    assert structure["long_call"] == LONG.contract_ticker and structure["long_ask"] == 2.01
    vertical = structure["debit_vertical"]
    assert vertical["short"] == SHORT.contract_ticker and vertical["debit"] == pytest.approx(1.11)
    assert vertical["status"] == "OK" and vertical["width"] == 5.0
    fields = document["fields"]["GOOGL"]
    assert fields["free_float"]["availability"] == "UNAVAILABLE"
    assert fields["short_interest"]["availability"] == "NOT_IN_REFERENCE_STATE"
    assert document["short_interest"] == "SHORT_INTEREST_UNAVAILABLE" and document["applied"] is False


def test_missing_confirmations_are_a_flow_with_reasons():
    document, _ = window(spot_before=Decimal("284.5"), levels={**LEVELS, "call_wall_pct": 4.0})
    (name,) = document["names"]
    assert name["verdict"] == gs.SQUEEZE_FLOW and name["reasons"] == ["GSQ_STOCK_NOT_UP", "GSQ_NOT_AT_CALL_WALL"]
    document, _ = window(levels={"available": False, "reason": "NO_COMPLETE_CAPTURE"})
    assert document["names"][0]["reasons"] == ["GSQ_GAMMA_CONTEXT_UNAVAILABLE"]


def test_no_cluster_reads_no_context_and_no_previous_reads_no_journal():
    document, seen = window(tallies={LONG.contract_ticker: tally(ask=1_000, bid=60_000)})
    assert document["clusters"] == 0 and seen["context"] == [] and document["names"] == []
    document, seen = window(previous=False)
    assert document["status"] == "NO_PREVIOUS_CHECKPOINT" and seen["journal"] == []


def test_a_journal_failure_rejects_the_contracts_with_the_reason():
    document, _ = window(read_error=gs.SqueezePrintsUnavailable("JOURNAL_FILE_MISSING"))
    assert document["journal"]["reason"] == "JOURNAL_FILE_MISSING"
    assert document["contracts"][0]["reasons"] == ["GSQ_PRINTS_UNAVAILABLE"] and document["clusters"] == 0


def test_outside_the_entry_time_nothing_is_read():
    document, seen = window(cutoff=OPEN + timedelta(minutes=10))
    assert document["status"] == "OUTSIDE_TIME" and seen == {"journal": [], "context": []}


# ---- the journal read -------------------------------------------------------------------------------------------------

class _Semantics:
    def classify(self, conditions):
        multi = 99 in conditions
        return SimpleNamespace(known=True, volume_eligible=True, is_multi_leg=multi, is_cross=False, is_floor=False)


def _journal(path, generation, events):
    connection = sqlite3.connect(path)
    connection.executescript(
        "CREATE TABLE journal_metadata (singleton INTEGER PRIMARY KEY CHECK (singleton = 1), "
        "journal_generation TEXT NOT NULL, schema_version INTEGER NOT NULL, created_at TEXT NOT NULL);"
        "CREATE TABLE normalized_events (event_offset INTEGER PRIMARY KEY AUTOINCREMENT, instrument_id INTEGER NOT NULL,"
        " event_kind TEXT NOT NULL, source_timestamp INTEGER NOT NULL, price_text TEXT, size_text TEXT, bid_text TEXT,"
        " ask_text TEXT, conditions_json TEXT NOT NULL, exchange INTEGER);"
        "CREATE INDEX idx_normalized_event_instrument_time ON normalized_events (instrument_id, source_timestamp,"
        " event_offset);")
    connection.execute("INSERT INTO journal_metadata VALUES (1, ?, 1, 'x')", (str(generation),))
    connection.executemany(
        "INSERT INTO normalized_events (instrument_id,event_kind,source_timestamp,price_text,size_text,bid_text,"
        "ask_text,conditions_json,exchange) VALUES (?,?,?,?,?,?,?,?,?)", events)
    connection.commit()
    connection.close()


def test_read_squeeze_tallies_from_a_journal_file(tmp_path):
    generation = uuid5(NAMESPACE_URL, "journal")
    start = CUTOFF - timedelta(minutes=5)
    ms = int(start.timestamp() * 1000)
    path = tmp_path / "options.sqlite"
    i = LONG.instrument_id
    _journal(path, generation, [
        (i, "Q", ms - 30_000, None, None, "1.90", "2.00", "[]", None),
        (i, "T", ms - 1_000, "2.00", "50", None, None, "[1]", 1),       # before the window: not counted
        (i, "Q", ms + 500, None, None, "1.90", "2.00", "[]", None),
        (i, "T", ms + 1_000, "2.00", "100", None, None, "[1]", 1),      # at the ask
        (i, "T", ms + 1_200, "2.00", "100", None, None, "[1]", 2),      # at the ask, another exchange, same second
        (i, "T", ms + 1_400, "2.00", "100", None, None, "[1]", 3),
        (i, "Q", ms + 8_800, None, None, "1.90", "2.00", "[]", None),
        (i, "T", ms + 9_000, "1.90", "20", None, None, "[1]", 4),       # at the bid
        (i, "T", ms + 9_500, "1.95", "10", None, None, "[99]", 5),      # multi-leg: no exchange counted
    ])
    tallies, stats, read = gs.read_squeeze_tallies(
        path, calls=(LONG, SHORT), window_start=start, window_end=CUTOFF, barrier_offset=None,
        journal_generation=generation, semantics=_Semantics(), policy_value=POLICY)
    long = tallies[LONG.contract_ticker]
    assert (long.trades, long.volume, long.ask_premium, long.bid_premium) == (5, 330, Decimal("60000.00"),
                                                                              Decimal("3800.00"))
    assert stats[LONG.contract_ticker].exchanges == 4 and stats[LONG.contract_ticker].max_exchanges_in_span == 3
    assert tallies[SHORT.contract_ticker].trades == 0 and read["events_read"] == 9 and read["budget_skipped"] == []
    with pytest.raises(gs.SqueezePrintsUnavailable, match="JOURNAL_GENERATION_MISMATCH"):
        gs.read_squeeze_tallies(path, calls=(LONG,), window_start=start, window_end=CUTOFF, barrier_offset=None,
                                journal_generation=uuid5(NAMESPACE_URL, "other"), policy_value=POLICY)
    with pytest.raises(gs.SqueezePrintsUnavailable, match="JOURNAL_FILE_MISSING"):
        gs.read_squeeze_tallies(tmp_path / "missing.sqlite", calls=(LONG,), window_start=start, window_end=CUTOFF,
                                barrier_offset=None, journal_generation=None, policy_value=POLICY)
    spent = gs.GsqueezePolicy(journal_budget_seconds=0.0)
    tallies, _stats, read = gs.read_squeeze_tallies(
        path, calls=(LONG, SHORT), window_start=start, window_end=CUTOFF, barrier_offset=None,
        journal_generation=None, semantics=_Semantics(), policy_value=spent)
    assert tallies == {} and read["budget_skipped"] == [LONG.contract_ticker, SHORT.contract_ticker]


# ---- the hook ---------------------------------------------------------------------------------------------------------

def test_record_never_fails_the_window(capsys):
    binding = SimpleNamespace(enrollment=SimpleNamespace(control_plane=SimpleNamespace(session_date=SESSION),
                                                         activity_selection=None))
    result = gs.record_gsqueeze(provider=None, binding=binding, rolling=None, marks=(), reference=None,
                                flow_environment=None, barrier_offset=None, cutoff=CUTOFF, window_id="w",
                                environ={SWITCH: "RECORD"})
    assert result == {"status": "RECORD_FAILED"}
    line = capsys.readouterr().err.strip()
    assert line.startswith("GSQUEEZE_RECORD_FAILED ")
    document = json.loads(line.split(" ", 1)[1])
    assert document["status"] == "RECORD_FAILED" and document["session"] == str(SESSION)


def test_the_line_fits_docker_s_limit():
    from realtime.advanced_options_levels import render_line

    document, _ = window()
    document["contracts"] = document["contracts"] * 40
    line = render_line(gs.GSQUEEZE_RECORD_EVENT, document, gs.LINE_BYTE_LIMIT)
    assert len(line.encode("utf-8")) <= gs.LINE_BYTE_LIMIT
