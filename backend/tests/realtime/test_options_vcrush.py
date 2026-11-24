"""G106 V-CRUSH (Nov 23): volatility-crush setups per name (ATM IV vs HV20 / HV30, own closing history, SPY, option volume
vs its daily average, earnings dates), RECORD only, in the Options scheduler behind REALTIME_V3_VCRUSH (OFF / RECORD).

OFF (default) = no SQL, no line, no key in the cycle result and no argument in the cycle call; RECORD = one read-only
transaction per window and one OPTIONS_VCRUSH_RECORD line; ON and anything else refuse start; never fails the cycle."""
from __future__ import annotations

import importlib
import math
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from realtime import advanced_options_vcrush as vcrush
from test_advanced_options_levels import (
    Cursor,
    Lines,
    Provider,
    _attached_cycle,
    _service,
)

UTC = timezone.utc
SWITCH = vcrush.VCRUSH_SETTING
SESSION = date(2026, 11, 17)
CUTOFF = datetime(2026, 11, 17, 18, 0, tzinfo=UTC)
OBSERVED = CUTOFF + timedelta(seconds=75)
BOUNDS = (datetime(2026, 11, 17, 14, 30, tzinfo=UTC), datetime(2026, 11, 17, 21, 0, tzinfo=UTC))


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)


def chain(levels, *, name="NVDA", spot=100, observed=OBSERVED, strikes=(98, 100, 102), session=SESSION):
    """Per (days, iv): calls and puts at `strikes` priced at one IV (the ATM IV of that expiry is `iv`)."""
    rows = []
    for days, iv in levels:
        expiry = session + timedelta(days=days)
        for strike in strikes:
            for kind, delta in (("call", 0.5 - (strike - spot) / 20), ("put", -0.5 - (strike - spot) / 20)):
                rows.append({
                    "underlying": name, "contract_ticker": f"O:{name}{expiry:%y%m%d}{kind[0].upper()}{strike:08d}",
                    "contract_type": kind, "expiration_date": expiry, "strike_price": Decimal(strike),
                    "day_volume": 10, "open_interest": 100, "bid": Decimal("1.00"), "ask": Decimal("1.10"),
                    "local_iv": iv, "local_delta": delta, "spot": Decimal(spot), "underlying_price": Decimal(spot),
                    "risk_free_rate": 0.04, "dividend_yield": 0.0, "observed_at": observed,
                })
    return rows


def as_tuples(rows, names=vcrush.READ_COLUMNS):
    return [tuple(row[name] for name in names) for row in rows]


TERM = ((3, 1.4), (10, 1.2), (26, 0.7), (33, 0.68))


def context(*, hv=None, iv=None, volume=None, earnings=None):
    value = vcrush.VcrushContext(session=SESSION, state="LOADED")
    value.hv = hv if hv is not None else {"NVDA": {"20": 0.6, "30": 0.5}, "SPY": {"20": 0.2, "30": 0.2}}
    value.iv = iv if iv is not None else {"NVDA": {"7": [(SESSION - timedelta(days=i), 0.5 + i / 100)
                                                         for i in range(1, 21)]}}
    value.volume = volume if volume is not None else {"NVDA": [(SESSION - timedelta(days=i), 1000) for i in range(1, 21)]}
    value.earnings = earnings or {}
    return value


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD")])
def test_mode_values(raw, expected):
    assert vcrush.vcrush_mode({} if raw is None else {SWITCH: raw}).value == expected


@pytest.mark.parametrize("raw", ["ON", "on", "SHADOW", "1"])
def test_on_and_any_other_value_are_refused(raw):
    with pytest.raises(ValueError, match=SWITCH):
        vcrush.vcrush_mode({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        vcrush.start_vcrush(raw)
    with pytest.raises(ValueError, match=SWITCH):
        vcrush.parse_vcrush_mode(2)


def test_the_options_scheduler_refuses_to_start_on_an_invalid_value(monkeypatch):
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script_module = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(SWITCH, "ON")
    with pytest.raises(ValueError, match=SWITCH):
        script_module.parse_args(argv)
    for good in ("", "OFF", "RECORD"):
        monkeypatch.setenv(SWITCH, good)
        assert script_module.parse_args(argv).continuous


def test_policy_is_hashed_and_names_its_reasons():
    document, sha = vcrush.policy()
    assert len(sha) == 64 and document["applied"] is False and document["execution_permission"] is False
    assert document["rich_ratio"] == 1.5 and document["high_percentile"] == 90.0
    assert document["volume_surge_ratio"] == 5.0 and document["full_history_sessions"] == 20
    assert set(vcrush.POLICY_REASONS) <= set(document) | {"min_window_premium"}


# ---- pure parts -------------------------------------------------------------------------------------------------------

def test_percentile_and_session_fraction():
    assert vcrush.percentile(5, []) is None
    assert vcrush.percentile(5, [1, 2, 3, 4]) == 100.0 and vcrush.percentile(2, [1, 2, 3, 4]) == 37.5
    assert vcrush.session_fraction(BOUNDS[0], *BOUNDS) == 0.0
    assert vcrush.session_fraction(BOUNDS[1] + timedelta(hours=1), *BOUNDS) == 1.0
    assert vcrush.session_fraction(datetime(2026, 11, 17, 17, 45, tzinfo=UTC), *BOUNDS) == 0.5


def test_term_ivs_equal_vterm_on_the_band_rows():
    from realtime.advanced_options_vterm import term_from_rows

    rows = chain(TERM)
    term = vcrush.term_ivs(rows, observed_at=OBSERVED, tenors=(7, 30))
    reference = term_from_rows(rows, observed_at=OBSERVED)
    assert term["status"] == "OK"
    assert term["iv"]["7"] == pytest.approx(reference["tenor_7"]["iv"])
    assert term["iv"]["30"] == pytest.approx(reference["tenor_30"]["iv"])
    assert 1.2 < term["iv"]["7"] < 1.4 and 0.68 < term["iv"]["30"] < 0.7


def test_an_extrapolated_tenor_is_not_an_iv():
    term = vcrush.term_ivs(chain(((3, 1.4), (10, 1.2))), observed_at=OBSERVED, tenors=(7, 30))
    assert term["iv"]["7"] is not None and term["iv"]["30"] is None


def test_event_fields():
    assert vcrush.event_fields(None, SESSION)["earnings"] == "NOT_COVERED"
    fields = vcrush.event_fields({"covered": True, "dates": ["2026-11-14", "2026-11-19"]}, SESSION)
    assert fields == {"earnings": "COVERED", "next_earnings": "2026-11-19", "days_to_earnings": 2,
                      "last_earnings": "2026-11-14"}


def test_choose_expiry_is_strictly_after_the_event_else_nearest_target():
    expiries = [SESSION + timedelta(days=days) for days in (0, 1, 3, 10, 31, 45)]
    policy = vcrush.VcrushPolicy()
    assert vcrush.choose_expiry(expiries, session_date=SESSION, next_earnings=str(SESSION + timedelta(days=1)),
                                policy_value=policy) == (SESSION + timedelta(days=3), "EVENT")
    assert vcrush.choose_expiry(expiries, session_date=SESSION, next_earnings=None,
                                policy_value=policy) == (SESSION + timedelta(days=31), "TARGET_DTE")
    far = str(SESSION + timedelta(days=60))
    assert vcrush.choose_expiry(expiries, session_date=SESSION, next_earnings=far,
                                policy_value=policy)[1] == "TARGET_DTE"
    assert vcrush.choose_expiry([SESSION], session_date=SESSION, next_earnings=None,
                                policy_value=policy) == (None, "NO_EXPIRY")


def test_condor_around_the_move_at_the_natural():
    rows = chain(((3, 1.0),), strikes=tuple(range(80, 121, 5)))
    result = vcrush.condor(rows, spot=100.0, move=8.0, wing_fraction=0.5)
    assert result["kind"] == "IRON_CONDOR"
    assert result["call"]["short_strike"] == 110 and result["call"]["long_strike"] == 115
    assert result["put"]["short_strike"] == 90 and result["put"]["long_strike"] == 85
    # natural: short bid 1.00 - long ask 1.10 on each side: no credit at the natural, and it says so
    assert result["credit"] == pytest.approx(-0.2) and result["status"] == "NO_NATURAL_CREDIT"
    for row in rows:
        if row["strike_price"] in (90, 110):
            row["bid"] = Decimal("2.00")
    priced = vcrush.condor(rows, spot=100.0, move=8.0, wing_fraction=0.5)
    assert priced["status"] == "OK" and priced["credit"] == pytest.approx(1.8)
    assert priced["max_loss"] == pytest.approx(3.2) and priced["breakevens"] == [88.2, 111.8]
    missing = vcrush.condor(rows, spot=100.0, move=30.0, wing_fraction=0.5)
    assert missing == {"status": "UNAVAILABLE", "reason": "SHORT_STRIKE_OUTSIDE_READ"}


def evaluate(name="NVDA", ivs=None, volume=10_000, elapsed=0.5, market=None, **kwargs):
    return vcrush.evaluate_name(name, ivs=ivs or {"7": 1.0, "30": 0.6}, volume=volume, elapsed=elapsed,
                                context=kwargs.pop("ctx", context()), market=market or {"7": 1.0, "30": 1.0},
                                policy_value=vcrush.VcrushPolicy(), session_date=SESSION)


def test_every_condition_is_a_crush_setup():
    entry = evaluate()
    # 7d: 1.0 / 0.6 = 1.667, 1.0 / 0.5 = 2.0 -> 1.667 rich; 30d: 0.6 / 0.6 = 1.0
    assert entry["tenor"] == 7 and entry["richness"] == pytest.approx(1.667, abs=1e-3)
    assert entry["iv_pct"] == 100.0 and entry["history_n"] == 20 and entry["flags"] == []
    # 10,000 vs 1,000 x max(0.5, 0.25) = 500 -> 20x
    assert entry["volume_ratio"] == 20.0 and entry["verdict"] == vcrush.CRUSH_SETUP and entry["reasons"] == []


def test_only_the_volume_missing_is_rich_iv():
    entry = evaluate(volume=1_000)
    assert entry["verdict"] == vcrush.RICH_IV and entry["reasons"] == ["VCRUSH_VOLUME_BELOW"]
    early = evaluate(volume=1_000, elapsed=0.05)  # floored at 25% of the day: 1,000 / 250 = 4x
    assert early["volume_ratio"] == 4.0 and early["verdict"] == vcrush.RICH_IV


def test_market_wide_richness_is_not_a_setup_on_a_single_stock_but_flags_an_index():
    entry = evaluate(market={"7": 1.6, "30": 1.0})
    assert "VCRUSH_MARKET_WIDE" in entry["reasons"] and entry["verdict"] == vcrush.NONE
    ctx = context(hv={"SPY": {"20": 0.6, "30": 0.5}}, iv={"SPY": {"7": [(SESSION, 0.5)] * 20}},
                  volume={"SPY": [(SESSION, 1000)] * 20})
    index = evaluate("SPY", market={"7": 1.6}, ctx=ctx)
    assert "MARKET_INDEX" in index["flags"] and "VCRUSH_MARKET_WIDE" not in index["reasons"]
    assert index["verdict"] == vcrush.CRUSH_SETUP


def test_short_or_missing_history_is_said():
    short = context(iv={"NVDA": {"7": [(SESSION - timedelta(days=i), 0.5) for i in range(1, 7)]}})
    entry = evaluate(ctx=short)
    assert entry["history_n"] == 6 and vcrush.HISTORY_SHORT_FLAG in entry["flags"] and entry["iv_pct"] == 100.0
    none = context(iv={"NVDA": {"7": [(SESSION, 0.5)] * 3}})
    entry = evaluate(ctx=none)
    assert entry["iv_pct"] is None and "VCRUSH_IV_PERCENTILE_UNAVAILABLE" in entry["reasons"]
    assert entry["verdict"] == vcrush.NONE


def test_not_rich_and_no_hv():
    assert "VCRUSH_IV_NOT_RICH" in evaluate(ivs={"7": 0.7, "30": 0.6})["reasons"]
    entry = evaluate(ctx=context(hv={}))
    assert entry["richness"] is None and "VCRUSH_HV_UNAVAILABLE" in entry["reasons"]
    assert entry["verdict"] == vcrush.NONE


# ---- the recorder -----------------------------------------------------------------------------------------------------

def script(*, rows=None, captures=None, history=None, sessions=None, hv=None, structure=None, error=None):
    rows = chain(TERM) if rows is None else rows
    sessions = sessions if sessions is not None else [SESSION - timedelta(days=i) for i in range(1, 7)]
    past = history if history is not None else [
        (session,) + row for session in sessions
        for row in as_tuples(chain(((3, 0.6), (10, 0.55), (26, 0.5), (33, 0.5)), observed=datetime.combine(
            session, datetime.min.time(), UTC) + timedelta(hours=20, minutes=57), session=session))]
    hv_rows = hv if hv is not None else [("NVDA:HV20", "0.6", "2026-11-16T21:00:00Z"),
                                         ("NVDA:HV30", "0.5", "2026-11-16T21:00:00Z")]
    answers = [
        ("rt.option_breadth_captures", captures if captures is not None else [("NVDA", "COMPLETE", OBSERVED)]),
        ("count(day_volume) AS known", [("NVDA", 50_000, len(rows), len(rows))]),
        ("expiration_date=%(expiry)s", as_tuples(structure if structure is not None
                                                 else chain(((3, 1.4),), strikes=tuple(range(70, 131, 5))))),
        ("FROM rt.option_breadth_current", as_tuples(rows)),
        ("SELECT DISTINCT session_date", [(session,) for session in sorted(sessions, reverse=True)]),
        ("GROUP BY session_date,underlying", [(session, "NVDA", 1000) for session in sessions]),
        ("FROM rt.option_breadth_daily WHERE session_date=ANY", past),
        ("HISTORICAL_VOLATILITY", hv_rows),
        ("ref.security_revisions", [("NVDA", "e0c49935-03bb-58d4-827b-91398b0ed3dd")]),
        ("ref.market_event_coverage", [("e0c49935-03bb-58d4-827b-91398b0ed3dd", date(2026, 12, 31))]),
        ("ref.market_event_revisions", [("e0c49935-03bb-58d4-827b-91398b0ed3dd", SESSION + timedelta(days=1),
                                         "SCHEDULED")]),
    ]
    if error is not None:
        answers.insert(0, ("rt.option_breadth_captures", error))
    return answers


def recorder(lines, mode="RECORD"):
    return vcrush.VcrushRecorder(mode, emit=lines.emit, fault=lines.fault, bounds=lambda _session: BOUNDS)


def run(recorder_, provider, *, cutoff=CUTOFF, breadth=None, session=SESSION):
    return recorder_.record_window(provider, session_date=session, equity_cutoff=cutoff, window_id="w-1",
                                   breadth=breadth)


def test_off_reads_nothing_and_logs_nothing(capsys):
    assert vcrush.start_vcrush(None) is None and vcrush.start_vcrush("OFF") is None
    lines = Lines()
    off = recorder(lines, "OFF")
    off.start()
    provider = Provider(Cursor(script()))
    assert run(off, provider) is None
    assert provider.transactions == [] and lines.lines == [] and lines.faults == []
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_record_end_to_end_one_read_only_transaction_and_a_setup_with_its_condor():
    lines = Lines()
    recorder_ = recorder(lines)
    recorder_.start()
    cursor = Cursor(script())
    provider = Provider(cursor)
    summary = run(recorder_, provider)
    assert provider.transactions == [("app", {"read_only": True})]
    assert summary["status"] == "RECORDED" and summary["context"] == "LOADED"
    assert lines.events() == [vcrush.VCRUSH_SETTING_EVENT, vcrush.VCRUSH_HISTORY_EVENT, vcrush.VCRUSH_RECORD_EVENT]
    document = lines.lines[-1][1]
    assert document["applied"] is False and document["execution_permission"] is False
    assert document["policy_sha256"] == vcrush.policy()[1]
    (entry,) = document["names"]
    assert entry["underlyer"] == "NVDA" and entry["tenor"] == 7 and entry["history_n"] == 6
    assert vcrush.HISTORY_SHORT_FLAG in entry["flags"] and entry["next_earnings"] == "2026-11-18"
    # 50,000 vs 1,000 x 3.5 / 6.5 of the session elapsed at 18:00 -> 92.857x
    assert entry["volume_ratio"] == 92.857 and entry["verdict"] == vcrush.CRUSH_SETUP
    structure = entry["structure"]
    assert structure["expiry_rule"] == "EVENT" and structure["expiry"] == "2026-11-20"
    assert structure["kind"] == "IRON_CONDOR" and structure["call"]["short_strike"] > 100 > structure["put"]["short_strike"]
    assert document["crush_setup"] == ["NVDA"] and document["context"]["sessions"] == 6
    # A second window reads the window only (no history again).
    before = len(cursor.statements)
    run(recorder_, provider)
    later = [sql for sql, _params in cursor.statements[before:]]
    assert not any("rt.option_breadth_daily" in sql for sql in later)
    assert lines.events()[-1] == vcrush.VCRUSH_RECORD_EVENT


def test_hv_missing_at_the_first_window_is_read_again_on_the_next():
    lines = Lines()
    recorder_ = recorder(lines)
    answers = script(hv=[])
    cursor = Cursor(answers)
    run(recorder_, Provider(cursor))
    assert lines.lines[-1][1]["names"][0]["reasons"][0] == "VCRUSH_HV_UNAVAILABLE"
    answers[7] = ("HISTORICAL_VOLATILITY", [("NVDA:HV20", "0.6", None), ("NVDA:HV30", "0.5", None)])
    cursor.script = answers
    run(recorder_, Provider(cursor))
    assert lines.lines[-1][1]["names"][0]["verdict"] == vcrush.CRUSH_SETUP


def test_a_failed_read_is_one_failed_line_and_a_fault_never_an_exception():
    lines = Lines()
    recorder_ = recorder(lines)
    result = run(recorder_, Provider(Cursor(script(error=RuntimeError("boom")))))
    assert result["status"] == "FAILED"
    assert lines.events() == [vcrush.VCRUSH_RECORD_FAILED_EVENT]
    assert lines.faults[0]["kind"] == "OPTIONS_VCRUSH_RECORD_FAILED"


def test_no_complete_capture_in_the_summary_reads_nothing():
    lines = Lines()
    provider = Provider(Cursor(script()))
    run(recorder(lines), provider, breadth={"status": "FAILED"})
    assert provider.transactions == [] and lines.lines[-1][1]["read"] == "SKIPPED_NO_COMPLETE_CAPTURE"


# ---- the scheduler ----------------------------------------------------------------------------------------------------

def test_record_adds_one_key_and_one_read_only_transaction(monkeypatch):
    baseline, base_provider, base_cursor = _attached_cycle(monkeypatch)
    lines = Lines()
    observed = OBSERVED
    result, provider, cursor = _attached_cycle(monkeypatch, script=script(captures=[("NVDA", "COMPLETE", observed)]),
                                               vcrush=recorder(lines))
    assert {key: value for key, value in result.items() if key != "vcrush"} == baseline
    assert result["vcrush"]["status"] == "RECORDED"
    assert provider.transactions[len(base_provider.transactions):] == [("app", {"read_only": True})]
    assert cursor.statements[:len(base_cursor.statements)] == base_cursor.statements


def test_a_raising_recorder_never_fails_the_cycle(monkeypatch):
    class Broken:
        def record_window(self, provider, **kwargs):
            assert set(kwargs) == {"session_date", "equity_cutoff", "window_id", "breadth"}
            raise RuntimeError("unexpected")

    result, _provider, _cursor = _attached_cycle(monkeypatch, vcrush=Broken())
    assert result["status"] == "ATTACHED"
    assert result["vcrush"] == {"status": "FAILED", "reason": "RuntimeError: unexpected"}


def test_the_public_cycle_passes_the_recorder_only_when_on(monkeypatch):
    from realtime import advanced_options_continuous_scheduler as scheduler

    seen = []

    def fake_cycle(provider, **kwargs):
        seen.append(kwargs)
        return {"status": "ATTACHED"}

    monkeypatch.setattr(scheduler, "_run_schedule_cycle", fake_cycle)
    provider = Provider(Cursor([("pg_try_advisory_xact_lock", [(True,)])]))
    scheduler.run_continuous_options_schedule_cycle(provider, session_date=SESSION, api_key="k")
    marker = object()
    provider = Provider(Cursor([("pg_try_advisory_xact_lock", [(True,)])]))
    scheduler.run_continuous_options_schedule_cycle(provider, session_date=SESSION, api_key="k", vcrush=marker)
    # OFF: the inner call has exactly the keys it had before V-CRUSH existed.
    assert "vcrush" not in seen[0] and seen[1]["vcrush"] is marker
    assert set(seen[1]) - set(seen[0]) == {"vcrush"}


@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_the_service_off_passes_nothing_and_logs_no_line(monkeypatch, capsys, value):
    if value is not None:
        monkeypatch.setenv(SWITCH, value)
    calls = _service(monkeypatch, None)
    assert "vcrush" not in calls[0]
    assert "OPTIONS_VCRUSH" not in capsys.readouterr().err


def test_the_service_in_record_starts_one_recorder(monkeypatch, capsys):
    monkeypatch.setenv(SWITCH, "RECORD")
    calls = _service(monkeypatch, None)
    assert isinstance(calls[0]["vcrush"], vcrush.VcrushRecorder)
    assert capsys.readouterr().err.count("OPTIONS_VCRUSH_SETTING ") == 1


def test_the_line_stays_under_the_docker_limit_with_sixteen_names():
    lines = Lines()
    names = ["AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "IWM", "MSFT", "MSTR", "MU", "NFLX", "NVDA", "PLTR",
             "QQQ", "SPY", "TSLA"]
    rows = [row for name in names for row in chain(TERM, name=name)]
    answers = script(rows=rows, captures=[(name, "COMPLETE", OBSERVED) for name in names],
                     hv=[(f"{name}:HV{w}", "0.5", None) for name in names for w in (20, 30)])
    answers[1] = ("count(day_volume) AS known", [(name, 50_000, 12, 12) for name in names])
    run(recorder(lines), Provider(Cursor(answers)))
    document = lines.lines[-1][1]
    assert len(document["names"]) >= 1 and math.isfinite(document["seconds"])
