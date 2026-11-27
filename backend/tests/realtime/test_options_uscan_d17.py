"""G106 D17 U-SCAN (W1-D, Nov 19 night): unusual-activity observations over the whole captured chain, RECORD only.

`REALTIME_V3_OPTIONS_USCAN` (options-scheduler): OFF (default) = no SQL, no line, no key in the cycle result and no
argument in the cycle call; RECORD = after each window's chain capture one read-only transaction (captures, funnel counts
aggregated in the database, the unusual rows only) and one bounded `OPTIONS_USCAN_RECORD` line: ranked observations
(prior OI >= 500, volume >= 3 x OI, the screens' tier minimums; DTE 0 apart), the watched flag, a would-promote flag that
nothing acts on, and per name UNAVAILABLE / ZERO / OBSERVED with the funnel; ON and anything else refuse start."""
from __future__ import annotations

import importlib
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from realtime import advanced_options_uscan as uscan
from realtime.advanced_options_levels import LINE_BYTE_LIMIT, render_line
from test_advanced_options_levels import (
    RECEIPT,
    Cursor,
    Lines,
    Provider,
    _attached_cycle,
    _service,
)

UTC = timezone.utc
SWITCH = uscan.USCAN_SETTING
SESSION = date(2026, 11, 19)
CUTOFF = datetime(2026, 11, 19, 18, 0, tzinfo=UTC)
OBSERVED = CUTOFF + timedelta(seconds=75)


def contract(name, kind, strike, dte=7):
    expiry = SESSION + timedelta(days=dte)
    return f"O:{name}{expiry:%y%m%d}{'C' if kind == 'call' else 'P'}{int(Decimal(str(strike)) * 1000):08d}"


def row(name="SPY", kind="call", strike=600, *, dte=7, volume=20000, oi=1000, bid="2.00", ask="2.04", delta=0.40,
        observed=OBSERVED, quote_age=5):
    """A ROW_COLUMNS row (dict). Default: SPY, 7 DTE, 20x OI, $4.04M premium, AL10-tradable."""
    expiry = SESSION + timedelta(days=dte)
    return {
        "contract_ticker": contract(name, kind, strike, dte), "underlying": name, "contract_type": kind,
        "expiration_date": expiry, "strike_price": Decimal(str(strike)), "day_volume": volume, "open_interest": oi,
        "last_trade_price": None, "last_trade_at": None, "bid": None if bid is None else Decimal(bid),
        "ask": None if ask is None else Decimal(ask), "quote_at": observed - timedelta(seconds=quote_age),
        "implied_volatility": 0.3, "delta": delta, "local_iv": 0.3, "local_delta": delta, "spot": Decimal("600"),
        "underlying_price": Decimal("600"), "observed_at": observed,
    }


def as_tuple(item):
    return tuple(item[name] for name in uscan.ROW_COLUMNS)


def funnel(name, contracts=1000, known=990, oi_ok=400, unusual=None, rows=()):
    return (name, contracts, known, oi_ok, len([item for item in rows if item["underlying"] == name])
            if unusual is None else unusual)


def script(rows, *, captures=None, funnels=None, error=None):
    names = sorted({item["underlying"] for item in rows}) or ["SPY"]
    captures = captures if captures is not None else [(name, "COMPLETE", OBSERVED) for name in names]
    funnels = funnels if funnels is not None else [funnel(name, rows=rows) for name in names]
    answers = [
        ("rt.option_breadth_captures", captures),
        ("count(*) AS contracts", funnels),
        ("ORDER BY underlying,contract_ticker", [as_tuple(item) for item in rows]),
    ]
    if error is not None:
        answers.insert(0, ("rt.option_breadth_captures", error))
    return answers


def make_read(rows, *, complete=None, captures=None, funnels=None):
    names = sorted({item["underlying"] for item in rows})
    complete = complete if complete is not None else {name: OBSERVED for name in names}
    captures = captures if captures is not None else {name: ("COMPLETE", OBSERVED) for name in complete}
    funnels = funnels if funnels is not None else {
        name: {"contracts": 1000, "known": 990, "oi_ok": 400,
               "unusual": sum(1 for item in rows if item["underlying"] == name)} for name in complete}
    return uscan.UscanRead(captures=captures, complete=complete, funnel=funnels, rows=list(rows))


def observations(body):
    return [dict(zip(body["columns"], values)) for values in body["observations"]]


def recorder(lines, mode="RECORD"):
    return uscan.UscanRecorder(mode, emit=lines.emit, fault=lines.fault)


def run(recorder_, provider, *, cutoff=CUTOFF, watched=(), breadth=None, session=SESSION):
    return recorder_.record_window(provider, session_date=session, equity_cutoff=cutoff, window_id="w-1",
                                   watched=watched, breadth=breadth)


# ---- the switch -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), ("  ", "OFF"), ("off", "OFF"),
                                           (" Record ", "RECORD")])
def test_mode_values(raw, expected):
    assert uscan.uscan_mode({} if raw is None else {SWITCH: raw}).value == expected


@pytest.mark.parametrize("raw", ["ON", "on", "SHADOW", "1", "yes"])
def test_on_and_any_other_value_raise_naming_the_key(raw):
    with pytest.raises(ValueError, match=SWITCH):
        uscan.uscan_mode({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        uscan.start_uscan(raw)
    with pytest.raises(ValueError, match=SWITCH):
        uscan.parse_uscan_mode(3)


def test_on_is_refused_as_an_observation_lane():
    with pytest.raises(ValueError, match="ON is refused"):
        uscan.uscan_mode({SWITCH: "ON"})


def test_the_options_scheduler_refuses_to_start_on_an_invalid_value(monkeypatch):
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script_module = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    for bad in ("ON", "SHADOW"):
        monkeypatch.setenv(SWITCH, bad)
        with pytest.raises(ValueError, match=SWITCH):
            script_module.parse_args(argv)
    for good in ("", "OFF", "RECORD"):
        monkeypatch.setenv(SWITCH, good)
        assert script_module.parse_args(argv).continuous


# ---- the policy -------------------------------------------------------------------------------------------------------

def test_the_tiers_come_from_the_unusual_activity_screens_and_untiered_names_get_the_flow_default():
    from options.screens import builtin_screens
    from realtime.advanced_options_flow_policy import DEFAULT_FLOW_UNDERLYING_TIER

    assert uscan.DEFAULT_TIER == DEFAULT_FLOW_UNDERLYING_TIER.value
    screens = builtin_screens()
    parameters = uscan.tier_parameters()
    assert parameters["call"]["sha256"] == screens["unusual-activity-calls"].sha256
    assert parameters["put"]["sha256"] == screens["unusual-activity-puts"].sha256
    assert uscan.tier_for("SPY", "call") == ("ETF", "SCREEN", {"min_volume": 5000, "min_premium": 1_000_000.0})
    assert uscan.tier_for("NVDA", "put") == ("HIGH_BETA_HIGH_PREMIUM", "SCREEN",
                                             {"min_volume": 750, "min_premium": 500_000.0})
    assert uscan.tier_for("MU", "call") == ("CORE_MEGA_CAP", "DEFAULT", {"min_volume": 1500, "min_premium": 500_000.0})
    document, sha = uscan.policy()
    assert len(sha) == 64 and document["rule"]["min_prior_oi"] == 500 and document["rule"]["min_volume_oi_ratio"] == 3
    assert document["promotion"]["acted"] is False and document["promotion"]["pool"] == 8
    assert document["columns"] == list(uscan.COLUMNS)


# ---- one row ----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("kwargs, stage", [
    ({}, "OBSERVED"),
    ({"bid": None}, "NO_QUOTE"),                                   # no midpoint: unavailable, not rejected
    ({"volume": 4000, "oi": 500, "bid": "9.0", "ask": "9.1"}, "BELOW_TIER_VOLUME"),  # SPY needs 5,000
    ({"volume": 6000, "oi": 1000, "bid": "1.0", "ask": "1.1"}, "BELOW_TIER_PREMIUM"),  # $630k < $1M
    ({"dte": 0}, "ZERO_DTE"),
    ({"dte": 0, "bid": None}, "ZERO_DTE_NO_QUOTE"),
    ({"dte": 0, "volume": 6000, "bid": "1.0", "ask": "1.1"}, "ZERO_DTE_BELOW_TIER_PREMIUM"),
])
def test_observe_row_stages(kwargs, stage):
    item = uscan.observe_row(row(**kwargs), session_date=SESSION, equity_cutoff=CUTOFF)
    assert item["stage"] == stage


def test_observe_row_fields():
    item = uscan.observe_row(row(), session_date=SESSION, equity_cutoff=CUTOFF)
    assert item["contract"] == contract("SPY", "call", 600) and item["dte"] == 7 and item["volume"] == 20000
    assert item["vol_oi"] == 20.0 and item["premium"] == pytest.approx(20000 * 2.02 * 100)
    assert item["quote_age"] == 5.0 and item["tradable"] is True and item["tier"] == "ETF"


# ---- the window -------------------------------------------------------------------------------------------------------

def test_ranking_caps_zero_dte_apart_and_the_funnel_adds_up():
    rows = [row("SPY", "call", 600 + index, volume=20000 + 1000 * index) for index in range(25)]
    rows += [row("NVDA", "put", 150 + index, volume=9000 + index, oi=1000, bid="3.0", ask="3.05", delta=-0.4)
             for index in range(5)]
    rows += [row("SPY", "put", 590, dte=0, volume=90000, oi=1000)]               # same-day: apart
    rows += [row("SPY", "put", 580, volume=5500, oi=1000, bid="1.0", ask="1.1")]  # below the premium minimum
    rows += [row("NVDA", "call", 200, bid=None)]                                  # no quote
    body = uscan.scan_window(make_read(rows), session_date=SESSION, equity_cutoff=CUTOFF, watched=(), streaks={})
    listed = observations(body)
    # The overall top 20 (all SPY: larger premiums) plus NVDA's top 3.
    assert [item["rank"] for item in listed] == list(range(1, 21)) + [26, 27, 28]
    assert {item["contract"][:6] for item in listed[20:]} == {"O:NVDA"}
    assert [item["name_rank"] for item in listed[20:]] == [1, 2, 3]
    assert listed[0]["contract"] == contract("SPY", "call", 624) and listed[0]["premium"] == int(44000 * 2.02 * 100)
    assert body["totals"]["observed"] == 30 and body["totals"]["zero_dte_observed"] == 1
    assert body["zero_dte"][0][0] == contract("SPY", "put", 590, dte=0) and body["zero_dte"][0][12] == "ZERO_DTE"
    spy, nvda = body["names"]["SPY"], body["names"]["NVDA"]
    assert spy["unusual"] == spy["zero_dte"] + spy["no_quote"] + spy["below_tier"] + spy["observed"] == 27
    assert (spy["zero_dte"], spy["below_tier"], spy["observed"]) == (1, 1, 25)
    assert (nvda["no_quote"], nvda["observed"], nvda["status"]) == (1, 5, "OBSERVED")
    assert spy["tier"] == "ETF" and "tier_default" not in spy
    assert body["totals"]["unusual"] == 33 and body["totals"]["no_quote"] == 1 and body["totals"]["below_tier"] == 1


def test_unavailable_zero_and_observed_are_separate():
    rows = [row("SPY")]
    read = make_read(rows, complete={"SPY": OBSERVED, "QQQ": OBSERVED, "IWM": OBSERVED},
                     captures={"SPY": ("COMPLETE", OBSERVED), "QQQ": ("COMPLETE", OBSERVED),
                               "IWM": ("COMPLETE", OBSERVED), "TSLA": ("PARTIAL", OBSERVED)},
                     funnels={"SPY": {"contracts": 900, "known": 800, "oi_ok": 300, "unusual": 1},
                              "QQQ": {"contracts": 800, "known": 790, "oi_ok": 200, "unusual": 0}})
    body = uscan.scan_window(read, session_date=SESSION, equity_cutoff=CUTOFF, watched=(),
                             names={"SPY", "QQQ", "IWM", "TSLA", "AAPL"})
    assert body["names"]["SPY"]["status"] == "OBSERVED"
    assert body["names"]["QQQ"]["status"] == "ZERO" and body["zero"] == ["QQQ"]
    assert body["unavailable"] == {"AAPL": "NOT_CAPTURED", "IWM": "CAPTURE_ROWS_MISSING", "TSLA": "PARTIAL"}
    assert body["names"]["TSLA"] == {"status": "UNAVAILABLE", "reason": "PARTIAL"}
    assert (body["totals"]["names_observed"], body["totals"]["names_zero"], body["totals"]["names_unavailable"]) == (
        1, 1, 3)


def test_promotion_is_round_robin_capped_and_never_for_watched_or_untradable_contracts():
    rows = []
    for index, name in enumerate(("SPY", "QQQ", "IWM", "NVDA", "TSLA")):
        for depth in range(4):
            rows.append(row(name, "call", 100 + depth, volume=200000 - 10000 * depth - 1000 * index, oi=1000,
                            bid="5.0", ask="5.1"))
    rows.append(row("AAPL", "call", 300, volume=400000, oi=1000, bid="5.0", ask="5.1", delta=0.9))  # DELTA
    rows.append(row("AAPL", "put", 290, volume=390000, oi=1000, bid="5.0", ask="5.1", delta=-0.4))  # watched
    watched = {contract("AAPL", "put", 290)}
    body = uscan.scan_window(make_read(rows), session_date=SESSION, equity_cutoff=CUTOFF, watched=watched)
    flagged = [item for item in observations(body) if item["promote"]]
    assert len(flagged) == uscan.PROMOTION_POOL
    # Each name's best first (5 names), then the second best by premium until the pool of 8 is full.
    assert sorted((item["contract"][2:5], item["name_rank"]) for item in flagged) == sorted(
        [("SPY", 1), ("QQQ", 1), ("IWM", 1), ("NVD", 1), ("TSL", 1), ("SPY", 2), ("QQQ", 2), ("IWM", 2)])
    why = {item["contract"]: item["why"] for item in observations(body)}
    assert why[contract("AAPL", "call", 300)] == "DELTA" and why[contract("AAPL", "put", 290)] == "WATCHED"
    assert why[contract("NVDA", "call", 101)] == "POOL_FULL" and why[contract("SPY", "call", 102)] == "NAME_CAP"
    assert body["totals"]["promote"] == 8 and body["totals"]["watched"] == 1 and body["totals"]["outside_watched"] == 21
    aapl = body["names"]["AAPL"]
    assert aapl["outside"] == 1 and aapl["promote"] == 0
    assert all(item["promote"] is False for item in observations(body) if item["watched"])


def test_streaks_count_consecutive_windows_and_reset_after_a_gap():
    streaks = {}
    rows = [row("SPY")]
    for minutes, expected in ((0, 1), (5, 2), (5, 2), (10, 3), (20, 1)):
        body = uscan.scan_window(make_read(rows), session_date=SESSION, equity_cutoff=CUTOFF + timedelta(minutes=minutes),
                                 watched=(), streaks=streaks)
        assert observations(body)[0]["streak"] == expected
        assert body["totals"]["new"] == (1 if expected == 1 else 0)


def test_every_line_stays_under_the_docker_limit():
    names = ["SPY", "QQQ", "IWM", "AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "MSFT", "MSTR", "MU", "NFLX", "NVDA",
             "PLTR", "TSLA"]
    rows = [row(name, kind, 100 + index, volume=50000 + index, oi=1000, bid="5.0", ask="5.1",
                delta=0.4 if kind == "call" else -0.4)
            for name in names for kind in ("call", "put") for index in range(40)]
    rows += [row(name, "put", 50 + index, dte=0, volume=90000, oi=1000) for name in names for index in range(10)]
    lines = Lines()
    run(recorder(lines), Provider(Cursor(script(rows))))
    (event, document), = [item for item in lines.lines if item[0] == uscan.USCAN_RECORD_EVENT]
    assert len(render_line(event, document).encode("utf-8")) <= LINE_BYTE_LIMIT
    listed = observations(document)
    assert "truncated" not in document and len(listed) == 16 * 3  # every name's top 3 (the overall top 20 among them)
    assert all(item["rank"] <= 20 or item["name_rank"] <= 3 or item["promote"] for item in listed)
    assert {item["rank"] for item in listed} >= set(range(1, 21)) and document["totals"]["observed"] == 16 * 80
    assert len(document["zero_dte"]) == uscan.TOP_ZERO_DTE


# ---- OFF ----------------------------------------------------------------------------------------------------------------

def test_off_reads_nothing_and_logs_nothing(monkeypatch, capsys):
    monkeypatch.delenv(SWITCH, raising=False)
    assert uscan.start_uscan(None) is None and uscan.start_uscan("OFF") is None
    lines = Lines()
    off = recorder(lines, "OFF")
    off.start()
    provider = Provider(Cursor(script([row()])))
    assert run(off, provider) is None
    assert provider.transactions == [] and lines.lines == [] and lines.faults == []
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


# ---- RECORD -------------------------------------------------------------------------------------------------------------

def test_record_reads_once_read_only_and_logs_one_line():
    lines = Lines()
    recorder_ = recorder(lines)
    recorder_.start()
    (event, setting), = lines.lines
    assert event == uscan.USCAN_SETTING_EVENT and setting["mode"] == "RECORD" and setting["setting"] == SWITCH
    assert setting["policy_sha256"] == uscan.policy()[1] and setting["applied"] is False
    rows = [row("SPY"), row("NVDA", "put", 150, oi=2000, volume=9000, delta=-0.4)]
    stale = dict(row("SPY", "call", 610), observed_at=OBSERVED - timedelta(minutes=5))  # an earlier capture (R55)
    cursor = Cursor(script(rows + [stale]))
    provider = Provider(cursor)
    result = run(recorder_, provider, watched={contract("NVDA", "put", 150)},
                 breadth={"SPY": {"state": "COMPLETE"}, "NVDA": {"state": "COMPLETE"}, "IWM": {"state": "FAILED"}})
    assert provider.transactions == [("app", {"read_only": True})]
    statements = [statement for statement, _ in cursor.statements]
    assert statements[0] == "SET LOCAL statement_timeout = '20s'" and len(statements) == 4
    assert all(statement.startswith(("SET LOCAL", "SELECT")) for statement in statements)
    assert cursor.statements[1][1] == (SESSION, CUTOFF)
    parameters = cursor.statements[2][1]
    assert parameters == {"session": SESSION, "names": ["NVDA", "SPY"], "observed": [OBSERVED, OBSERVED],
                          "min_oi": 500, "ratio": 3}
    assert cursor.statements[3][1] == parameters
    assert result == {"status": "RECORDED", "mode": "RECORD", "applied": False, "complete": 2, "observed": 2,
                      "outside_watched": 1, "promote": 1, "zero_dte": 0, "seconds": result["seconds"]}
    (event, document), = lines.lines[1:]
    assert event == uscan.USCAN_RECORD_EVENT
    assert document["session"] == str(SESSION) and document["equity_cutoff"] == CUTOFF.isoformat()
    assert document["applied"] is False and document["execution_permission"] is False
    assert document["watched_set"] == 1 and document["read"] == "READ"
    assert document["unavailable"] == {"IWM": "NOT_CAPTURED"}
    assert [item["contract"] for item in observations(document)] == [contract("SPY", "call", 600),
                                                                     contract("NVDA", "put", 150)]
    assert [item["why"] for item in observations(document)] == [None, "WATCHED"]
    assert {item["contract"]: item["watched"] for item in observations(document)} == {
        contract("NVDA", "put", 150): True, contract("SPY", "call", 600): False}
    assert document["read_seconds"] >= 0 and document["seconds"] >= document["read_seconds"]
    assert lines.faults == []


def test_a_window_without_a_complete_capture_reads_nothing_and_says_so():
    lines = Lines()
    provider = Provider(Cursor(script([row()])))
    result = run(recorder(lines), provider, breadth={"status": "FAILED"})
    assert provider.transactions == [] and result["status"] == "RECORDED" and result["complete"] == 0
    (event, document), = lines.lines
    assert document["read"] == "SKIPPED_NO_COMPLETE_CAPTURE" and document["observations"] == []


def test_only_complete_names_are_read():
    lines = Lines()
    cursor = Cursor(script([row("SPY")], captures=[("SPY", "COMPLETE", OBSERVED), ("QQQ", "PARTIAL", OBSERVED),
                                                   ("QQQ", "COMPLETE", OBSERVED - timedelta(minutes=5))]))
    run(recorder(lines), Provider(cursor))
    assert cursor.statements[2][1]["names"] == ["SPY"]
    assert lines.lines[0][1]["unavailable"] == {"QQQ": "PARTIAL"}


@pytest.mark.parametrize("error, reason", [(RuntimeError("canceling statement due to statement timeout"), "RuntimeError"),
                                           (type("PoolError", (Exception,), {})("pool exhausted"), "NO_CONNECTION")])
def test_a_failed_read_is_one_failed_line_and_one_fault_and_never_raises(error, reason):
    lines = Lines()
    result = run(recorder(lines), Provider(Cursor(script([row()], error=error))))
    assert result["status"] == "FAILED" and result["reason"] == reason
    assert lines.events() == [uscan.USCAN_RECORD_FAILED_EVENT]
    assert lines.faults[0]["kind"] == "OPTIONS_USCAN_RECORD_FAILED" and lines.faults[0]["severity"] == "DEGRADED"


def test_an_emit_that_raises_never_escapes():
    def broken(event, document):
        raise OSError("pipe closed")

    recorder_ = uscan.UscanRecorder("RECORD", emit=broken, fault=lambda **_: None)
    recorder_.start()
    assert run(recorder_, Provider(Cursor(script([row()]))))["status"] == "FAILED"


def test_streaks_reset_on_a_new_session():
    lines = Lines()
    recorder_ = recorder(lines)
    for session, cutoff, expected in ((SESSION, CUTOFF, 1), (SESSION, CUTOFF + timedelta(minutes=5), 2),
                                      (SESSION + timedelta(days=1), CUTOFF + timedelta(days=1, minutes=5), 1)):
        observed = cutoff + timedelta(seconds=75)
        rows = [row("SPY", observed=observed, dte=7)]
        run(recorder_, Provider(Cursor(script(rows, captures=[("SPY", "COMPLETE", observed)]))), cutoff=cutoff,
            session=session)
        assert observations(lines.lines[-1][1])[0]["streak"] == expected


# ---- the scheduler hook -----------------------------------------------------------------------------------------------

def test_off_leaves_the_cycle_byte_identical(monkeypatch, capsys):
    baseline, base_provider, base_cursor = _attached_cycle(monkeypatch)
    off, off_provider, off_cursor = _attached_cycle(monkeypatch, uscan=uscan.start_uscan("OFF"))
    assert json.dumps(off, sort_keys=True) == json.dumps(baseline, sort_keys=True) and "uscan" not in off
    assert off_cursor.statements == base_cursor.statements and off_provider.transactions == base_provider.transactions
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""


def test_record_adds_one_key_and_one_read_only_transaction(monkeypatch):
    baseline, base_provider, base_cursor = _attached_cycle(monkeypatch)
    lines = Lines()
    observed = RECEIPT[1] + timedelta(seconds=75)
    spy = dict(row("SPY", observed=observed), contract_ticker="O:SPY261127C00100000")
    result, provider, cursor = _attached_cycle(
        monkeypatch, script=script([spy], captures=[("SPY", "COMPLETE", observed)]), uscan=recorder(lines))
    assert {key: value for key, value in result.items() if key != "uscan"} == baseline
    assert result["uscan"]["status"] == "RECORDED" and result["uscan"]["observed"] == 1
    assert result["uscan"]["outside_watched"] == 0  # the harness watches O:SPY261127C00100000
    assert provider.transactions[len(base_provider.transactions):] == [("app", {"read_only": True})]
    assert cursor.statements[:len(base_cursor.statements)] == base_cursor.statements
    document = lines.lines[-1][1]
    assert document["window_id"] == baseline["window_id"] and document["equity_cutoff"] == RECEIPT[1].isoformat()
    assert document["watched_set"] == 2


def test_uscan_runs_after_the_other_lanes_and_a_raising_recorder_never_fails_the_cycle(monkeypatch):
    order = []

    class Lane:
        def __init__(self, name):
            self.name = name

        def record_window(self, provider, **kwargs):
            order.append(self.name)
            return {"status": "RECORDED"}

    class Broken:
        def record_window(self, provider, **kwargs):
            order.append("uscan")
            assert set(kwargs) == {"session_date", "equity_cutoff", "window_id", "watched", "breadth"}
            raise RuntimeError("unexpected")

    result, _provider, _cursor = _attached_cycle(monkeypatch, levels=Lane("levels"), oi_change=Lane("oi_change"),
                                                 uscan=Broken(), vskew=Lane("vskew"))
    assert order == ["levels", "oi_change", "uscan", "vskew"] and result["status"] == "ATTACHED"
    assert result["uscan"] == {"status": "FAILED", "reason": "RuntimeError: unexpected"}
    assert result["vskew"] == {"status": "RECORDED"}


def test_the_public_cycle_passes_the_recorder_through(monkeypatch):
    from realtime import advanced_options_continuous_scheduler as scheduler

    seen = {}

    def fake_cycle(provider, **kwargs):
        seen.update(kwargs)
        return {"status": "ATTACHED"}

    monkeypatch.setattr(scheduler, "_run_schedule_cycle", fake_cycle)
    provider = Provider(Cursor([("pg_try_advisory_xact_lock", [(True,)])]))
    marker = object()
    scheduler.run_continuous_options_schedule_cycle(provider, session_date=SESSION, api_key="k", uscan=marker)
    assert seen["uscan"] is marker and seen["vskew"] is None
    scheduler.run_continuous_options_schedule_cycle(provider, session_date=SESSION, api_key="k")
    assert seen["uscan"] is None


# ---- the scheduler service --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value", [None, "", "OFF"])
def test_the_service_off_passes_nothing_and_logs_no_line(monkeypatch, capsys, value):
    if value is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, value)
    monkeypatch.delenv("REALTIME_V3_OPTIONS_VSKEW", raising=False)
    calls = _service(monkeypatch, None)
    assert "uscan" not in calls[0] and "vskew" not in calls[0]
    assert "OPTIONS_USCAN" not in capsys.readouterr().err


def test_the_service_in_record_starts_one_recorder(monkeypatch, capsys):
    monkeypatch.setenv(SWITCH, "RECORD")
    monkeypatch.delenv("REALTIME_V3_OPTIONS_VSKEW", raising=False)
    calls = _service(monkeypatch, None)
    assert isinstance(calls[0]["uscan"], uscan.UscanRecorder) and "vskew" not in calls[0]
    assert calls[0]["levels"] is not None  # the levels recorder always runs since switch batch 2
    assert capsys.readouterr().err.count("OPTIONS_USCAN_SETTING ") == 1
