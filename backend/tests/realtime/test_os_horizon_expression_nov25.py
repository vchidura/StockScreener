"""G106 A2 (Nov 25 2026): the OS signal expressed by horizon, RECORD only, behind REALTIME_V3_OS_HORIZON_EXPRESSION.

OFF reads nothing, keeps nothing and logs nothing; RECORD records one OS_HORIZON_EXPRESSION_RECORD line per window: each
new OS signal's debit vertical (ATM long, short at the target) at NEAR / W1-W3 / MATCHED expiries with the scenario grid;
no lane, identity or alert changes."""
from __future__ import annotations

import inspect
import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from realtime import advanced_options_os_expression_record as record
from realtime import advanced_options_os_horizon_expression as he
from realtime.advanced_options_os_expression_catalog import CatalogRow
from realtime.advanced_options_spread_legs import leg_greeks, years_to_expiry

UTC = timezone.utc
SESSION = date(2026, 11, 25)  # the Wednesday before Thanksgiving
CUTOFF = datetime(2026, 11, 25, 17, 0, tzinfo=UTC)
OBSERVED = CUTOFF - timedelta(seconds=90)
SPOT = 698.6
TARGET, STOP = 677.63, 718.79  # Nov 25's SPY OS2 signal (bearish)
EXPIRIES = (date(2026, 11, 27), date(2026, 12, 2), date(2026, 12, 4), date(2026, 12, 11), date(2026, 12, 18),
            date(2027, 1, 8))
IV = 0.20


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(he.OS_HORIZON_EXPRESSION_SETTING, raising=False)

    def reset():
        record._WINDOW.update(key=None, rows={}, pairs=set(), catalogs={}, ranks={})
        he._MEMO.update(key=None, lanes={}, session=None)
        he._SESSION.update(session=None, recorded=set())

    reset()
    yield
    reset()


def chain(name="SPY", *, spot=SPOT, iv=IV, expiries=EXPIRIES, half_spread=0.05, observed=OBSERVED, quote_at=None):
    rows = []
    for expiry in expiries:
        years = years_to_expiry(expiry, CUTOFF)
        for strike in range(640, 761, 5):
            for kind in ("C", "P"):
                greeks = leg_greeks(kind == "C", spot=spot, strike=float(strike), years=years, iv=iv)
                value = greeks.price
                rows.append(CatalogRow(
                    contract_ticker=f"O:{name}{expiry:%y%m%d}{kind}{strike * 1000:08d}", underlying=name, call_put=kind,
                    expiration=expiry, strike=float(strike), bid=round(max(0.01, value - half_spread), 2),
                    ask=round(max(0.02, value + half_spread), 2), quote_at=quote_at or observed, observed_at=observed,
                    open_interest=5_000, day_volume=2_000, iv=iv, delta=round(greeks.delta, 4), spot=spot))
    return rows


def signal(direction=-1, *, target=TARGET, stop=STOP, name="SPY", signal_id="sig-1"):
    return SimpleNamespace(signal_id=signal_id, underlyer=name, direction=direction, target=target, stop=stop,
                           trigger_price=SPOT, bars=())


# --- switch ------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD")])
def test_switch_values(raw, expected):
    environ = {} if raw is None else {he.OS_HORIZON_EXPRESSION_SETTING: raw}
    assert he.os_horizon_expression_mode(environ).value == expected


@pytest.mark.parametrize("raw", ["ON", "on", "MAYBE", 1])
def test_on_and_junk_are_refused_loudly(raw):
    with pytest.raises(ValueError, match=he.OS_HORIZON_EXPRESSION_SETTING):
        he.parse_os_horizon_expression_mode(raw)


def test_policy_is_versioned_and_hashed():
    document, sha = he.policy()
    assert document["version"] == "os-horizon-expression-record-v1" and len(sha) == 64
    assert document["applied"] is False and document["execution_permission"] is False


# --- the rule ----------------------------------------------------------------------------------------------------------

def test_horizon_expiries_tag_near_weeks_and_matched():
    tags = he.horizon_expiries(EXPIRIES + (SESSION,), session=SESSION, matched=date(2026, 12, 11),
                               policy_value=he.HorizonExpressionPolicy())
    # 0DTE never; W1 = Dec 2 (7 DTE), W2 = Dec 11 (16, nearer 14 than Dec 4's 9), W3 = Dec 18 (23); Jan 8 untagged.
    assert tags == {date(2026, 11, 27): ["NEAR"], date(2026, 12, 2): ["W1"], date(2026, 12, 11): ["W2", "MATCHED"],
                    date(2026, 12, 18): ["W3"]}


def test_matched_horizon_is_the_one_sigma_time_of_the_target_distance():
    puts = [row for row in chain() if row.call_put == "P"]
    matched = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=TARGET,
                                 policy_value=he.HorizonExpressionPolicy())
    # 3.0 % away, daily sigma 20 % / sqrt(252) = 1.26 %: (3.0 / 1.26)^2 = 5.7 -> 6 trading days, 9 calendar days,
    # first expiry >= max(7, 1.5 x 9 = 14) DTE: Dec 11 (16 DTE).
    assert matched["distance_pct"] == pytest.approx(3.002, abs=0.01)
    assert matched["reference_expiry"] == "2026-12-11" and matched["iv_ref"] == IV
    assert (matched["trading_days"], matched["calendar_days"], matched["expiry"]) == (6, 9, "2026-12-11")
    far = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=SPOT * 0.82,
                             policy_value=he.HorizonExpressionPolicy())
    assert far["trading_days"] == 25 and far["expiry"] == "2027-01-08"  # clamped; the farthest read
    near = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=SPOT * 0.997,
                              policy_value=he.HorizonExpressionPolicy())
    assert near["trading_days"] == 1 and near["expiry"] == "2026-12-02"  # never under 7 DTE


def test_a_bearish_signal_gets_put_verticals_at_every_horizon():
    entry = he.evaluate_signal(signal(), rows=chain(), spot=SPOT, cutoff=CUTOFF)
    expressions = {tuple(item["tags"]): item for item in entry["expressions"]}
    assert set(expressions) == {("NEAR",), ("W1",), ("W2", "MATCHED"), ("W3",)}
    for item in expressions.values():
        assert item["long"][-9] == "P" and item["short"][-9] == "P"
        assert abs(abs(item["long_delta"]) - 0.5) < 0.1  # at the money
        assert item["short"].endswith("00680000")  # the strike nearest the 677.63 target
        assert 0 < item["debit"] < item["width"] and item["mid"] < item["debit"]
        assert item["rr_expiry"] == pytest.approx((item["width"] - item["debit"]) / item["debit"], abs=1e-3)
        for grid in ("pl", "pl_iv_up", "pl_iv_down"):
            assert set(item[grid]) == {"1D", "H"} and all(len(values) == 3 for values in item[grid].values())
    near, matched, far = expressions[("NEAR",)], expressions[("W2", "MATCHED")], expressions[("W3",)]
    # The study's shape: the near expiry pays most at the target in a day and bleeds most when flat.
    assert near["pl"]["1D"][0] > matched["pl"]["1D"][0] > far["pl"]["1D"][0]
    assert near["pl"]["H"][1] < matched["pl"]["H"][1]
    assert near["horizon_at"] <= "2026-11-27T21:00"  # capped at the near expiry's close (early close 18:00 UTC)
    assert matched["horizon_at"].startswith("2026-12-04")  # cutoff + 9 calendar days


def test_bullish_signal_gets_call_verticals():
    entry = he.evaluate_signal(signal(1, target=720.0, stop=690.0), rows=chain(), spot=SPOT, cutoff=CUTOFF)
    assert entry["expressions"] and all(item["long"][-9] == "C" for item in entry["expressions"])
    assert all(item["short"].endswith("00720000") for item in entry["expressions"])


def test_reasons_are_stable():
    stale = chain(quote_at=CUTOFF - timedelta(minutes=10))
    assert he.evaluate_signal(signal(), rows=stale, spot=SPOT, cutoff=CUTOFF)["reason"] == "OSHE_NO_EXPRESSION"
    later = chain(observed=CUTOFF + timedelta(seconds=30))
    assert he.evaluate_signal(signal(), rows=later, spot=SPOT, cutoff=CUTOFF)["reason"] == "OSHE_NO_LISTED_EXPIRY"
    wrong_side = he.evaluate_signal(signal(target=705.0), rows=chain(), spot=SPOT, cutoff=CUTOFF)
    assert set(wrong_side["rejected"].values()) == {"OSHE_TARGET_NOT_BEYOND_LONG"}
    policy = he.HorizonExpressionPolicy()
    puts = [row for row in chain() if row.call_put == "P" and row.expiration == EXPIRIES[3]]
    long = next(r for r in puts if r.strike == 700.0)

    def other(strike, delta=None):
        return CatalogRow(**{**long.__dict__, "strike": strike, "contract_ticker": f"O:SPYX{strike}",
                             "delta": long.delta if delta is None else delta})

    # 2 points under a 700 long = 0.29 % of spot (< 0.5 %); 120 points = 17 % (> 15 %).
    assert he.choose_legs([long, other(698.0)], expiry=EXPIRIES[3], call=False, spot=SPOT, target=698.0,
                          cutoff=CUTOFF, policy_value=policy) == "OSHE_WIDTH_BELOW"
    assert he.choose_legs([long, other(580.0)], expiry=EXPIRIES[3], call=False, spot=SPOT, target=575.0,
                          cutoff=CUTOFF, policy_value=policy) == "OSHE_WIDTH_ABOVE"
    assert he.choose_legs([other(600.0, delta=-0.03)], expiry=EXPIRIES[3], call=False, spot=SPOT, target=575.0,
                          cutoff=CUTOFF, policy_value=policy) == "OSHE_NO_ATM_LONG"
    assert he.choose_legs([long], expiry=EXPIRIES[3], call=False, spot=SPOT, target=680.0, cutoff=CUTOFF,
                          policy_value=policy) == "OSHE_NO_FURTHER_OTM_ROW"


# --- the window hook ---------------------------------------------------------------------------------------------------

def _plan(cohort="c-1", cutoff=CUTOFF, session=SESSION):
    tick = SimpleNamespace(ticker="SPY", evidence=SimpleNamespace(price=SPOT), trade=None, quote=None)
    return SimpleNamespace(cutoff=cutoff, control_plane=SimpleNamespace(cohort_id=cohort, session_date=session),
                           rolling_state=SimpleNamespace(underlying_ticks=(tick,)))


def _lane(*invocations, blocked=()):
    return SimpleNamespace(invocations=tuple(invocations), blocked_reason_codes=blocked)


def _invocation(sig, *, setup=None):
    return SimpleNamespace(signal=sig, outcome=SimpleNamespace(confirmed=False, confirmed_contract=None, setup=setup),
                           package=None, event_id="e")


class CatalogCursor:
    def __init__(self, rows):
        self.rows, self.result, self.reads = rows, [], 0

    def execute(self, sql, params=None):
        if sql.startswith("SHOW"):
            self.result = [("2s",)]
        elif "set_config" in sql:
            self.result = [("x",)]
        elif "FROM unnest" in sql:
            self.reads += 1
            wanted = {(n, "C" if k == "call" else "P") for n, k in zip(params[0], params[1])}
            low, high = params[5], params[6]  # the read's expiry range: session .. +45 days
            self.result = [_raw(r) for r in self.rows
                           if (r.underlying, r.call_put) in wanted and low <= r.expiration <= high]
        else:
            self.result = []

    def fetchone(self):
        return self.result[0] if self.result else None

    def fetchall(self):
        return list(self.result)


def _raw(r):
    return {"contract_ticker": r.contract_ticker, "underlying": r.underlying,
            "contract_type": "call" if r.call_put == "C" else "put", "expiration_date": r.expiration.isoformat(),
            "strike_price": r.strike, "bid": r.bid, "ask": r.ask, "quote_at": r.quote_at.isoformat(),
            "observed_at": r.observed_at.isoformat(), "open_interest": r.open_interest, "day_volume": r.day_volume,
            "implied_volatility": r.iv, "delta": r.delta, "local_iv": r.iv, "local_delta": r.delta, "spot": SPOT,
            "underlying_price": SPOT}


class Exploding:
    def __getattr__(self, name):
        raise AssertionError(f"touched {name}")


def test_off_touches_nothing_and_logs_nothing():
    lines = []
    he.attach_os_horizon_expressions(Exploding(), Exploding(), {"OS2": Exploding()})
    assert he.record_os_horizon_expressions(cutoff=CUTOFF, emit=lambda *line: lines.append(line)) is None
    assert lines == [] and he._MEMO["key"] is None


def test_record_reads_once_per_window_changes_no_lane_and_logs_one_bounded_line(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    cursor = CatalogCursor(chain())
    lanes = {"OS1": _lane(_invocation(signal(1, target=720.0, stop=690.0, signal_id="s-1"))),
             "OS2": _lane(_invocation(signal(signal_id="s-2")), _invocation(signal(signal_id="s-2b")))}
    before = {name: (lane.invocations, lane.blocked_reason_codes) for name, lane in lanes.items()}
    for _assembly in range(3):  # preflight, input-ready preflight, cycle
        he.attach_os_horizon_expressions(cursor, _plan(), lanes)
    assert cursor.reads == 1
    assert {name: (lane.invocations, lane.blocked_reason_codes) for name, lane in lanes.items()} == before
    lines = []
    assert he.record_os_horizon_expressions(cutoff=CUTOFF, window_id="w-1",
                                            emit=lambda e, d: lines.append((e, d))) == {"built": 2, "parts": 1}
    ((event, document),) = lines
    assert event == he.OS_HORIZON_EXPRESSION_RECORD_EVENT and document["applied"] is False
    assert (document["part"], document["parts"]) == (1, 1)
    os2 = document["lanes"]["OS2"]
    assert (os2["new"], os2["duplicates"], os2["repeats"]) == (1, 1, 0)  # s-2b: same name, side, target, stop
    assert "signals" not in os2 and [entry["lane"] for entry in document["signals"]] == ["OS1", "OS2"]
    assert all(len(entry["expressions"]) == 4 for entry in document["signals"])
    assert len(json.dumps(document, sort_keys=True, default=str)) < he.LINE_BYTE_LIMIT
    assert he._MEMO["key"] is None


def test_a_signal_is_recorded_once_per_session_then_counted(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    lanes = {"OS2": _lane(_invocation(signal()))}
    lines = []
    for minutes in (0, 5):
        cutoff = CUTOFF + timedelta(minutes=minutes)
        he.attach_os_horizon_expressions(CatalogCursor(chain()), _plan(cutoff=cutoff), lanes)
        he.record_os_horizon_expressions(cutoff=cutoff, emit=lambda e, d: lines.append(d))
    first, second = lines[0]["lanes"]["OS2"], lines[1]["lanes"]["OS2"]
    assert first["new"] == 1 and first["built"] == 1
    assert second["new"] == 0 and second["repeats"] == 1 and lines[1]["signals"] == []
    # A new session records it again.
    next_session = SESSION + timedelta(days=2)
    cutoff = CUTOFF + timedelta(days=2)
    he.attach_os_horizon_expressions(CatalogCursor(chain()), _plan(cutoff=cutoff, session=next_session), lanes)
    he.record_os_horizon_expressions(cutoff=cutoff, emit=lambda e, d: lines.append(d))
    assert lines[2]["lanes"]["OS2"]["repeats"] == 0


def test_a_signal_without_an_expression_is_tried_again_next_window(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    lanes = {"OS2": _lane(_invocation(signal()))}
    lines = []
    stale = chain(quote_at=CUTOFF - timedelta(minutes=10))
    he.attach_os_horizon_expressions(CatalogCursor(stale), _plan(), lanes)
    he.record_os_horizon_expressions(cutoff=CUTOFF, emit=lambda e, d: lines.append(d))
    later = CUTOFF + timedelta(minutes=5)
    he.attach_os_horizon_expressions(CatalogCursor(chain(observed=later - timedelta(seconds=60))),
                                     _plan(cutoff=later), lanes)
    he.record_os_horizon_expressions(cutoff=later, emit=lambda e, d: lines.append(d))
    assert lines[0]["lanes"]["OS2"]["built"] == 0 and lines[1]["lanes"]["OS2"]["built"] == 1


def test_many_signals_are_printed_as_numbered_parts_and_nothing_is_cut(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    names = [f"N{index:02d}" for index in range(12)]
    rows = [row for name in names for row in chain(name)]
    plan = _plan()
    plan.rolling_state = SimpleNamespace(underlying_ticks=tuple(
        SimpleNamespace(ticker=name, evidence=SimpleNamespace(price=SPOT), trade=None, quote=None) for name in names))
    lanes = {"OS2": _lane(*(_invocation(signal(name=name, signal_id=name)) for name in names))}
    lines = []
    he.attach_os_horizon_expressions(CatalogCursor(rows), plan, lanes)
    summary = he.record_os_horizon_expressions(cutoff=CUTOFF, emit=lambda e, d: lines.append((e, d)))
    assert summary["built"] == 12 and summary["parts"] == len(lines) > 1
    for index, (event, part) in enumerate(lines, start=1):
        line = f"{event} {json.dumps(part, sort_keys=True, default=str)}"
        assert len(line.encode("utf-8")) <= he.LINE_BYTE_LIMIT
        assert (part["part"], part["parts"], part["cutoff"]) == (index, len(lines), CUTOFF.isoformat())
    listed = [entry["underlyer"] for _event, part in lines for entry in part["signals"]]
    assert sorted(listed) == names and len(he._SESSION["recorded"]) == 12
    from scripts import score_os_horizon_expressions as scorer

    rows_read = scorer.expressions(scorer.parse_records(f"{e} {json.dumps(d, default=str)}" for e, d in lines))
    assert len(rows_read) == 12 * 4


def test_setup_invalid_and_blocked_lanes(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    cursor = CatalogCursor(chain())
    he.attach_os_horizon_expressions(cursor, _plan(), {"OS1": _lane(_invocation(signal(), setup={"valid": False})),
                                                       "OS2": _lane(blocked=("X",))})
    assert he._MEMO["lanes"]["OS1"]["setup_invalid"] == 1 and he._MEMO["lanes"]["OS1"]["built"] == 0
    assert he._MEMO["lanes"]["OS2"]["status"] == "LANE_BLOCKED" and cursor.reads == 0


def test_a_failed_read_or_broken_plan_never_raises(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")

    class Broken:
        def execute(self, *a, **k):
            raise RuntimeError("db down")

    he.attach_os_horizon_expressions(Broken(), _plan(), {"OS2": _lane(_invocation(signal()))})
    assert he._MEMO["lanes"]["OS2"]["read"]["status"].startswith("READ_FAILED")
    he.attach_os_horizon_expressions(object(), object(), {"OS2": _lane(_invocation(signal()))})
    lines = []
    he.record_os_horizon_expressions(cutoff=CUTOFF, emit=lambda e, d: lines.append(d))
    assert lines[0]["status"] == "NO_ASSEMBLY" or "_failed" in lines[0]["lanes"]
    assert he.record_os_horizon_expressions(cutoff=CUTOFF, emit=lambda *_: 1 / 0) == {"status": "RECORD_FAILED"}


def test_the_catalog_lane_cache_is_reused(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    key = ("c-1", CUTOFF.isoformat())
    rows = [row for row in chain() if row.call_put == "P"]
    record._WINDOW.update(key=key, rows={"SPY": rows}, pairs={("SPY", "put")}, catalogs={}, ranks={})
    cursor = CatalogCursor(chain())
    he.attach_os_horizon_expressions(cursor, _plan(), {"OS2": _lane(_invocation(signal()))})
    assert cursor.reads == 0 and he._MEMO["lanes"]["OS2"]["built"] == 1


def test_setting_line_only_in_record():
    lines = []
    he.log_os_horizon_expression_setting(he.OSHorizonExpressionMode.OFF, emit=lambda e, d: lines.append(e))
    he.log_os_horizon_expression_setting(he.OSHorizonExpressionMode.RECORD, emit=lambda e, d: lines.append(e))
    assert lines == [he.OS_HORIZON_EXPRESSION_SETTING_EVENT]


def test_the_window_role_wires_the_lane():
    import importlib

    production = importlib.import_module("scripts.run_advanced_options_v3_production")
    assert "prepare_os_horizon_expression()" in inspect.getsource(production._docker_service_main)
    loader = importlib.import_module("realtime.advanced_options_native_loader")
    assert "attach_os_horizon_expressions(cursor, plan," in inspect.getsource(loader)
    window = importlib.import_module("realtime.advanced_options_p8_window")
    assert "record_os_horizon_expressions(cutoff=cutoff" in inspect.getsource(window)


def test_the_window_service_refuses_on(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "ON")
    with pytest.raises(ValueError, match="record-only"):
        he.prepare_os_horizon_expression()


# --- the offline scorer -------------------------------------------------------------------------------------------------

def _recorded_line(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    he.attach_os_horizon_expressions(CatalogCursor(chain()), _plan(), {"OS2": _lane(_invocation(signal()))})
    lines = []
    he.record_os_horizon_expressions(cutoff=CUTOFF, window_id="w-1", emit=lambda e, d: lines.append(
        f"2026-11-25T17:01:02.123Z {e} {json.dumps(d, default=str)}"))
    return lines


def test_scorer_reads_the_line_and_prices_each_checkpoint(monkeypatch):
    from scripts import score_os_horizon_expressions as scorer

    lines = _recorded_line(monkeypatch) + ["noise", "OS_HORIZON_EXPRESSION_RECORD {broken"]
    rows = scorer.expressions(scorer.parse_records(lines))
    assert len(rows) == 4 and {tuple(row["tags"]) for row in rows} == {("NEAR",), ("W1",), ("W2", "MATCHED"), ("W3",)}

    def quote_for(contract, start, at):
        assert start == SESSION
        if contract.startswith("O:SPY261218"):
            return None  # W3 unpriced
        put = contract[-9] == "P"
        strike = int(contract[-8:]) / 1000
        intrinsic = max(strike - 680.0, 0.0) if put else 0.0  # the stock at 680 (near the target)
        return {"observed_at": (at - timedelta(minutes=3)).isoformat(), "bid": intrinsic + 0.5,
                "ask": intrinsic + 0.7, "underlying_price": 680.0}

    now = CUTOFF + timedelta(days=3)
    scored = {tuple(row["tags"]): row for row in scorer.score(rows, quote_for, now=now)}
    near = scored[("NEAR",)]
    assert near["1D"]["status"] == "PRICED" and near["1D"]["nearest_scenario"] == "TARGET"
    # exit long bid - short ask = (20.5) - (0.7) = 19.8 per share, minus the recorded debit, x100, minus 4 x $0.65
    assert near["1D"]["conservative"] == pytest.approx((19.8 - near["debit"]) * 100 - 2.6, abs=0.1)
    assert near["1D"]["quote_age_min"] == [3.0, 3.0]
    assert scored[("W2", "MATCHED")]["H"]["status"] == "PENDING"  # its horizon is Dec 4 17:00, after `now`
    assert near["H"]["status"] == "PRICED" and near["H"]["at"].startswith("2026-11-27T17:59")  # the expiry close
    assert scored[("W3",)]["1D"]["status"] == "UNPRICED"
    later = {tuple(row["tags"]): row for row in scorer.score(rows, quote_for, now=CUTOFF + timedelta(hours=2))}
    assert later[("NEAR",)]["1D"]["status"] == "PENDING"
    summary = scorer.summary(scorer.score(rows, quote_for, now=now))
    assert summary["tag"]["NEAR"]["1D"]["n"] == 1 and "W3" not in summary["tag"]
