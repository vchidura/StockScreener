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
    monkeypatch.delenv(he.OS_HORIZON_SPREAD_CEILING_SETTING, raising=False)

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
    assert document["version"] == "os-horizon-expression-record-v2" and len(sha) == 64
    assert document["applied"] is False and document["execution_permission"] is False


# --- the rule ----------------------------------------------------------------------------------------------------------

def test_horizon_expiries_tag_near_weeks_and_matched():
    tags = he.horizon_expiries(EXPIRIES + (SESSION,), session=SESSION, matched=date(2026, 12, 11),
                               policy_value=he.HorizonExpressionPolicy())
    # 0DTE never; W1 = Dec 2 (7 DTE), W2 = Dec 11 (16, nearer 14 than Dec 4's 9), W3 = Dec 18 (23); Jan 8 untagged.
    assert tags == {date(2026, 11, 27): ["NEAR"], date(2026, 12, 2): ["W1"], date(2026, 12, 11): ["W2", "MATCHED"],
                    date(2026, 12, 18): ["W3"]}


def test_week_expiries_take_the_most_traded_listing_within_three_days_then_open_interest():
    fridays = (date(2026, 12, 4), date(2026, 12, 11), date(2026, 12, 18))
    wednesdays = (date(2026, 12, 2), date(2026, 12, 9), date(2026, 12, 16))
    listed = (date(2026, 11, 27), *fridays, *wednesdays)
    policy = he.HorizonExpressionPolicy()
    # Day volume decides even where the Wednesday listing holds more open interest.
    liquidity = {**{value: {"day_volume": 90_000, "open_interest": 1_000} for value in fridays},
                 **{value: {"day_volume": 4_000, "open_interest": 500_000} for value in wednesdays}}
    tags = he.horizon_expiries(listed, session=SESSION, matched=None, policy_value=policy, liquidity=liquidity)
    assert {tag: expiry for expiry, values in tags.items() for tag in values if tag.startswith("W")} == {
        "W1": date(2026, 12, 4), "W2": date(2026, 12, 11), "W3": date(2026, 12, 18)}
    # Equal day volume: open interest breaks the tie.
    tied = {**{value: {"day_volume": 10, "open_interest": 1_000} for value in fridays},
            **{value: {"day_volume": 10, "open_interest": 9_000} for value in wednesdays}}
    by_oi = he.horizon_expiries(listed, session=SESSION, matched=None, policy_value=policy, liquidity=tied)
    assert {tag: expiry for expiry, values in by_oi.items() for tag in values if tag.startswith("W")} == {
        "W1": date(2026, 12, 2), "W2": date(2026, 12, 9), "W3": date(2026, 12, 16)}
    nearest = he.horizon_expiries(listed, session=SESSION, matched=None, policy_value=policy)
    assert {tag: expiry for expiry, values in nearest.items() for tag in values if tag.startswith("W")} == {
        "W1": date(2026, 12, 2), "W2": date(2026, 12, 9), "W3": date(2026, 12, 16)}  # nothing known: the nearest


def test_matched_horizon_counts_exchange_sessions_and_rejects_a_short_buffer():
    puts = [row for row in chain() if row.call_put == "P"]
    policy = he.HorizonExpressionPolicy()
    matched = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=TARGET, policy_value=policy)
    # 3.0 % away, daily sigma 20 % / sqrt(252) = 1.26 %: (3.0 / 1.26)^2 = 5.7 -> 6 sessions; the expiry must cover
    # max(5, 1.5 x 6 = 9) sessions after Nov 25 (Thanksgiving skipped): Dec 11 has 11, Dec 4 only 6.
    assert matched["distance_pct"] == pytest.approx(3.002, abs=0.01)
    assert matched["reference_expiry"] == "2026-12-11" and matched["iv_ref"] == IV
    assert (matched["status"], matched["trading_sessions"], matched["required_sessions"], matched["expiry"]) == (
        "MATCHED", 6, 9, "2026-12-11")
    assert matched["expiry_sessions"] == 11 and matched["basis"] == "SCENARIO_ASSUMPTION_NOT_FORECAST"
    # Insufficient buffer: 25 sessions need 38; the farthest read (Jan 8) has fewer -> rejected, never "matched".
    far = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=SPOT * 0.82, policy_value=policy)
    assert far["status"] == "INSUFFICIENT_EXPIRY_COVERAGE" and far["expiry"] is None
    assert (far["trading_sessions"], far["required_sessions"], far["farthest_expiry"]) == (25, 38, "2027-01-08")
    assert far["farthest_sessions"] < 38
    near = he.matched_horizon(puts, session=SESSION, spot=SPOT, target=SPOT * 0.997, policy_value=policy)
    assert (near["trading_sessions"], near["required_sessions"], near["expiry"]) == (1, 5, "2026-12-04")


def test_an_insufficient_buffer_builds_no_matched_expression():
    entry = he.evaluate_signal(signal(target=SPOT * 0.86, stop=718.79), rows=chain(), spot=SPOT, cutoff=CUTOFF)
    assert entry["matched"]["status"] == "INSUFFICIENT_EXPIRY_COVERAGE"
    assert not any("MATCHED" in item["tags"] for item in entry.get("expressions") or ())


def test_checkpoints_follow_the_exchange_calendar():
    policy = he.HorizonExpressionPolicy()
    far_expiry = date(2026, 12, 18)
    # Holiday: an entry on Wed Nov 25 never checks Thu Nov 26 (Thanksgiving); S1 is Fri Nov 27 at the same elapsed time.
    points = he.checkpoints(CUTOFF, far_expiry, horizon_sessions=6, policy_value=policy)
    assert points["S1"]["session"] == "2026-11-27" and points["S1"]["effective"] == "2026-11-27T17:00+00:00"
    assert not any(point["session"] == "2026-11-26" for point in points.values())
    assert points["S5"]["session"] == "2026-12-03" and points["H"]["session"] == "2026-12-04"
    assert not any(point["clipped_to_expiry"] or point["duplicate_of"] for point in points.values())
    # Early close: an entry at 20:30 UTC asks for 20:30 on Nov 27, which closes at 18:00 UTC (13:00 New York).
    late = he.checkpoints(datetime(2026, 11, 25, 20, 30, tzinfo=UTC), far_expiry, horizon_sessions=1, policy_value=policy)
    assert late["S1"]["requested"] == "2026-11-27T18:00+00:00" == late["S1"]["effective"]
    assert late["H"]["duplicate_of"] == "S1"  # one session: the same checkpoint, not a second outcome
    # Weekend: Friday Nov 20 -> Monday Nov 23.
    friday = he.checkpoints(datetime(2026, 11, 20, 15, 0, tzinfo=UTC), far_expiry, horizon_sessions=2,
                            policy_value=policy)
    assert friday["S1"]["effective"] == "2026-11-23T15:00+00:00"
    # Expiry clip: Nov 27 expiry closes 18:00 UTC; S5 and H clip there, H is a duplicate of S5.
    near = he.checkpoints(CUTOFF, date(2026, 11, 27), horizon_sessions=6, policy_value=policy)
    assert near["S1"]["clipped_to_expiry"] is False
    assert near["S5"]["clipped_to_expiry"] and near["S5"]["effective"] == "2026-11-27T18:00+00:00"
    assert near["S5"]["requested"] == "2026-12-03T17:00+00:00"
    assert near["H"]["duplicate_of"] == "S5"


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
            assert set(item[grid]) == {"S1", "S5", "H"} and all(len(values) == 3 for values in item[grid].values())
        assert item["spread_of_mid"] == pytest.approx(sum(item["leg_spreads"]) / item["mid"], abs=1e-3)
        assert item["usable_size"] is None and "no quote sizes" in item["size_basis"]
        assert item["coverage"]["rows"] > 0 and item["coverage"]["day_volume"] > 0 and item["oi_basis"]
        assert item["valuation"] == "INDICATIVE_BLACK_SCHOLES_R0_Q0" and len(item["expression_id"]) == 24
    near, matched, far = expressions[("NEAR",)], expressions[("W2", "MATCHED")], expressions[("W3",)]
    # The study's shape: the near expiry pays most at the target after one session and bleeds most when flat.
    assert near["pl"]["S1"][0] > matched["pl"]["S1"][0] > far["pl"]["S1"][0]
    assert near["pl"]["H"][1] < matched["pl"]["H"][1]
    assert far["pl"]["S5"][1] > near["pl"]["S5"][1]  # five sessions flat: the near expiry has bled out
    assert near["checkpoints"]["H"]["duplicate_of"] == "S5" and near["checkpoints"]["S5"]["clipped_to_expiry"]
    assert matched["checkpoints"]["H"]["effective"] == "2026-12-04T17:00+00:00"  # 6 sessions (Nov 26 skipped)
    assert entry["signal_key"] == ["SPY", -1, TARGET, STOP] and entry["session"] == "2026-11-25"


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
    summary = he.record_os_horizon_expressions(cutoff=CUTOFF, window_id="w-1",
                                               emit=lambda e, d: lines.append((e, d)))
    assert summary["built"] == 2 and summary["parts"] == len(lines) >= 1  # v2 entries are richer: maybe 2 parts
    for index, (event, document) in enumerate(lines, start=1):
        assert event == he.OS_HORIZON_EXPRESSION_RECORD_EVENT and (document["part"], document["parts"]) == (
            index, len(lines))
        assert len(f"{event} {json.dumps(document, sort_keys=True, default=str)}".encode()) <= he.LINE_BYTE_LIMIT
    document = lines[0][1]
    assert document["applied"] is False
    os2 = document["lanes"]["OS2"]
    assert (os2["new"], os2["duplicates"], os2["repeats"]) == (1, 1, 0)  # s-2b: same name, side, target, stop
    assert "signals" not in os2
    signals = [entry for _event, part in lines for entry in part["signals"]]
    assert [entry["lane"] for entry in signals] == ["OS1", "OS2"]
    assert all(len(entry["expressions"]) == 4 for entry in signals)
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


# --- P2-4 (fix session Nov 28): the W2 spread ceiling ----------------------------------------------------------------

def _wide(expiry, half_spread=2.0):
    """The default chain with one expiry's quotes `half_spread` wide on each side."""
    return [row for row in chain() if row.expiration != expiry] + chain(expiries=(expiry,), half_spread=half_spread)


def _by_expiry(entry):
    return {item["expiry"]: item for item in entry["expressions"]}


@pytest.mark.parametrize("raw, expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                           ("On", "ON")])
def test_spread_ceiling_switch_values(raw, expected):
    environ = {} if raw is None else {he.OS_HORIZON_SPREAD_CEILING_SETTING: raw}
    assert he.os_horizon_spread_ceiling_mode(environ).value == expected


def test_spread_ceiling_junk_is_refused_at_start_and_off_in_a_window(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_SPREAD_CEILING_SETTING, "MAYBE")
    with pytest.raises(ValueError, match=he.OS_HORIZON_SPREAD_CEILING_SETTING):
        he.prepare_os_horizon_expression()
    assert he._spread_ceiling_in_window(None) is he.OSHorizonSpreadCeilingMode.OFF


def test_standard_monthly_and_the_w2_fallback_expiry():
    assert he.standard_monthly(date(2026, 12, 18)) and not he.standard_monthly(date(2026, 12, 11))
    assert he.standard_monthly(date(2026, 6, 18))  # Juneteenth, Fri Jun 19 2026: the Thursday before
    assert he.standard_monthly(date(2025, 4, 17))  # Good Friday Apr 18 2025: the Thursday before
    assert not he.standard_monthly(date(2026, 4, 16))  # Apr 17 2026 is a session: the Friday is the monthly
    policy = he.HorizonExpressionPolicy()
    assert he.monthly_fallback_expiry(EXPIRIES, session=SESSION, tag="W2", policy_value=policy) == date(2026, 12, 18)
    assert he.monthly_fallback_expiry((date(2026, 12, 11), date(2027, 1, 8)), session=SESSION, tag="W2",
                                      policy_value=policy) is None
    # Nov 27 2026 (the live day): W2 = Dec 11, the monthly Dec 18 (21 DTE); never one shorter than the band (11 DTE).
    assert he.monthly_fallback_expiry((date(2026, 12, 4), date(2026, 12, 11), date(2026, 12, 18)),
                                      session=date(2026, 11, 27), tag="W2", policy_value=policy) == date(2026, 12, 18)
    assert he.monthly_fallback_expiry((date(2026, 11, 20), date(2026, 12, 11)), session=date(2026, 11, 13), tag="W2",
                                      policy_value=policy) is None  # Nov 20 monthly: 7 DTE, below the band


def test_spread_ceiling_off_is_todays_record_byte_for_byte():
    rows = _wide(date(2026, 12, 11))
    today = he.evaluate_signal(signal(), rows=rows, spot=SPOT, cutoff=CUTOFF)
    off = he.evaluate_signal(signal(), rows=rows, spot=SPOT, cutoff=CUTOFF,
                             spread_ceiling=he.OSHorizonSpreadCeilingMode.OFF)
    assert json.dumps(today, sort_keys=True, default=str) == json.dumps(off, sort_keys=True, default=str)
    assert "spread_ceiling" not in json.dumps(today) and _by_expiry(today)["2026-12-11"]["spread_of_mid"] > 0.30
    assert he.window_document(CUTOFF, "w", {}) == he.window_document(
        CUTOFF, "w", {}, spread_ceiling=he.OSHorizonSpreadCeilingMode.OFF)
    assert "spread_ceiling" not in he.window_document(CUTOFF, "w", {})


def test_spread_ceiling_record_names_the_monthly_and_changes_no_tag():
    rows = _wide(date(2026, 12, 11))
    off = he.evaluate_signal(signal(), rows=rows, spot=SPOT, cutoff=CUTOFF)
    entry = he.evaluate_signal(signal(), rows=rows, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.RECORD)
    expressions = _by_expiry(entry)
    assert [item["tags"] for item in entry["expressions"]] == [item["tags"] for item in off["expressions"]]
    note = expressions["2026-12-11"].pop("spread_ceiling")
    assert entry.pop("spread_ceiling") == [note]  # the signal's decision, beside the expression's note
    assert note["status"] == "WOULD_MOVE" and note["fallback_expiry"] == "2026-12-18" and note["tag"] == "W2"
    assert note["spread_of_mid"] > he.SPREAD_CEILING_OF_MID >= note["fallback_spread_of_mid"]
    assert note["fallback_expression_id"] == expressions["2026-12-18"]["expression_id"]
    assert json.dumps(entry, sort_keys=True, default=str) == json.dumps(off, sort_keys=True, default=str)


def test_spread_ceiling_on_moves_w2_to_the_monthly_and_keeps_the_rest():
    rows = _wide(date(2026, 12, 11))
    entry = he.evaluate_signal(signal(), rows=rows, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    expressions = _by_expiry(entry)
    assert expressions["2026-12-11"]["tags"] == ["MATCHED"]  # the matched horizon stays where it is
    assert expressions["2026-12-11"]["spread_ceiling"]["status"] == "MOVED"
    assert expressions["2026-12-18"]["tags"] == ["W2", "W3"]
    assert expressions["2026-12-18"]["spread_ceiling"]["moved_from"] == "2026-12-11"
    assert [item["expiry"] for item in entry["expressions"]] == sorted(expressions)
    # An entry left without tags is dropped: a bullish signal 1.9 % away (MATCHED on Dec 4) has only W2 on Dec 11.
    rows = _wide(date(2026, 12, 11), half_spread=1.0)
    bullish = he.evaluate_signal(signal(1, target=712.0, stop=690.0), rows=rows, spot=SPOT, cutoff=CUTOFF)
    assert _by_expiry(bullish)["2026-12-11"]["tags"] == ["W2"]
    assert _by_expiry(bullish)["2026-12-11"]["spread_of_mid"] > he.SPREAD_CEILING_OF_MID
    moved = he.evaluate_signal(signal(1, target=712.0, stop=690.0), rows=rows, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    tags = {item["expiry"]: item["tags"] for item in moved["expressions"]}
    assert "2026-12-11" not in tags and "W2" in tags["2026-12-18"]
    assert [note["status"] for note in moved["spread_ceiling"]] == ["MOVED"]  # kept although its entry is gone


def test_spread_ceiling_keeps_w2_when_the_monthly_is_wide_too_absent_or_already_it():
    both = [row for row in _wide(date(2026, 12, 11)) if row.expiration != date(2026, 12, 18)] + chain(
        expiries=(date(2026, 12, 18),), half_spread=2.0)
    entry = he.evaluate_signal(signal(), rows=both, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    w2 = _by_expiry(entry)["2026-12-11"]
    assert "W2" in w2["tags"] and w2["spread_ceiling"]["status"] == "FALLBACK_ABOVE_CEILING"
    assert w2["spread_ceiling"]["fallback_spread_of_mid"] > he.SPREAD_CEILING_OF_MID
    no_monthly = [row for row in _wide(date(2026, 12, 11)) if row.expiration != date(2026, 12, 18)]
    entry = he.evaluate_signal(signal(), rows=no_monthly, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    w2 = next(item for item in entry["expressions"] if "W2" in item["tags"])
    assert w2["spread_ceiling"]["status"] == "NO_MONTHLY_IN_READ" and w2["spread_ceiling"]["fallback_expiry"] is None
    only = chain(expiries=(date(2026, 11, 27),)) + chain(expiries=(date(2026, 12, 18),), half_spread=2.0)
    entry = he.evaluate_signal(signal(), rows=only, spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    w2 = next(item for item in entry["expressions"] if "W2" in item["tags"])
    assert w2["expiry"] == "2026-12-18" and w2["spread_ceiling"]["status"] == "ALREADY_MONTHLY"
    entry = he.evaluate_signal(signal(), rows=chain(), spot=SPOT, cutoff=CUTOFF,
                               spread_ceiling=he.OSHorizonSpreadCeilingMode.ON)
    assert "spread_ceiling" not in json.dumps(entry)  # under the ceiling: no note at all


def test_spread_ceiling_through_the_window_hook_counts_and_names_the_ceiling(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    rows = _wide(date(2026, 12, 11))
    lanes = {"OS2": _lane(_invocation(signal()))}
    lines = {}
    for mode in ("", "RECORD", "ON"):
        he._SESSION.update(session=None, recorded=set())
        monkeypatch.setenv(he.OS_HORIZON_SPREAD_CEILING_SETTING, mode)
        he.attach_os_horizon_expressions(CatalogCursor(rows), _plan(), lanes)
        out = []
        he.record_os_horizon_expressions(cutoff=CUTOFF, window_id="w-1", emit=lambda e, d: out.append(d))
        lines[mode] = out
    assert "spread_ceiling" not in json.dumps(lines[""], default=str)
    assert lines["RECORD"][0]["lanes"]["OS2"]["spread_ceiling"] == {"WOULD_MOVE": 1}
    assert lines["ON"][0]["lanes"]["OS2"]["spread_ceiling"] == {"MOVED": 1}
    assert lines["ON"][0]["spread_ceiling"]["mode"] == "ON"
    assert lines["ON"][0]["spread_ceiling"]["ceiling_of_mid"] == he.SPREAD_CEILING_OF_MID
    setting = []
    for environ in ({}, {he.OS_HORIZON_SPREAD_CEILING_SETTING: "RECORD"}):
        he.log_os_horizon_expression_setting(he.OSHorizonExpressionMode.RECORD, emit=lambda e, d: setting.append(d),
                                             environ=environ)
    assert "spread_ceiling" not in setting[0] and setting[1]["spread_ceiling"]["mode"] == "RECORD"
    assert setting[0]["policy_sha256"] == setting[1]["policy_sha256"] == he.policy()[1]  # the policy is unchanged


# --- the offline scorer -------------------------------------------------------------------------------------------------

def _recorded_line(monkeypatch):
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    he.attach_os_horizon_expressions(CatalogCursor(chain()), _plan(), {"OS2": _lane(_invocation(signal()))})
    lines = []
    he.record_os_horizon_expressions(cutoff=CUTOFF, window_id="w-1", emit=lambda e, d: lines.append(
        f"2026-11-25T17:01:02.123Z {e} {json.dumps(d, default=str)}"))
    return lines


def _scorer():
    from scripts import score_os_horizon_expressions as scorer

    return scorer


def _quote(at, *, bid, ask, quote_age=timedelta(minutes=3), observed_age=timedelta(minutes=1), price=680.0):
    return {"observed_at": (at - observed_age).isoformat(), "quote_at": (at - quote_age).isoformat(),
            "bid": bid, "ask": ask, "underlying_price": price}


def _fresh_quotes(contract, start, at):
    assert start == SESSION
    put = contract[-9] == "P"
    strike = int(contract[-8:]) / 1000
    intrinsic = max(strike - 680.0, 0.0) if put else 0.0  # the stock at 680 (near the target)
    return _quote(at, bid=intrinsic + 0.5, ask=intrinsic + 0.7)


def test_scorer_prices_each_checkpoint_once_from_fresh_two_sided_quotes(monkeypatch):
    scorer = _scorer()
    lines = _recorded_line(monkeypatch) + ["noise", "OS_HORIZON_EXPRESSION_RECORD {broken"]
    rows = scorer.expressions(scorer.parse_records(lines))
    assert len(rows) == 4 and {tuple(row["tags"]) for row in rows} == {("NEAR",), ("W1",), ("W2", "MATCHED"), ("W3",)}
    now = CUTOFF + timedelta(days=3)  # Nov 28: S1 (Nov 27) is past; S5 / H pending except where the expiry clipped
    scored = {tuple(row["tags"]): row for row in scorer.score(rows, _fresh_quotes, now=now)}
    near = scored[("NEAR",)]
    assert near["basis"] == "QUOTE_BASED_ESTIMATE_NOT_FILLS"
    assert near["S1"]["status"] == "PRICED" and near["S1"]["at"].startswith("2026-11-27T17:00")
    assert near["S1"]["nearest_scenario"] == "TARGET"
    # exit long bid - short ask = (20.5) - (0.7) = 19.8 per share, minus the recorded debit, x100, minus 4 x $0.65
    assert near["S1"]["conservative"] == pytest.approx((19.8 - near["debit"]) * 100 - 2.6, abs=0.1)
    assert near["S1"]["quote_age_s"] == [180.0, 180.0] and near["S1"]["leg_skew_s"] == 0.0
    assert near["S5"]["status"] == "PRICED" and near["S5"]["clipped_to_expiry"] is True
    assert "H" not in near  # H is a duplicate of S5 (both clipped to the expiry close): not a second outcome
    assert scored[("W2", "MATCHED")]["S5"]["status"] == "PENDING"
    summary = scorer.summary(scorer.score(rows, _fresh_quotes, now=now))
    assert summary["tag"]["NEAR"]["S1"]["priced"] == 1 and summary["tag"]["NEAR"]["S1"]["unpriced"] == 0
    assert {"conservative_win_rate", "mid_win_rate"} <= set(summary["tag"]["NEAR"]["S1"])


@pytest.mark.parametrize(("case", "reason"), [
    ("stale", "QUOTE_STALE:LONG"), ("one_sided", "NOT_TWO_SIDED:SHORT"), ("asynchronous", "LEG_SKEW"),
    ("missing", "LEG_MISSING:SHORT"), ("after", "QUOTE_AFTER_CHECKPOINT:LONG"), ("no_quote_time", "QUOTE_TIME_MISSING:LONG")])
def test_bad_exit_quotes_stay_unpriced_and_out_of_the_priced_denominators(monkeypatch, case, reason):
    scorer = _scorer()
    rows = scorer.expressions(scorer.parse_records(_recorded_line(monkeypatch)))
    near_row = next(row for row in rows if row["tags"] == ["NEAR"])

    def quote_for(contract, start, at):
        quote = _fresh_quotes(contract, start, at)
        is_long = contract == near_row["long"]
        if case == "stale":  # the review's case: observations a day old, quote_at older still
            return {**quote, "observed_at": (at - timedelta(minutes=1440)).isoformat(),
                    "quote_at": (at - timedelta(minutes=1500)).isoformat()}
        if case == "one_sided" and not is_long:
            return {**quote, "bid": 0.0}
        if case == "asynchronous":  # each fresh enough alone, 8 minutes apart
            return {**quote, "quote_at": (at - timedelta(minutes=1 if is_long else 9)).isoformat()}
        if case == "missing" and not is_long:
            return None
        if case == "after" and is_long:
            return {**quote, "quote_at": (at + timedelta(seconds=30)).isoformat()}
        if case == "no_quote_time" and is_long:
            return {**quote, "quote_at": None}
        return quote

    scored = scorer.score([near_row], quote_for, now=CUTOFF + timedelta(days=3))
    check = scored[0]["S1"]
    assert check["status"] == "UNPRICED" and reason in check["reasons"]
    assert "conservative" not in check and "mid" not in check
    summary = scorer.summary(scored)["tag"]["NEAR"]["S1"]
    assert summary["priced"] == 0 and summary["unpriced"] == 1 and reason in summary["unpriced_reasons"]
    assert "conservative_win_rate" not in summary  # no priced outcome: no rate, never 0 of 0 counted as a loss


def test_a_restart_records_again_and_the_scorer_counts_each_expression_once(monkeypatch):
    scorer = _scorer()
    monkeypatch.setenv(he.OS_HORIZON_EXPRESSION_SETTING, "RECORD")
    lanes = {"OS2": _lane(_invocation(signal()))}
    lines = []

    def emit(event, document):
        lines.append(f"{event} {json.dumps(document, default=str)}")

    he.attach_os_horizon_expressions(CatalogCursor(chain()), _plan(), lanes)
    he.record_os_horizon_expressions(cutoff=CUTOFF, emit=emit)
    he._SESSION.update(session=None, recorded=set())  # the window service restarts: the session memo is gone
    later = CUTOFF + timedelta(minutes=5)
    he.attach_os_horizon_expressions(CatalogCursor(chain(observed=later - timedelta(seconds=60))), _plan(cutoff=later),
                                     lanes)
    he.record_os_horizon_expressions(cutoff=later, emit=emit)
    documents = scorer.parse_records(lines)
    ids = [{item["expression_id"] for entry in doc["signals"] for item in entry["expressions"]} for doc in documents]
    assert len(documents) == 2 and ids[0] and ids[0] == ids[1]  # recorded twice, same identities
    rows = scorer.expressions(documents)
    assert len(rows) == len(ids[0]) and {row["cutoff"] for row in rows} == {CUTOFF.isoformat()}  # the first entry


def test_a_v1_record_without_session_checkpoints_is_not_scored():
    scorer = _scorer()
    row = {"cutoff": CUTOFF.isoformat(), "tags": ["NEAR"], "long": "O:X", "short": "O:Y", "debit": 1.0, "mid": 0.9,
           "spot": SPOT, "target": TARGET, "stop": STOP, "horizon_at": "2026-11-26T17:00+00:00"}
    (result,) = scorer.score([row], lambda *_: None, now=CUTOFF + timedelta(days=9))
    assert result["status"] == "NOT_SCORABLE_V1_RECORD" and not any(key in result for key in ("S1", "S5", "H"))
