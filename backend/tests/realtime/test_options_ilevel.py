"""G106 I-LEVEL (Nov 23): SPREAD_RANGE_LOCATOR (CR2 credit verticals at the ex-0DTE walls, CR3 iron condors, BF1
butterflies), RECORD only, in the Options scheduler behind REALTIME_V3_ILEVEL.

OFF attaches nothing, reads nothing and logs nothing; RECORD observes the levels recorder (no extra SQL for levels), reads
the legs once per window and logs one OPTIONS_ILEVEL_RECORD line; never fails the window."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import numpy as np
import pytest

from realtime import advanced_options_ilevel as il
from realtime.advanced_options_os_expression_catalog import CatalogRow
from test_advanced_options_levels import _service

UTC = timezone.utc
SESSION = date(2026, 11, 19)
CUTOFF = datetime(2026, 11, 19, 17, 0, tzinfo=UTC)
OBSERVED = CUTOFF + timedelta(seconds=80)
EXPIRY = date(2026, 12, 18)
SPOT = 100.0
POLICY = il.IlevelPolicy()


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(il.ILEVEL_SETTING, raising=False)


def row(strike, kind, *, delta, bid, ask, oi=5000, volume=500, iv=0.40, expiry=EXPIRY, name="AAPL"):
    return CatalogRow(contract_ticker=f"O:{name}{expiry:%y%m%d}{kind}{int(strike * 1000):08d}", underlying=name,
                      call_put=kind, expiration=expiry, strike=float(strike), bid=bid, ask=ask, quote_at=OBSERVED,
                      observed_at=OBSERVED, open_interest=oi, day_volume=volume, iv=iv, delta=delta, spot=SPOT)


PUTS = [row(97, "P", delta=-0.32, bid=1.50, ask=1.52), row(95, "P", delta=-0.25, bid=1.10, ask=1.12),
        row(94, "P", delta=-0.21, bid=0.92, ask=0.94), row(93, "P", delta=-0.18, bid=0.76, ask=0.78),
        row(92, "P", delta=-0.15, bid=0.62, ask=0.64), row(90, "P", delta=-0.10, bid=0.40, ask=0.42)]
CALLS = [row(103, "C", delta=0.32, bid=1.45, ask=1.47), row(105, "C", delta=0.25, bid=1.05, ask=1.07),
         row(106, "C", delta=0.21, bid=0.88, ask=0.90), row(107, "C", delta=0.18, bid=0.72, ask=0.74),
         row(108, "C", delta=0.15, bid=0.60, ask=0.62), row(110, "C", delta=0.10, bid=0.38, ask=0.40)]
LEVELS = {"available": True, "regime_at_spot": "POSITIVE_GAMMA", "gex_sign": "POSITIVE", "flip": 97.5,
          "spot_vs_flip": "ABOVE", "call_wall": "105", "put_wall": "95", "peak_gamma_strike": "100",
          "zero_dte_peak": None}
WALLS = {"put": 95.0, "call": 105.0}


def evaluate(**overrides):
    kwargs = dict(levels=LEVELS, walls=WALLS, spot=SPOT, at=OBSERVED, credit_rows=PUTS + CALLS, butterfly_rows=[],
                  credit_expiry=(EXPIRY, 29), butterfly_expiry=None, hv={"20": 0.30, "30": 0.32},
                  term={"iv7": 0.38, "iv30": 0.40, "basis": "TEST"}, trend_pct=0.1, minutes_to_close=240,
                  policy_value=POLICY)
    kwargs.update(overrides)
    return il.evaluate_name("AAPL", **kwargs)


def by(entry, detector, side=None):
    return next(c for c in entry["candidates"] if c["detector"] == detector and c.get("side") == side)


# --- switch ----------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert il.ilevel_mode({}) is il.IlevelMode.OFF
    assert il.ilevel_mode({il.ILEVEL_SETTING: ""}) is il.IlevelMode.OFF
    assert il.ilevel_mode({il.ILEVEL_SETTING: "record"}) is il.IlevelMode.RECORD
    for bad in ("ON", "on", "TRUE", "1"):
        with pytest.raises(ValueError, match=il.ILEVEL_SETTING):
            il.ilevel_mode({il.ILEVEL_SETTING: bad})


def test_policy_names_the_manual_ids_and_is_hashed():
    document, sha = il.policy()
    assert document["model"] == "SPREAD_RANGE_LOCATOR" and set(document["detectors"]) == {"CR2", "CR3", "BF1"}
    assert len(sha) == 64 and document["applied"] is False and "gex_caveats" in document["reasons"]


def test_start_off_attaches_nothing():
    attached = []
    levels = SimpleNamespace(attach_observer=attached.append)
    assert il.start_ilevel("OFF", levels=levels) is None and attached == []


def test_start_record_without_levels_is_inactive_with_one_line():
    lines = []
    assert il.start_ilevel("RECORD", levels=None, emit=lambda e, d: lines.append((e, d))) is None
    assert lines[0][0] == il.ILEVEL_SETTING_EVENT and lines[0][1]["active"] is False


def test_start_record_attaches_to_levels_and_vcrush():
    attached = []
    levels = SimpleNamespace(attach_observer=lambda fn: attached.append(("levels", fn)))
    vcrush = SimpleNamespace(attach_observer=lambda fn: attached.append(("vcrush", fn)))
    recorder = il.start_ilevel("RECORD", levels=levels, vcrush=vcrush, emit=lambda e, d: None)
    assert isinstance(recorder, il.IlevelRecorder) and [kind for kind, _ in attached] == ["levels", "vcrush"]


# --- the rule ---------------------------------------------------------------------------------------------------------

def test_put_credit_vertical_at_the_put_wall():
    structure = il.credit_vertical(PUTS, side="put", level=95.0, spot=SPOT, at=OBSERVED, policy_value=POLICY)
    assert structure["structure"] == "PUT_CREDIT_VERTICAL"
    assert structure["short_leg"]["strike"] == 95.0 and structure["long_leg"]["strike"] == 94.0
    assert structure["natural_credit"] == pytest.approx(1.10 - 0.94)
    assert structure["max_loss"] == pytest.approx(1 - 0.16) and structure["breakeven"] == pytest.approx(94.84)
    assert structure["pop_proxy"] == pytest.approx(0.75) and structure["greeks"]["delta"] > 0
    assert "limits_failed" not in structure


def test_call_credit_vertical_at_the_call_wall():
    structure = il.credit_vertical(CALLS, side="call", level=105.0, spot=SPOT, at=OBSERVED, policy_value=POLICY)
    assert structure["structure"] == "CALL_CREDIT_VERTICAL"
    assert structure["short_leg"]["strike"] == 105.0 and structure["long_leg"]["strike"] == 106.0
    assert structure["greeks"]["delta"] < 0 and structure["greeks"]["theta"] > 0


def test_short_moves_out_until_its_delta_is_in_band():
    near = [row(97, "P", delta=-0.40, bid=2.0, ask=2.02)] + PUTS[1:]
    structure = il.credit_vertical(near, side="put", level=97.0, spot=SPOT, at=OBSERVED, policy_value=POLICY)
    assert structure["short_leg"]["strike"] == 95.0


def test_reasons_and_priced_but_limited_structures():
    assert il.credit_vertical(PUTS, side="put", level=None, spot=SPOT, at=OBSERVED,
                              policy_value=POLICY)["reason"] == "ILV_NO_WALL_ON_SIDE"
    assert il.credit_vertical(PUTS, side="put", level=80.0, spot=SPOT, at=OBSERVED,
                              policy_value=POLICY)["reason"] == "ILV_NO_STRIKE_BEYOND_LEVEL"
    far = [row(90, "P", delta=-0.10, bid=0.40, ask=0.43), row(89, "P", delta=-0.08, bid=0.3, ask=0.33)]
    assert il.credit_vertical(far, side="put", level=91.0, spot=SPOT, at=OBSERVED,
                              policy_value=POLICY)["reason"] == "ILV_SHORT_DELTA_BELOW"
    wide = [row(95, "P", delta=-0.25, bid=1.00, ask=1.20), row(94, "P", delta=-0.21, bid=0.80, ask=0.95)]
    structure = il.credit_vertical(wide, side="put", level=95.0, spot=SPOT, at=OBSERVED, policy_value=POLICY)
    assert structure["status"] == "OK" and "ILV_COMBINED_SPREAD_WIDE" in structure["limits_failed"]
    thin = [row(95, "P", delta=-0.25, bid=1.1, ask=1.14, oi=10), PUTS[2]]
    assert il.credit_vertical(thin, side="put", level=95.0, spot=SPOT, at=OBSERVED,
                              policy_value=POLICY)["reason"] == "ILV_SHORT_OPEN_INTEREST_BELOW"


def test_positive_gamma_between_the_walls_gives_candidates():
    entry = evaluate()
    assert by(entry, "CR2", "PUT")["status"] == il.CANDIDATE
    assert by(entry, "CR2", "CALL")["status"] == il.CANDIDATE
    condor = by(entry, "CR3")
    assert condor["structure"] == "IRON_CONDOR" and condor["status"] == il.CANDIDATE
    assert abs(condor["greeks"]["delta"]) <= POLICY.condor_max_net_delta
    put = by(entry, "CR2", "PUT")
    assert put["level_basis"] == "WALL_EX0DTE" and put["invalidate"]["spot_crosses_flip"] == "REGIME_CHANGE"
    assert put["invalidate"]["defend_short_abs_delta"] == 0.40 and put["exit_plan"]["take_profit_value"] > 0
    assert entry["context"]["richness"] == pytest.approx(il.atm_iv(PUTS + CALLS, SPOT) / 0.32, abs=1e-3)


def test_negative_gamma_prices_and_rejects_short_premium():
    entry = evaluate(levels={**LEVELS, "regime_at_spot": "NEGATIVE_GAMMA"})
    for candidate in entry["candidates"]:
        if candidate.get("structure"):
            assert candidate["status"] == il.REJECTED and "REJECTED_NEGATIVE_GAMMA" in candidate["reasons"]


def test_gates_trend_richness_term_and_walls():
    assert "ILV_TREND_AGAINST" in by(evaluate(trend_pct=-0.6), "CR2", "PUT")["reasons"]
    assert by(evaluate(trend_pct=-0.6), "CR2", "CALL")["status"] == il.CANDIDATE
    assert "ILV_TREND_UNKNOWN" in by(evaluate(trend_pct=None), "CR2", "PUT")["reasons"]
    assert "ILV_IV_NOT_RICH" in by(evaluate(hv={"20": 0.6, "30": 0.6}), "CR2", "PUT")["reasons"]
    assert "ILV_TERM_INVERTED" in by(evaluate(term={"iv7": 0.5, "iv30": 0.4}), "CR3")["reasons"]
    assert "ILV_NOT_NEUTRAL" in by(evaluate(trend_pct=0.8), "CR3")["reasons"]
    assert "ILV_SPOT_OUTSIDE_WALLS" in by(evaluate(walls={"put": 101.0, "call": 105.0}), "CR2", "CALL")["reasons"]


def test_butterfly_at_the_zero_dte_pin():
    today = date(2026, 11, 19)
    calls = [row(k, "C", delta=0.5, bid=b, ask=a, oi=300, volume=300, expiry=today)
             for k, b, a in ((99, 1.20, 1.24), (100, 0.60, 0.62), (101, 0.20, 0.22))]
    entry = evaluate(butterfly_rows=calls, butterfly_expiry=(today, 0),
                     levels={**LEVELS, "zero_dte_peak": {"strike": "100"}})
    fly = by(entry, "BF1")
    assert fly["structure"] == "CALL_BUTTERFLY" and fly["level_basis"] == "ZERO_DTE_PEAK"
    assert fly["natural_debit"] == pytest.approx(1.24 + 0.22 - 1.20) and fly["status"] == il.CANDIDATE
    late = by(evaluate(butterfly_rows=calls, butterfly_expiry=(today, 0), minutes_to_close=30,
                       levels={**LEVELS, "zero_dte_peak": {"strike": "100"}}), "BF1")
    assert "ILV_BF_TOO_LATE" in late["reasons"]
    far = by(evaluate(butterfly_rows=calls, butterfly_expiry=(today, 0), spot=102.0,
                      levels={**LEVELS, "zero_dte_peak": {"strike": "100"}}), "BF1")
    assert "ILV_BF_PIN_FAR" in far["reasons"]


def test_expiry_choice_prefers_the_most_open_interest_in_band():
    listed = [(date(2026, 11, 20), 1, 9e6), (date(2026, 12, 11), 22, 1e5), (date(2026, 12, 18), 29, 2e6),
              (date(2027, 1, 15), 57, 5e6)]
    assert il.choose_credit_expiry(listed, POLICY) == (date(2026, 12, 18), 29)
    assert il.choose_butterfly_expiry(listed, POLICY) == (date(2026, 11, 20), 1)
    assert il.choose_credit_expiry([(date(2026, 11, 20), 1, 1.0)], POLICY) is None


def test_term_state_rule():
    assert il.term_state(0.25, 0.22, POLICY)[0] == "INVERTED"
    assert il.term_state(0.20, 0.22, POLICY)[0] == "NORMAL"
    assert il.term_state(None, 0.22, POLICY)[0] == "UNKNOWN"


# --- the recorder -----------------------------------------------------------------------------------------------------

def chain(name="AAPL"):
    strikes = [r.strike for r in PUTS + CALLS]
    return SimpleNamespace(
        underlyer=name, observed_at=OBSERVED, spot=SPOT, strike=np.array(strikes),
        strike_text=tuple(str(int(s)) for s in strikes), is_call=np.array([r.call_put == "C" for r in PUTS + CALLS]),
        expiry=np.array([EXPIRY.toordinal()] * len(strikes)), calendar_dte=np.array([29] * len(strikes)),
        open_interest=np.array([float(r.open_interest) for r in PUTS + CALLS]),
        volatility=np.array([0.4] * len(strikes)), maturity=np.array([29 / 365] * len(strikes)),
        gamma=np.array([0.02] * len(strikes)), calendar=None)


class LegCursor:
    def __init__(self, rows, hv=(("AAPL:HV20", "0.30", "2026-11-18"), ("AAPL:HV30", "0.32", "2026-11-18"))):
        self.rows, self.hv, self.result, self.statements = rows, hv, [], []

    def execute(self, sql, params=None):
        self.statements.append(sql.split()[0])
        if "FROM unnest" in sql:
            self.result = [{"underlying": r.underlying, "contract_ticker": r.contract_ticker,
                            "contract_type": "call" if r.call_put == "C" else "put",
                            "expiration_date": r.expiration, "strike_price": r.strike, "bid": r.bid, "ask": r.ask,
                            "quote_at": r.quote_at, "observed_at": r.observed_at, "open_interest": r.open_interest,
                            "day_volume": r.day_volume, "implied_volatility": r.iv, "delta": r.delta,
                            "local_iv": r.iv, "local_delta": r.delta} for r in self.rows]
        elif "HISTORICAL_VOLATILITY" in sql:
            self.result = list(self.hv)
        else:
            self.result = []

    def fetchall(self):
        return list(self.result)


class Provider:
    def __init__(self, cursor):
        self.cursor, self.transactions = cursor, 0

    def transaction(self, role, read_only=False, **_):
        assert read_only
        self.transactions += 1
        cursor = self.cursor

        class Unit:
            def __enter__(self_inner):
                return SimpleNamespace(cursor=cursor)

            def __exit__(self_inner, *exc):
                return False

        return Unit()


def _recorder(lines):
    return il.IlevelRecorder(emit=lambda e, d: lines.append((e, json.loads(json.dumps(d, default=str)))),
                             fault=lambda **k: None, bounds=lambda s: (CUTOFF - timedelta(hours=3),
                                                                      CUTOFF + timedelta(hours=4)))


def _observe(recorder, cutoff=CUTOFF, regime="POSITIVE_GAMMA"):
    head = {"equity_cutoff": cutoff.isoformat()}
    recorder.observe_levels(head, {"AAPL": {**LEVELS, "regime_at_spot": regime}}, {"AAPL": chain()}, None)


def test_record_window_reads_once_and_logs_one_line(monkeypatch):
    monkeypatch.setattr(il, "ex0dte_walls", lambda chain: {"put": 95.0, "call": 105.0})
    lines = []
    recorder = _recorder(lines)
    provider = Provider(LegCursor(PUTS + CALLS))
    _observe(recorder, CUTOFF - timedelta(minutes=30))
    recorder.record_window(provider, session_date=SESSION, equity_cutoff=CUTOFF - timedelta(minutes=30),
                           window_id="w0")
    _observe(recorder)
    summary = recorder.record_window(provider, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w1")
    assert summary["status"] == "RECORDED" and provider.transactions == 2
    event, document = lines[-1]
    assert event == il.ILEVEL_RECORD_EVENT and document["status"] == "OK" and document["applied"] is False
    assert "AAPL:CR2:PUT" in document["candidates"] and document["names"][0]["context"]["trend_30m_pct"] == 0.0
    assert document["read"]["rows"] == len(PUTS + CALLS) and len(json.dumps(document)) < 15_000


def test_no_levels_this_window_reads_nothing():
    lines = []
    recorder = _recorder(lines)
    provider = Provider(LegCursor([]))
    _observe(recorder, CUTOFF - timedelta(minutes=5))
    recorder.record_window(provider, session_date=SESSION, equity_cutoff=CUTOFF, window_id="w")
    assert provider.transactions == 0 and lines[-1][1]["status"] == "NO_LEVELS_THIS_WINDOW"


def test_a_failed_read_is_a_failed_line_never_an_exception():
    lines = []
    recorder = _recorder(lines)

    class Broken:
        def transaction(self, *a, **k):
            raise RuntimeError("pool exhausted")

    _observe(recorder)
    summary = recorder.record_window(Broken(), session_date=SESSION, equity_cutoff=CUTOFF, window_id="w")
    assert summary["status"] == "FAILED" and lines[-1][0] == il.ILEVEL_RECORD_FAILED_EVENT


def test_bounded_keeps_every_candidate():
    names = [{"underlyer": f"N{i}", "context": {"spot": 1, "regime_at_spot": "NEGATIVE_GAMMA", "x": "y" * 400},
              "candidates": [{"detector": "CR2", "side": "PUT", "status": il.REJECTED, "reasons": ["R"],
                              "structure": "PUT_CREDIT_VERTICAL", "short_leg": {"a": "b" * 300}}]}
             for i in range(40)]
    names.append({"underlyer": "KEEP", "context": {}, "candidates": [{"detector": "CR2", "side": "PUT",
                                                                       "status": il.CANDIDATE, "reasons": []}]})
    document = il.bounded({"names": names})
    assert len(json.dumps(document)) < 15_000
    assert any(entry["underlyer"] == "KEEP" for entry in document["names"])


# --- the levels / V-CRUSH observers and the scheduler wiring -------------------------------------------------------------

def test_levels_recorder_calls_the_observer_and_off_has_none():
    from realtime import advanced_options_levels as levels

    recorder = levels.OptionsLevelsRecorder("RECORD", emit=lambda e, d: None, fault=lambda **k: None)
    assert recorder._observer is None
    seen = []
    recorder.attach_observer(lambda *args: seen.append(args))
    read = levels.LevelsRead(captures={}, complete={}, state="SKIPPED_NO_COMPLETE_CAPTURE")
    recorder._record = recorder._record  # the real method; a SKIPPED window still calls the observer once
    recorder.record_window(SimpleNamespace(), session_date=SESSION, equity_cutoff=CUTOFF, window_id="w",
                           breadth={"status": "NO_UNDERLYINGS"})
    assert len(seen) == 1 and seen[0][1] == {} and seen[0][2] == {}
    del read


def test_the_public_cycle_passes_the_recorder_only_when_on(monkeypatch):
    from realtime import advanced_options_continuous_scheduler as scheduler
    from test_advanced_options_levels import Cursor, Provider as LevelsProvider

    seen = []
    monkeypatch.setattr(scheduler, "_run_schedule_cycle", lambda provider, **kwargs: seen.append(kwargs) or {})
    scheduler.run_continuous_options_schedule_cycle(
        LevelsProvider(Cursor([("pg_try_advisory_xact_lock", [(True,)])])), session_date=SESSION, api_key="k")
    marker = object()
    scheduler.run_continuous_options_schedule_cycle(
        LevelsProvider(Cursor([("pg_try_advisory_xact_lock", [(True,)])])), session_date=SESSION, api_key="k",
        ilevel=marker)
    assert "ilevel" not in seen[0] and seen[1]["ilevel"] is marker and set(seen[1]) - set(seen[0]) == {"ilevel"}


def test_the_service_off_passes_nothing(monkeypatch, capsys):
    calls = _service(monkeypatch, "RECORD")
    assert "ilevel" not in calls[0]
    assert "OPTIONS_ILEVEL" not in capsys.readouterr().err


def test_the_service_in_record_with_levels_passes_one_recorder(monkeypatch, capsys):
    monkeypatch.setenv(il.ILEVEL_SETTING, "RECORD")
    calls = _service(monkeypatch, "RECORD")
    assert isinstance(calls[0]["ilevel"], il.IlevelRecorder)
    assert capsys.readouterr().err.count("OPTIONS_ILEVEL_SETTING ") == 1


def test_the_service_in_record_without_levels_is_inactive(monkeypatch, capsys):
    monkeypatch.setenv(il.ILEVEL_SETTING, "RECORD")
    calls = _service(monkeypatch, None)
    assert "ilevel" not in calls[0]
    err = capsys.readouterr().err
    assert err.count("OPTIONS_ILEVEL_SETTING ") == 1 and '"active":false' in err.replace(" ", "")


def test_the_scheduler_refuses_on(monkeypatch):
    monkeypatch.setenv(il.ILEVEL_SETTING, "ON")
    with pytest.raises(ValueError, match=il.ILEVEL_SETTING):
        _service(monkeypatch, None)
