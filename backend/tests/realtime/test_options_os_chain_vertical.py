"""G106 DIRECTIONAL_DEBIT_SPREAD (Nov 23): the OS chain debit vertical, RECORD only, behind REALTIME_V3_OS_CHAIN_VERTICAL.

OFF reads nothing, keeps nothing and logs nothing; RECORD records one OS_CHAIN_VERTICAL_RECORD line per window from the
DQ2 catalog rows (long = the DQ3 ranking's contract, short from the chain) and changes no lane."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from realtime import advanced_options_os_chain_vertical as cv
from realtime import advanced_options_os_expression_record as record
from realtime.advanced_options_os_expression_catalog import CatalogRow

UTC = timezone.utc
SESSION = date(2026, 11, 19)
CUTOFF = datetime(2026, 11, 19, 17, 0, tzinfo=UTC)
OBSERVED = CUTOFF - timedelta(seconds=90)
EXPIRY = date(2026, 11, 28)
SPOT = 100.0


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(cv.OS_CHAIN_VERTICAL_SETTING, raising=False)
    record._WINDOW.update(key=None, rows={}, pairs=set(), catalogs={}, ranks={})
    cv._MEMO.update(key=None, lanes={})
    yield
    record._WINDOW.update(key=None, rows={}, pairs=set(), catalogs={}, ranks={})
    cv._MEMO.update(key=None, lanes={})


def row(strike, kind="C", *, delta, bid, ask, oi=5000, volume=2000, iv=0.40, expiry=EXPIRY, observed=OBSERVED,
        quote_at=None, name="AAPL"):
    return CatalogRow(contract_ticker=f"O:{name}{expiry:%y%m%d}{kind}{int(strike * 1000):08d}", underlying=name,
                      call_put=kind, expiration=expiry, strike=float(strike), bid=bid, ask=ask,
                      quote_at=quote_at or observed, observed_at=observed, open_interest=oi, day_volume=volume,
                      iv=iv, delta=delta, spot=SPOT)


CALLS = [
    row(100, delta=0.52, bid=2.95, ask=3.00),
    row(101, delta=0.45, bid=2.45, ask=2.50),
    row(102, delta=0.38, bid=2.00, ask=2.04),
    row(103, delta=0.31, bid=1.62, ask=1.66, oi=40_000),  # the wall: most OI x gamma above spot
    row(104, delta=0.25, bid=1.30, ask=1.34),
    row(106, delta=0.16, bid=0.80, ask=0.84),
]
PUTS = [
    row(100, "P", delta=-0.48, bid=2.90, ask=2.95),
    row(99, "P", delta=-0.41, bid=2.40, ask=2.45),
    row(98, "P", delta=-0.34, bid=1.98, ask=2.02, oi=30_000),
    row(97, "P", delta=-0.27, bid=1.60, ask=1.64),
    row(95, "P", delta=-0.15, bid=0.95, ask=0.99),
]


def tight(rows):
    """The same strikes quoted one cent wide (the end-to-end tests let the DQ3 ranking pick the long)."""
    return [CatalogRow(**{**r.__dict__, "bid": round((r.bid + r.ask) / 2 - 0.005, 3),
                          "ask": round((r.bid + r.ask) / 2 + 0.005, 3)}) for r in rows]


TIGHT = tight(CALLS) + tight(PUTS)


def signal(direction=1, *, target=104.0, stop=98.0, name="AAPL", signal_id="sig-1"):
    return SimpleNamespace(signal_id=signal_id, underlyer=name, direction=direction, target=target, stop=stop,
                           trigger_price=SPOT, bars=())


# --- switch ----------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert cv.os_chain_vertical_mode({}) is cv.OSChainVerticalMode.OFF
    assert cv.os_chain_vertical_mode({cv.OS_CHAIN_VERTICAL_SETTING: " "}) is cv.OSChainVerticalMode.OFF
    assert cv.os_chain_vertical_mode({cv.OS_CHAIN_VERTICAL_SETTING: "record"}) is cv.OSChainVerticalMode.RECORD
    for bad in ("ON", "on", "YES", "1"):
        with pytest.raises(ValueError, match=cv.OS_CHAIN_VERTICAL_SETTING):
            cv.os_chain_vertical_mode({cv.OS_CHAIN_VERTICAL_SETTING: bad})


def test_policy_is_versioned_and_hashed():
    document, sha = cv.policy()
    assert document["version"] == cv.VERSION and document["detector"] == "DIRECTIONAL_DEBIT_SPREAD"
    assert len(sha) == 64 and document["applied"] is False


class Exploding:
    def __getattr__(self, name):
        raise AssertionError(f"OFF touched {name}")


def test_off_touches_nothing_and_logs_nothing(capsys):
    assert cv.attach_os_chain_verticals(Exploding(), Exploding(), {"OS1": Exploding()}) is None
    assert cv.record_os_chain_verticals(cutoff=CUTOFF, window_id="w") is None
    assert cv._MEMO["key"] is None
    assert capsys.readouterr().err == ""


def test_invalid_value_in_a_window_is_off_not_a_failure(monkeypatch, capsys):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "ON")
    assert cv.attach_os_chain_verticals(Exploding(), Exploding(), {}) is None
    assert cv.record_os_chain_verticals(cutoff=CUTOFF) is None
    with pytest.raises(ValueError):
        cv.prepare_os_chain_vertical()
    assert capsys.readouterr().err == ""


# --- the rule ---------------------------------------------------------------------------------------------------------

def test_bullish_signal_gets_a_call_debit_vertical_at_the_wall():
    entry = cv.evaluate_signal(signal(1), chosen=CALLS[0].contract_ticker, ranking_status="TOP", catalog_rows=CALLS,
                               rows=CALLS, spot=SPOT, cutoff=CUTOFF)
    assert entry["structure"] == "CALL_DEBIT_VERTICAL"
    assert entry["anchor"] == "WALL" and entry["wall"]["strike"] == 103.0
    assert entry["short_leg"]["strike"] == 103.0 and entry["long_leg"]["strike"] == 100.0
    assert entry["natural_debit"] == pytest.approx(3.00 - 1.62)
    assert entry["max_loss"] == entry["natural_debit"] and entry["max_profit"] == pytest.approx(3 - 1.38)
    assert entry["capital_at_risk"] == pytest.approx(138.0)
    assert entry["breakeven"] == pytest.approx(101.38)
    assert set(entry["scenarios"]) == {"TARGET", "STOP", "FLAT"}
    assert entry["scenarios"]["TARGET"] > entry["scenarios"]["STOP"]
    assert entry["greeks"]["delta"] > 0 and entry["exit_plan"]["time_exit"] == "SESSION_CLOSE"


def test_bearish_signal_gets_a_put_debit_vertical():
    entry = cv.evaluate_signal(signal(-1, target=96.0, stop=102.0), chosen=PUTS[0].contract_ticker,
                               ranking_status="TOP", catalog_rows=PUTS, rows=PUTS, spot=SPOT, cutoff=CUTOFF)
    assert entry["structure"] == "PUT_DEBIT_VERTICAL" and entry["anchor"] == "WALL"
    assert entry["short_leg"]["strike"] == 98.0 and entry["greeks"]["delta"] < 0
    assert entry["breakeven"] == pytest.approx(100 - (2.95 - 1.98))


def test_without_a_wall_the_target_then_the_delta_anchors():
    flat = [CALLS[0]] + [r for r in CALLS[1:] if r.strike != 103]  # no OI peak: the wall is wherever OI x gamma peaks
    no_oi = [CatalogRow(**{**r.__dict__, "open_interest": 1000}) for r in flat]
    entry = cv.evaluate_signal(signal(1, target=102.0), chosen=no_oi[0].contract_ticker, ranking_status="TOP",
                               catalog_rows=no_oi, rows=no_oi, spot=SPOT, cutoff=CUTOFF)
    assert entry["anchor"] in ("WALL", "TARGET", "DELTA") and "structure" in entry
    choice = cv.choose_short(no_oi[0], no_oi[1:], direction=1, spot=SPOT, wall=None, target=103.5, cutoff=CUTOFF,
                             policy_value=cv.ChainVerticalPolicy())
    assert choice[2] == "TARGET" and choice[0].strike == 104.0
    choice = cv.choose_short(no_oi[0], no_oi[1:], direction=1, spot=SPOT, wall=None, target=200.0, cutoff=CUTOFF,
                             policy_value=cv.ChainVerticalPolicy())
    assert choice[2] == "DELTA" and choice[0].strike == 104.0  # |delta| 0.25 is nearest 0.275


def test_reasons_are_stable():
    common = dict(ranking_status="TOP", catalog_rows=CALLS, rows=CALLS, spot=SPOT, cutoff=CUTOFF)
    assert cv.evaluate_signal(signal(1), chosen=None, **common)["reason"] == "OSCV_NO_RANKED_LONG"
    assert cv.evaluate_signal(signal(1), chosen="O:NOPE", **common)["reason"] == "OSCV_LONG_NOT_IN_CATALOG"
    deep = [row(95, delta=0.90, bid=5.0, ask=5.1)] + CALLS
    assert cv.evaluate_signal(signal(1), chosen=deep[0].contract_ticker, ranking_status="TOP", catalog_rows=deep,
                              rows=deep, spot=SPOT, cutoff=CUTOFF)["reason"] == "OSCV_LONG_DELTA_OUTSIDE"
    only = [CALLS[0]]
    assert cv.evaluate_signal(signal(1), chosen=only[0].contract_ticker, ranking_status="TOP", catalog_rows=only,
                              rows=only, spot=SPOT, cutoff=CUTOFF)["reason"] == "OSCV_NO_FURTHER_OTM_ROW"
    stale = [CALLS[0]] + [row(103, delta=0.31, bid=1.6, ask=1.66, quote_at=CUTOFF - timedelta(minutes=20))]
    assert cv.evaluate_signal(signal(1), chosen=stale[0].contract_ticker, ranking_status="TOP", catalog_rows=stale,
                              rows=stale, spot=SPOT, cutoff=CUTOFF)["reason"] == "OSCV_SHORT_QUOTE_STALE"


def test_rows_observed_after_the_cutoff_are_never_used():
    later = [CALLS[0]] + [row(103, delta=0.31, bid=1.6, ask=1.66, observed=CUTOFF + timedelta(seconds=30))]
    entry = cv.evaluate_signal(signal(1), chosen=later[0].contract_ticker, ranking_status="TOP", catalog_rows=later,
                               rows=later, spot=SPOT, cutoff=CUTOFF)
    assert entry["reason"] == "OSCV_NO_FURTHER_OTM_ROW"


def test_price_limits():
    policy = cv.ChainVerticalPolicy()
    long = CALLS[0]
    assert cv.price_vertical(long, row(100.25, delta=0.3, bid=2.8, ask=2.85), spot=SPOT,
                             policy_value=policy) == "OSCV_WIDTH_BELOW"
    assert cv.price_vertical(long, row(115, delta=0.3, bid=0.1, ask=0.12), spot=SPOT,
                             policy_value=policy) == "OSCV_WIDTH_ABOVE"
    assert cv.price_vertical(long, row(101, delta=0.3, bid=2.2, ask=2.25), spot=SPOT,
                             policy_value=policy) == "OSCV_REWARD_RISK_BELOW"
    wide = row(103, "C", delta=0.31, bid=1.3, ask=1.7)
    assert cv.price_vertical(row(100, delta=0.5, bid=2.6, ask=2.7), wide, spot=SPOT,
                             policy_value=policy) == "OSCV_COMBINED_SPREAD_WIDE"
    priced = cv.price_vertical(long, CALLS[3], spot=SPOT, policy_value=policy)
    assert priced["reward_risk"] >= 1 and priced["combined_spread_of_mid_debit"] <= 0.10


# --- the window hook ---------------------------------------------------------------------------------------------------

def _plan(cohort="c-1"):
    tick = SimpleNamespace(ticker="AAPL", evidence=SimpleNamespace(price=SPOT), trade=None, quote=None)
    return SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(cohort_id=cohort, session_date=SESSION),
                           rolling_state=SimpleNamespace(underlying_ticks=(tick,)))


def _lane(*invocations, blocked=()):
    return SimpleNamespace(invocations=tuple(invocations), blocked_reason_codes=blocked)


def _invocation(sig, *, confirmed=None, setup=None):
    outcome = SimpleNamespace(confirmed=confirmed is not None, confirmed_contract=confirmed, setup=setup)
    return SimpleNamespace(signal=sig, outcome=outcome, package=None, event_id="e")


class CatalogCursor:
    """Answers the DQ2 read with the rows of the asked (name, type) pairs."""

    def __init__(self, rows):
        self.rows, self.result, self.reads = rows, [], 0

    def execute(self, sql, params=None):
        if sql.startswith("SHOW"):
            self.result = [("2s",)]
        elif "set_config" in sql:
            self.result = [("x",)]
        elif "FROM unnest" in sql:
            self.reads += 1
            names, kinds = params[0], params[1]
            wanted = {(n, "C" if k == "call" else "P") for n, k in zip(names, kinds)}
            self.result = [_raw(r) for r in self.rows if (r.underlying, r.call_put) in wanted]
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


def test_record_attaches_reads_once_per_window_and_logs_one_line(monkeypatch, capsys):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")
    cursor = CatalogCursor(TIGHT)
    lanes = {"OS1": _lane(_invocation(signal(1))), "OS2": _lane(_invocation(signal(-1, target=96, stop=102,
                                                                                  signal_id="sig-2")))}
    lanes_before = dict(lanes)
    for _assembly in range(3):  # preflight, input-ready preflight, cycle
        cv.attach_os_chain_verticals(cursor, _plan(), lanes)
    assert cursor.reads == 1 and lanes == lanes_before
    lines = []
    summary = cv.record_os_chain_verticals(cutoff=CUTOFF, window_id="w-1", emit=lambda e, d: lines.append((e, d)))
    ((event, document),) = lines
    assert event == cv.OS_CHAIN_VERTICAL_RECORD_EVENT and summary == {"built": 2}
    # Nov 25: the lanes' signals sit in one top-level list in numbered parts (one part here); lane summaries stay.
    assert (document["part"], document["parts"]) == (1, 1)
    assert [(entry["lane"], entry["structure"]) for entry in document["signals"]] == [
        ("OS1", "CALL_DEBIT_VERTICAL"), ("OS2", "PUT_DEBIT_VERTICAL")]
    assert "signals" not in document["lanes"]["OS1"] and document["lanes"]["OS1"]["built"] == 1
    assert document["applied"] is False and document["detector_id"] == "DIRECTIONAL_DEBIT_SPREAD"
    assert len(json.dumps(document, default=str)) < 15_000
    assert cv._MEMO["key"] is None  # cleared after the line


def test_setup_invalid_and_blocked_lanes_are_recorded_not_built(monkeypatch):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")
    cursor = CatalogCursor(CALLS)
    lanes = {"OS1": _lane(_invocation(signal(1), setup={"valid": False})), "OS2": _lane(blocked=("X",))}
    cv.attach_os_chain_verticals(cursor, _plan(), lanes)
    assert cv._MEMO["lanes"]["OS1"]["setup_invalid"] == 1 and cv._MEMO["lanes"]["OS1"]["built"] == 0
    assert cv._MEMO["lanes"]["OS2"]["status"] == "LANE_BLOCKED"
    assert cursor.reads == 0  # nothing valid to read


def test_a_failed_read_or_broken_plan_never_raises(monkeypatch):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")

    class Broken:
        def execute(self, *a, **k):
            raise RuntimeError("db down")

    cv.attach_os_chain_verticals(Broken(), _plan(), {"OS1": _lane(_invocation(signal(1)))})
    lane = cv._MEMO["lanes"]["OS1"]
    assert lane["read"]["status"].startswith("READ_FAILED") and lane["built"] == 0
    cv.attach_os_chain_verticals(object(), object(), {"OS1": _lane(_invocation(signal(1)))})
    lines = []
    cv.record_os_chain_verticals(cutoff=CUTOFF, emit=lambda e, d: lines.append((e, d)))
    assert lines[0][1]["lanes"]["_failed"]["status"] == "RECORD_FAILED"  # the broken plan: a status, not an error


def test_a_different_windows_memo_is_not_logged(monkeypatch):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")
    cv.attach_os_chain_verticals(CatalogCursor(CALLS), _plan(), {"OS1": _lane(_invocation(signal(1)))})
    lines = []
    cv.record_os_chain_verticals(cutoff=CUTOFF + timedelta(minutes=5), emit=lambda e, d: lines.append((e, d)))
    assert lines[0][1]["status"] == "NO_ASSEMBLY" and lines[0][1]["built"] == 0


def test_the_catalog_lane_cache_is_reused(monkeypatch):
    """With REALTIME_V3_OS_EXPRESSION_CATALOG=RECORD the pairs are already read: this lane reads nothing."""
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")
    key = ("c-1", CUTOFF.isoformat())
    record._WINDOW.update(key=key, rows={"AAPL": tight(CALLS)}, pairs={("AAPL", "call")}, catalogs={}, ranks={})
    cursor = CatalogCursor(TIGHT)
    cv.attach_os_chain_verticals(cursor, _plan(), {"OS1": _lane(_invocation(signal(1)))})
    assert cursor.reads == 0 and cv._MEMO["lanes"]["OS1"]["built"] == 1


def test_setting_line_only_in_record():
    lines = []
    cv.log_os_chain_vertical_setting(cv.OSChainVerticalMode.OFF, emit=lambda e, d: lines.append(e))
    cv.log_os_chain_vertical_setting(cv.OSChainVerticalMode.RECORD, emit=lambda e, d: lines.append(e))
    assert lines == [cv.OS_CHAIN_VERTICAL_SETTING_EVENT]


def test_window_service_start_checks_the_switch(monkeypatch):
    import importlib

    production = importlib.import_module("scripts.run_advanced_options_v3_production")
    source = importlib.import_module("inspect").getsource(production._docker_service_main)
    assert "prepare_os_chain_vertical()" in source
