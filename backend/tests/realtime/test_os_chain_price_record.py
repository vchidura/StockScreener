"""OS chain price record (G106 section 17, Nov 30 2026): the chain contract an OS signal needs is picked by the
stock-only rule's seeds, handed to the X5 REST cutoff quote step as CHAIN_ONLY, and nothing else changes."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from realtime import advanced_options_os_chain_price as module
from realtime import advanced_options_os_expression_record as catalog
from realtime import options_rest_cutoff_quotes as x5
from realtime.advanced_options_os_expression_catalog import CatalogRow

SESSION = date(2026, 11, 30)
CUTOFF = datetime(2026, 11, 30, 15, 0, 40, tzinfo=timezone.utc)


def _row(strike, *, delta=0.45, dte=10, call_put="C", bid=2.00, ask=2.10, oi=900, volume=800, underlying="MU",
         observed=CUTOFF - timedelta(seconds=90)):
    expiration = SESSION + timedelta(days=dte)
    ticker = f"O:{underlying}{expiration:%y%m%d}{call_put}{int(strike * 1000):08d}"
    return CatalogRow(contract_ticker=ticker, underlying=underlying, call_put=call_put, expiration=expiration,
                      strike=float(strike), bid=bid, ask=ask, quote_at=observed, observed_at=observed,
                      open_interest=oi, day_volume=volume, iv=0.4, delta=delta if call_put == "C" else -delta,
                      spot=100.0)


def test_pick_follows_the_stock_only_seeds():
    rows = [
        _row(100, delta=0.52), _row(102, delta=0.44), _row(104, delta=0.37),
        _row(101, delta=0.45, dte=3),                      # under 5 days
        _row(103, delta=0.45, bid=1.00, ask=1.30),         # spread 26% of mid
        _row(105, delta=0.45, oi=50),                      # below the floor
        _row(106, delta=0.30),                             # delta below 0.35
        _row(107, delta=0.45, bid=0.10, ask=0.11),         # mid below 0.25
        _row(108, delta=0.45, observed=CUTOFF + timedelta(seconds=5)),  # captured after the cutoff
        _row(102, delta=0.45, call_put="P"),
    ]
    pick = module.chain_pick(rows, 1, cutoff=CUTOFF, session_date=SESSION)
    assert pick["long"].strike == 102 and pick["eligible"] == 3
    assert pick["short"].strike == 103                     # the next strike out with a bid, whatever its spread
    assert pick["reasons"] == {"AFTER_CUTOFF": 1, "DELTA": 1, "DTE": 1, "FLOOR": 1, "MID_LOW": 1, "OTHER_TYPE": 1,
                               "SPREAD_WIDE": 1}
    put = module.chain_pick([_row(98, call_put="P"), _row(96, call_put="P", delta=0.36), _row(99, call_put="P",
                                                                                                 delta=0.58)],
                            -1, cutoff=CUTOFF, session_date=SESSION)
    assert put["long"].strike == 98 and put["short"].strike == 96
    assert module.chain_pick([], 1, cutoff=CUTOFF, session_date=SESSION)["long"] is None


def test_a_signal_without_a_streamed_expression_asks_for_both_legs_and_skips_streamed_ones():
    rows = [_row(102, delta=0.44), _row(104, delta=0.37)]
    entry, legs = module.signal_entry(signal_id="s1", underlyer="MU", direction=1, streamed_contract=None, rows=rows,
                                      watched={}, cutoff=CUTOFF, session_date=SESSION)
    assert entry["case"] == "NO_STREAMED_EXPRESSION"
    assert legs == [("L", rows[0].contract_ticker), ("S", rows[1].contract_ticker)]
    entry, legs = module.signal_entry(signal_id="s1", underlyer="MU", direction=1, streamed_contract=None, rows=rows,
                                      watched={rows[1].contract_ticker: object()}, cutoff=CUTOFF, session_date=SESSION)
    assert legs == [("L", rows[0].contract_ticker)] and entry["short"]["streamed"] is True
    entry, legs = module.signal_entry(signal_id="s1", underlyer="MU", direction=-1, streamed_contract=None, rows=rows,
                                      watched={}, cutoff=CUTOFF, session_date=SESSION)
    assert entry["case"] == "NO_CHAIN_CONTRACT" and legs == []


def test_a_signal_with_a_streamed_expression_asks_only_for_the_next_strike_out():
    rows = [_row(102, delta=0.44), _row(104, delta=0.37)]
    watched = {rows[0].contract_ticker: SimpleNamespace(call_put="C", expiration=rows[0].expiration,
                                                        strike=Decimal("102"))}
    entry, legs = module.signal_entry(signal_id="s1", underlyer="MU", direction=1,
                                      streamed_contract=rows[0].contract_ticker, rows=rows, watched=watched,
                                      cutoff=CUTOFF, session_date=SESSION)
    assert entry["case"] == "STREAMED_EXPRESSION" and legs == [("S", rows[1].contract_ticker)]


def _lane(monkeypatch, rows, *, confirmed=None):
    signal = SimpleNamespace(signal_id="s1", underlyer="MU", direction=1, bars=[SimpleNamespace(close=100.0)])
    outcome = SimpleNamespace(signal=SimpleNamespace(signal_id="s1"), confirmed=confirmed is not None,
                              confirmed_contract=confirmed, setup=None)
    plan = SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(cohort_id="c1", session_date=SESSION))

    def fake_read(cursor, key, **kwargs):
        if catalog._WINDOW["key"] != key:
            catalog._WINDOW.update(key=key, rows={}, pairs=set(), catalogs={}, ranks={})
        catalog._WINDOW["rows"]["MU"] = list(rows)
        return {"status": "OK", "ms": 1.0, "row_count": len(rows), "truncated": False}

    monkeypatch.setattr(catalog, "_window_read", fake_read)
    return plan, [(signal, True)], [outcome]


def test_lane_keeps_requests_for_x5_and_writes_one_line_per_window(monkeypatch, capsys):
    rows = [_row(102, delta=0.44), _row(104, delta=0.37)]
    plan, live, outcomes = _lane(monkeypatch, rows)
    vertical = SimpleNamespace(by_ticker={}, spots={"MU": Decimal("100")})
    environ = {module.OS_CHAIN_PRICE_SETTING: "RECORD"}
    assert module.record_os_chain_price(None, plan, "OS1", live, outcomes, vertical, environ={}) is None
    assert capsys.readouterr().err == ""
    document = module.record_os_chain_price(None, plan, "OS1", live, outcomes, vertical, environ=environ)
    module.record_os_chain_price(None, plan, "OS1", live, outcomes, vertical, environ=environ)  # a later assembly
    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith(module.OS_CHAIN_PRICE_RECORD_EVENT)]
    assert len(lines) == 1 and json.loads(lines[0].split(" ", 1)[1])["applied"] is False
    assert document["status"] == "OK" and document["counts"]["requested_legs"] == 2
    assert module.window_requests("c1", CUTOFF) == [("OS:OS1:s1:L", rows[0].contract_ticker),
                                                    ("OS:OS1:s1:S", rows[1].contract_ticker)]
    assert module.window_requests("c1", CUTOFF + timedelta(minutes=5)) == []

    monkeypatch.setenv(module.OS_CHAIN_PRICE_SETTING, "RECORD")
    requests, state = x5.chain_only_requests(plan)
    assert state == {"status": "OK", "requests": 2, "long_legs": 1}
    assert [(request.source, request.legs, request.weight) for request in requests] == [
        ("CHAIN_ONLY", (rows[0].contract_ticker,), 2), ("CHAIN_ONLY", (rows[1].contract_ticker,), 1)]
    chosen = x5.build_promotion_set(requests, bound=(), cap=1)
    assert chosen.contracts == (rows[0].contract_ticker,)        # the long leg first when the cap binds
    monkeypatch.setenv(module.OS_CHAIN_PRICE_SETTING, "OFF")
    assert x5.chain_only_requests(plan) == ((), {"status": "OFF"})


def test_lane_never_raises_and_rejects_other_values(monkeypatch, capsys):
    plan, live, outcomes = _lane(monkeypatch, [])
    monkeypatch.setattr(catalog, "_window_read", lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("x")))
    document = module.record_os_chain_price(None, plan, "OS2", live, outcomes, None,
                                            environ={module.OS_CHAIN_PRICE_SETTING: "RECORD"})
    assert document["status"] == "FAILED"
    invalid = module.record_os_chain_price(None, plan, "OS2", live, outcomes, None,
                                           environ={module.OS_CHAIN_PRICE_SETTING: "ON"})
    assert invalid["status"] == "INVALID_SETTING"
    capsys.readouterr()
    with pytest.raises(ValueError):
        module.mode({module.OS_CHAIN_PRICE_SETTING: "ON"})
