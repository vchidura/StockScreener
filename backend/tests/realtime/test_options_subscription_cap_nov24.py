"""Nov 24 incident: REALTIME_V3_OPTIONS_SUBSCRIPTION_CAP.

The provider counts trade and quote subscriptions together per connection and refuses a whole subscribe action that
would cross its limit (probes on Nov 24: 900 accepted, 1,000 refused). 600 contracts x (T + Q) = 1,200 in one action
lost every quote subscription and the gateway blocked the stream. With the cap, quotes for every contract go first as
their own action and trades follow for as many contracts as still fit, shared fairly per underlying, nearest expiries
first. Unset is today's single action, byte for byte."""
import asyncio
import json
import threading
from datetime import date

import pytest

from realtime import advanced_options_acquisition_runtime as runtime
from realtime.advanced_gateway import (
    SUBSCRIPTION_CAP_SWITCH, AdvancedGateway, GatewayConfiguration, GatewayControlError, capped_trade_contracts,
    subscription_cap,
)
from realtime.contracts import (
    AssetClass, MarketChannel, MarketFeed, SubscriptionManifest, SubscriptionMember, UniverseManifest,
)
from tests.realtime.test_advanced_gateway import NOW, SESSION, FakeConnection, _buffer, _status

UNDERLYINGS = ("AAPL", "NVDA", "SPY")
EXPIRIES = ("261124", "261127", "261218", "270115")      # today (0DTE) first


def _symbols(underlyings=UNDERLYINGS, expiries=EXPIRIES):
    return {
        f"O:{name}{expiry}{side}{strike:08d}": name
        for name in underlyings for expiry in expiries for side in "CP" for strike in (100000, 105000)
    }


def _manifest(symbols):
    members = [
        SubscriptionMember(AssetClass.OPTION, symbol, underlying, channel, catalog_version_id=1)
        for symbol, underlying in symbols.items() for channel in (MarketChannel.TRADE, MarketChannel.QUOTE)
    ]
    names = tuple(sorted(set(symbols.values())))
    return SubscriptionManifest(
        version="advanced-fake-v1", session_date=date(2026, 11, 24),
        universe=UniverseManifest("advanced-fake-v1", names, names),
        capability_profile_sha256="a" * 64, allocation_policy_sha256="b" * 64, members=tuple(members))


def _gateway(monkeypatch, cap, connection, symbols=None, feed=MarketFeed.OPTIONS):
    if cap is None:
        monkeypatch.delenv(SUBSCRIPTION_CAP_SWITCH, raising=False)
    else:
        monkeypatch.setenv(SUBSCRIPTION_CAP_SWITCH, str(cap))
    configuration = GatewayConfiguration.options() if feed is MarketFeed.OPTIONS else GatewayConfiguration.stocks()
    return AdvancedGateway(
        configuration, _manifest(symbols or _symbols()), _buffer(), api_key="never-print-this",
        connection_factory=lambda _: connection, utc_clock=lambda: NOW, monotonic_ns=lambda: 100,
        session_id_factory=lambda: SESSION)


def _market(symbol):
    return json.dumps([{"ev": "Q", "sym": symbol, "bp": 1.0, "ap": 1.1, "bs": 1, "as": 1, "t": 1, "q": 1}],
                      separators=(",", ":")).encode("ascii")


def _acks(subscriptions):
    return json.dumps([{"ev": "status", "status": "success", "message": f"subscribed to: {value}"}
                       for value in subscriptions], separators=(",", ":")).encode("ascii")


# ---- the switch and the choice of trade contracts

def test_switch_values():
    assert subscription_cap({}) is None
    for value in ("", "  "):
        assert subscription_cap({SUBSCRIPTION_CAP_SWITCH: value}) is None
    assert subscription_cap({SUBSCRIPTION_CAP_SWITCH: " 900 "}) == 900
    for value in ("0", "-5", "ON", "9e2", "900.0"):
        with pytest.raises(ValueError, match=SUBSCRIPTION_CAP_SWITCH):
            subscription_cap({SUBSCRIPTION_CAP_SWITCH: value})


def test_trade_contracts_are_shared_equally_per_underlying_nearest_expiries_first():
    symbols = _symbols()                                      # 3 underlyings x 16 contracts, 4 per expiry
    kept = capped_trade_contracts(tuple(symbols.items()), 24)
    assert len(kept) == 24 and kept == tuple(sorted(kept))
    for name in UNDERLYINGS:
        mine = [symbol for symbol in kept if symbols[symbol] == name]
        assert len(mine) == 8                                 # an equal share
        assert {symbol[len(f"O:{name}"):][:6] for symbol in mine} == {"261124", "261127"}   # the two nearest expiries
    # today's expiry (0DTE) is always in while the share covers it
    assert all(symbol in kept for symbol in symbols if "261124" in symbol)
    # a remainder goes one each in underlying order
    kept = capped_trade_contracts(tuple(symbols.items()), 14)
    assert [sum(1 for s in kept if symbols[s] == name) for name in UNDERLYINGS] == [5, 5, 4]
    assert capped_trade_contracts(tuple(symbols.items()), 0) == ()
    assert set(capped_trade_contracts(tuple(symbols.items()), 500)) == set(symbols)          # everything fits
    with pytest.raises(ValueError):
        capped_trade_contracts(tuple(symbols.items()), -1)


def test_a_small_underlying_passes_its_unused_share_on():
    symbols = {**_symbols(("SPY",)), **_symbols(("AAPL",), EXPIRIES[:1])}     # SPY 16 contracts, AAPL 4
    kept = capped_trade_contracts(tuple(symbols.items()), 14)
    assert sum(1 for s in kept if symbols[s] == "AAPL") == 4 and sum(1 for s in kept if symbols[s] == "SPY") == 10
    # a symbol that is not an option symbol sorts after the dated ones
    odd = {"O:SPYWEIRD": "SPY", "O:SPY261124C00100000": "SPY"}
    assert capped_trade_contracts(tuple(odd.items()), 1) == ("O:SPY261124C00100000",)


def test_todays_sizes_keep_every_quote_and_twelve_or_thirteen_trades_per_name():
    names = [f"N{chr(65 + index // 5)}{chr(65 + index % 5)}" for index in range(25)]
    symbols = {
        f"O:{name}{expiry}{side}{strike:08d}": name
        for name in names for expiry in EXPIRIES for side in "CP" for strike in (100000, 105000, 110000)
    }                                                         # 25 x 24 = 600 contracts
    gateway = _gateway(pytest.MonkeyPatch(), 900, FakeConnection(()), symbols)
    report = gateway.subscription_cap_report
    assert (report["cap"], report["quotes"], report["trades"], report["subscriptions"]) == (900, 600, 300, 900)
    assert set(report["trades_per_underlying"].values()) == {12} and len(report["trades_per_underlying"]) == 25
    assert len(report["contracts_without_trades"]) == 300 and report["bound_trade_contracts"] == 600
    kept = {value[2:] for value in gateway.subscriptions if value.startswith("T.")}
    assert all(symbol in kept for symbol in symbols if "261124" in symbol)      # every 0DTE contract keeps trades


# ---- the frames on the wire

def test_unset_sends_the_one_subscribe_action_as_before(monkeypatch):
    symbols = _symbols()
    connection = FakeConnection((_status("auth_success"), _status("success"), _market(next(iter(symbols)))))
    gateway = _gateway(monkeypatch, None, connection, symbols)
    assert gateway.subscription_cap_report is None
    asyncio.run(gateway.run_session(maximum_market_messages=1))
    expected = [f"T.{s}" for s in sorted(symbols)] + [f"Q.{s}" for s in sorted(symbols)]
    assert connection.sent == [
        {"action": "auth", "params": "never-print-this"},
        {"action": "subscribe", "params": ",".join(expected)},
    ]
    assert gateway.subscriptions == tuple(expected)


def test_cap_sends_quotes_for_every_contract_first_then_the_capped_trades(monkeypatch, capsys):
    symbols = _symbols()                                      # 48 contracts
    quotes = [f"Q.{s}" for s in sorted(symbols)]
    connection = FakeConnection((_status("auth_success"), _status("success"), _market(next(iter(symbols)))))
    gateway = _gateway(monkeypatch, 72, connection, symbols)
    trades = [value for value in gateway.subscriptions if value.startswith("T.")]
    assert list(gateway.subscriptions) == quotes + trades and len(trades) == 24
    asyncio.run(gateway.run_session(maximum_market_messages=1))
    assert connection.sent == [
        {"action": "auth", "params": "never-print-this"},
        {"action": "subscribe", "params": ",".join(quotes)},          # every quote, its own action, first
        {"action": "subscribe", "params": ",".join(trades)},
    ]
    line = next(text for text in capsys.readouterr().out.splitlines() if text.startswith("OPTIONS_SUBSCRIPTION_CAP "))
    logged = json.loads(line.split(" ", 1)[1])
    assert logged == gateway.subscription_cap_report
    assert logged["trades_per_underlying"] == {"AAPL": 8, "NVDA": 8, "SPY": 8}
    assert sorted(logged["contracts_without_trades"]) == sorted(s for s in symbols if f"T.{s}" not in trades)


def test_cap_checks_acknowledgements_against_what_was_sent(monkeypatch):
    symbols = _symbols()
    first = next(iter(sorted(symbols)))

    def session(frames):
        connection = FakeConnection((_status("auth_success"), _status("success"), *frames, _market(first)))
        gateway = _gateway(monkeypatch, 72, connection, symbols)
        return gateway, lambda: asyncio.run(gateway.run_session(maximum_market_messages=1))

    gateway, run = session(())
    sent = gateway.subscriptions
    _gateway_object, run = session((_acks(sent[:40]), _acks(sent[40:])))
    assert run().accepted_messages == 1                        # every sent subscription acknowledged: fine
    dropped = next(f"T.{s}" for s in sorted(symbols) if f"T.{s}" not in sent)
    _gateway_object, run = session((_acks([dropped]),))        # an acknowledgement for a trade that was NOT sent
    with pytest.raises(GatewayControlError, match="ADVANCED_SUBSCRIPTION_ACK_SCOPE_MISMATCH"):
        run()
    _gateway_object, run = session((_status("error"),))        # the strictness on a refused action is unchanged
    with pytest.raises(GatewayControlError, match="ADVANCED_STREAM_CONTROL_REJECTED:error"):
        run()


def test_cap_below_the_quote_count_or_an_invalid_value_refuses_to_build_the_gateway(monkeypatch):
    with pytest.raises(ValueError, match="below the 48 quote subscriptions"):
        _gateway(monkeypatch, 47, FakeConnection(()))
    gateway = _gateway(monkeypatch, 48, FakeConnection(()))    # quotes only: one action, no trade action
    assert gateway.subscription_cap_report["trades"] == 0 and len(gateway.subscriptions) == 48
    monkeypatch.setenv(SUBSCRIPTION_CAP_SWITCH, "many")
    with pytest.raises(ValueError, match=SUBSCRIPTION_CAP_SWITCH):
        _gateway(monkeypatch, "many", FakeConnection(()))


def test_cap_larger_than_everything_subscribes_everything_quotes_first(monkeypatch):
    symbols = _symbols()
    gateway = _gateway(monkeypatch, 5000, FakeConnection(()), symbols)
    assert gateway.subscription_cap_report["trades"] == 48 and gateway.subscription_cap_report["contracts_without_trades"] == []
    assert list(gateway.subscriptions) == [f"Q.{s}" for s in sorted(symbols)] + [f"T.{s}" for s in sorted(symbols)]


def test_the_stocks_gateway_never_reads_the_switch(monkeypatch):
    from tests.realtime.test_advanced_gateway import _manifest as base_manifest

    monkeypatch.setenv(SUBSCRIPTION_CAP_SWITCH, "nonsense")
    gateway = AdvancedGateway(
        GatewayConfiguration.stocks(), base_manifest(), _buffer(), api_key="never-print-this",
        connection_factory=lambda _: FakeConnection(()), utc_clock=lambda: NOW, monotonic_ns=lambda: 100,
        session_id_factory=lambda: SESSION)
    assert gateway.subscription_cap_report is None


# ---- the acquisition: the cap reaches the status file; unset leaves the status file as it was

def _run_acquisition(monkeypatch, tmp_path, cap):
    from scripts.run_advanced_options_v3_acquisition import _FixtureConnection
    from tests.realtime import test_advanced_options_acquisition_runtime as base

    if cap is None:
        monkeypatch.delenv(SUBSCRIPTION_CAP_SWITCH, raising=False)
    else:
        monkeypatch.setenv(SUBSCRIPTION_CAP_SWITCH, str(cap))
    monkeypatch.setenv("REALTIME_V3_OPTIONS_JOURNAL_GUARD", "OFF")   # the host's free disk is not what is tested
    binding = base._binding()
    base._install_runtime_fakes(monkeypatch, binding)
    status_path = tmp_path / "status.json"
    stop = threading.Event()
    timer = threading.Timer(0.3, stop.set)
    timer.start()
    try:
        result = runtime.run_acquisition(
            binding, provider=base._Provider(), api_key="provider-free", journal_root=tmp_path / "journal",
            status_path=status_path, lock_path=tmp_path / "socket.lock", stop_event=stop,
            connection_factory=lambda _: _FixtureConnection(binding, now=base.NOW), clock=lambda: base.NOW,
            monotonic_ns=lambda: 100, diagnostic=True)
    finally:
        timer.cancel()
    return result, json.loads(status_path.read_text(encoding="utf-8")), sorted(binding.contract_tickers)


def test_acquisition_with_the_cap_streams_and_records_it_in_the_status_file(monkeypatch, tmp_path):
    _result, _status_document, contracts = _run_acquisition(monkeypatch, tmp_path / "probe", None)
    cap = len(contracts) + 1                                  # every quote and one trade
    result, status, _contracts = _run_acquisition(monkeypatch, tmp_path / "cap", cap)
    assert result["last_event_offset"] > 0 and result["state"] == "COMPLETE"
    recorded = status["subscription_cap"]
    assert (recorded["cap"], recorded["quotes"], recorded["trades"]) == (cap, len(contracts), 1)
    assert len(recorded["contracts_without_trades"]) == len(contracts) - 1
    assert result["subscription_cap"] == recorded


def test_acquisition_unset_writes_no_new_status_field(monkeypatch, tmp_path):
    result, status, _contracts = _run_acquisition(monkeypatch, tmp_path, None)
    assert result["last_event_offset"] > 0 and "subscription_cap" not in status and "subscription_cap" not in result


# ---- REALTIME_V3_OPTIONS_SUBSCRIPTION_TRADE_ORDER (the same afternoon: nearest-first kept ~4 % of the prints)

def _todays_shape(names):
    """A name as on Nov 24: 5 contracts expiring today, 4 this Friday, 6 next week, 9 on the Dec 18 monthly = 24."""
    symbols = {}
    for name in names:
        for expiry, count in (("261124", 5), ("261127", 4), ("261204", 6), ("261218", 9)):
            for index in range(count):
                symbols[f"O:{name}{expiry}{'CP'[index % 2]}{100000 + index * 5000:08d}"] = name
    return symbols


def test_trade_order_switch_values():
    from realtime.advanced_gateway import SUBSCRIPTION_TRADE_ORDER_SWITCH, subscription_trade_order

    assert subscription_trade_order({}) == "NEAREST"
    for value in ("", " ", "nearest"):
        assert subscription_trade_order({SUBSCRIPTION_TRADE_ORDER_SWITCH: value}) == "NEAREST"
    assert subscription_trade_order({SUBSCRIPTION_TRADE_ORDER_SWITCH: " farthest_keep_0dte "}) == "FARTHEST_KEEP_0DTE"
    with pytest.raises(ValueError, match=SUBSCRIPTION_TRADE_ORDER_SWITCH):
        subscription_trade_order({SUBSCRIPTION_TRADE_ORDER_SWITCH: "FARTHEST"})


def test_farthest_keep_0dte_keeps_todays_contracts_then_the_farthest_expiries():
    symbols = _todays_shape(("QQQ", "SPY"))
    kept = capped_trade_contracts(tuple(symbols.items()), 24, order="FARTHEST_KEEP_0DTE", session_date=date(2026, 11, 24))
    for name in ("QQQ", "SPY"):
        mine = [symbol for symbol in kept if symbols[symbol] == name]
        by_expiry = {expiry: sum(1 for symbol in mine if expiry in symbol) for expiry in ("261124", "261127", "261204", "261218")}
        assert by_expiry == {"261124": 5, "261127": 0, "261204": 0, "261218": 7}      # 5 0DTE + 7 of the 9 monthlies
        assert len(mine) == 12
    # a larger share takes the rest of the monthly, then the next farthest expiry
    kept = capped_trade_contracts(tuple(symbols.items()), 34, order="FARTHEST_KEEP_0DTE", session_date=date(2026, 11, 24))
    spy = [symbol for symbol in kept if symbols[symbol] == "SPY"]
    assert {expiry: sum(1 for s in spy if expiry in s) for expiry in ("261124", "261127", "261204", "261218")} == {
        "261124": 5, "261127": 0, "261204": 3, "261218": 9}
    # the same share and remainder rule as NEAREST
    nearest = capped_trade_contracts(tuple(symbols.items()), 25)
    farthest = capped_trade_contracts(tuple(symbols.items()), 25, order="FARTHEST_KEEP_0DTE", session_date=date(2026, 11, 24))
    count = lambda kept_, name: sum(1 for symbol in kept_ if symbols[symbol] == name)   # noqa: E731
    assert [count(nearest, n) for n in ("QQQ", "SPY")] == [count(farthest, n) for n in ("QQQ", "SPY")] == [13, 12]
    # a name with more contracts expiring today than its share keeps only today's, in symbol order
    many = {f"O:SPY261124C{100000 + index * 1000:08d}": "SPY" for index in range(20)}
    many.update({f"O:SPY261218C{100000 + index * 1000:08d}": "SPY" for index in range(4)})
    kept = capped_trade_contracts(tuple(many.items()), 12, order="FARTHEST_KEEP_0DTE", session_date=date(2026, 11, 24))
    assert all("261124" in symbol for symbol in kept) and kept == tuple(sorted(s for s in many if "261124" in s))[:12]
    with pytest.raises(ValueError):
        capped_trade_contracts(tuple(symbols.items()), 5, order="FARTHEST_KEEP_0DTE")           # needs the date
    with pytest.raises(ValueError):
        capped_trade_contracts(tuple(symbols.items()), 5, order="RANDOM", session_date=date(2026, 11, 24))


def test_trade_order_unset_or_nearest_sends_the_frames_r174_sent(monkeypatch):
    from realtime.advanced_gateway import SUBSCRIPTION_TRADE_ORDER_SWITCH

    symbols = _todays_shape(("AAPL", "QQQ", "SPY"))
    frames = {}
    for label, value in (("unset", None), ("nearest", "NEAREST"), ("farthest", "FARTHEST_KEEP_0DTE")):
        if value is None:
            monkeypatch.delenv(SUBSCRIPTION_TRADE_ORDER_SWITCH, raising=False)
        else:
            monkeypatch.setenv(SUBSCRIPTION_TRADE_ORDER_SWITCH, value)
        connection = FakeConnection((_status("auth_success"), _status("success"), _market(next(iter(symbols)))))
        gateway = _gateway(monkeypatch, 108, connection, symbols)          # 72 quotes + 36 trades, 12 per name
        asyncio.run(gateway.run_session(maximum_market_messages=1))
        frames[label] = (connection.sent, gateway.subscription_cap_report)
    nearest_trades = sorted(
        f"T.{s}" for name in ("AAPL", "QQQ", "SPY")
        for s in sorted((x for x in symbols if symbols[x] == name), key=lambda x: (x[len(f"O:{name}"):][:6], x))[:12])
    assert frames["unset"][0] == frames["nearest"][0]
    assert frames["unset"][0][2] == {"action": "subscribe", "params": ",".join(nearest_trades)}     # r174's rule
    assert frames["unset"][0][1] == frames["farthest"][0][1]                                         # the quote action is the same
    assert frames["unset"][1]["trade_order"] == "NEAREST" and frames["farthest"][1]["trade_order"] == "FARTHEST_KEEP_0DTE"
    report = frames["farthest"][1]
    assert report["zero_dte_contracts_with_trades"] == [15, 15] and report["trades"] == 36
    assert report["trades_per_underlying"] == {"AAPL": 12, "QQQ": 12, "SPY": 12}
    kept = frames["farthest"][0][2]["params"].split(",")
    assert sum(1 for value in kept if "261218" in value) == 21 and sum(1 for value in kept if "261127" in value) == 0
    assert frames["unset"][1]["zero_dte_contracts_with_trades"] == [15, 15]


def test_an_invalid_trade_order_refuses_to_build_the_gateway_only_when_the_cap_is_set(monkeypatch):
    from realtime.advanced_gateway import SUBSCRIPTION_TRADE_ORDER_SWITCH

    monkeypatch.setenv(SUBSCRIPTION_TRADE_ORDER_SWITCH, "LATEST")
    with pytest.raises(ValueError, match=SUBSCRIPTION_TRADE_ORDER_SWITCH):
        _gateway(monkeypatch, 72, FakeConnection(()))
    assert _gateway(monkeypatch, None, FakeConnection(())).subscription_cap_report is None      # no cap: never read
