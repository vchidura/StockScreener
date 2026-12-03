"""r205 iso (Dec 3 2026): one ticker whose stock signal input raises no longer ends the P8 window role.

`advanced_options_native_loader._load_os` builds the OS1 / OS2 stock signals per Options name. A ValueError for one name
(e.g. `_atr14`: fewer than 15 eligible daily bars after the detector's own quality filters, or one stored bar that
`_equity_bar` refuses) left the loader, the window's native input assembly and the role (P8_ROLE_FAILED, restart, the
same bars again: every window of the day). Now that name is left out of the lane for the window (line, fault, the lane
evidence names it); above the systemic limit, or with REALTIME_V3_REFERENCE_SET_ASIDE=OFF, the first error raises.
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime import advanced_options_native_loader as loader
from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs
from realtime.advanced_options_reference_set_aside import REFERENCE_SET_ASIDE_SETTING
from realtime.preflight import DetectorFamily

UTC = timezone.utc
SESSION = date(2026, 12, 2)
CUTOFF = datetime(2026, 12, 2, 15, 0, tzinfo=UTC)
NAMES = ("AAPL", "AMD", "AMZN", "APP", "AVGO", "BAC", "COIN", "CRM", "DELL", "GOOGL", "IWM", "LLY", "META", "MSFT",
         "MSTR", "MU", "NFLX", "NOW", "NVDA", "PLTR", "QQQ", "SNOW", "SPY", "TSLA", "WMT")


@pytest.fixture(autouse=True)
def _switch(monkeypatch):
    monkeypatch.delenv(REFERENCE_SET_ASIDE_SETTING, raising=False)


def _bar_id(name):
    return uuid5(NAMESPACE_URL, f"r205-iso-bar:{name}")


class _Cursor:
    def __init__(self, names):
        self.names = names

    def execute(self, *_args):
        pass

    def fetchone(self):
        return {"known_by": CUTOFF}

    def fetchall(self):
        return [{"bar_revision_id": str(_bar_id(name)), "ticker": name, "created_at": CUTOFF - timedelta(minutes=1)}
                for name in self.names]


def _inputs(names):
    plan = SimpleNamespace(
        equity_input_receipt_id=uuid5(NAMESPACE_URL, "r205-iso-receipt"),
        equity_input_receipt=SimpleNamespace(cutoff=CUTOFF),
        cutoff=CUTOFF + timedelta(seconds=20),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(
            security_ids=tuple((name, uuid5(NAMESPACE_URL, f"r205-iso-security:{name}")) for name in names))),
        control_plane=SimpleNamespace(session_date=SESSION, universe=SimpleNamespace(option_underlyings=names)),
    )
    context = SimpleNamespace(
        lane=DetectorFamily.OS1, reason_codes=(), membership_sha256="c" * 64,
        members=tuple(SimpleNamespace(bar_revision_id=_bar_id(name), observed_at=CUTOFF) for name in names))
    return plan, context


@pytest.fixture
def lane(monkeypatch):
    """The loader with fake bars and signals; `bad_bar` / `bad_signal` = names whose step raises ValueError."""
    state = SimpleNamespace(bad_bar=set(), bad_signal=set(), detected=[])

    def equity_bar(row):
        if row["ticker"] in state.bad_bar:
            raise ValueError(f"equity bar revision is invalid ({row['ticker']})")
        return SimpleNamespace(ticker=row["ticker"])

    def detect(*, underlyer, bars, **_kwargs):
        state.detected.append(underlyer)
        if underlyer in state.bad_signal:
            raise ValueError("canonical stock signal requires 15 completed daily bars")
        return (SimpleNamespace(detector_id="OS1", underlyer=underlyer, direction=1,
                                signal_id=uuid5(NAMESPACE_URL, f"r205-iso-signal:{underlyer}")),)

    monkeypatch.setattr(loader, "_equity_bar", equity_bar)
    monkeypatch.setattr(loader, "detect_canonical_stock_signals", detect)

    def run(names=("BAC", "SPY", "WMT")):
        plan, context = _inputs(names)
        evidence = []
        bars_out = {}
        state.detected.clear()
        inputs, identity = loader._load_os(
            _Cursor(names), plan, detector=DetectorFamily.OS1, contexts=(context,),
            o1_inputs=AdvancedOptionsLaneInputs(), evidence=evidence, bars_out=bars_out)
        return inputs, identity, evidence, bars_out

    state.run = run
    return state


def _lines(text, prefix):
    return [json.loads(line[len(prefix) + 1:]) for line in text.splitlines() if line.startswith(prefix + " ")]


def test_a_clean_window_is_identical_on_and_off(lane, monkeypatch, capsys):
    on = lane.run()
    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    off = lane.run()
    assert on[0] == off[0] and on[1] == off[1] and on[2] == off[2]
    assert [signal.underlyer for signal in on[3]["signals"]] == ["BAC", "SPY", "WMT"]
    out = capsys.readouterr()
    assert "OPTIONS_ITEM_SET_ASIDE" not in out.out and "FAULT" not in out.err


def test_one_name_whose_signal_raises_is_left_out_of_the_lane(lane, capsys):
    clean = lane.run()
    lane.bad_signal.add("BAC")
    inputs, identity, evidence, bars_out = lane.run()
    assert inputs.blocked_reason_codes == () and identity == clean[1]
    assert [signal.underlyer for signal in bars_out["signals"]] == ["SPY", "WMT"]
    assert evidence != clean[2]  # the lane evidence names the name left out (and only then differs)
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_ITEM_SET_ASIDE")
    assert line["lane"] == "OS1" and line["ticker"] == "BAC" and line["reason_code"] == "OS_STOCK_SIGNAL_INPUT_INVALID"
    assert line["error"] == "canonical stock signal requires 15 completed daily bars"
    faults = [json.loads(row[len("FAULT "):]) for row in out.err.splitlines() if row.startswith("FAULT ")]
    assert [(fault["kind"], fault["context"]["ticker"]) for fault in faults] == [("ITEM_REJECTED", "BAC")]
    lane.bad_signal.clear()  # the next window takes it again
    assert lane.run()[2] == clean[2]


def test_one_bad_stored_bar_sets_its_name_aside(lane, capsys):
    lane.bad_bar.add("SPY")
    inputs, _identity, _evidence, bars_out = lane.run()
    assert "SPY" not in lane.detected and "SPY" not in bars_out["by_ticker"]
    assert [signal.underlyer for signal in bars_out["signals"]] == ["BAC", "WMT"]
    assert _lines(capsys.readouterr().out, "OPTIONS_ITEM_SET_ASIDE")[0]["ticker"] == "SPY"


def test_kill_switch_raises_as_before(lane, monkeypatch):
    lane.bad_signal.add("BAC")
    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    with pytest.raises(ValueError, match="15 completed daily bars"):
        lane.run()
    lane.bad_signal.clear()
    lane.bad_bar.add("WMT")
    with pytest.raises(ValueError, match=r"equity bar revision is invalid \(WMT\)"):
        lane.run()


def test_systemic_raises_the_first_error(lane, capsys):
    lane.bad_signal.update(NAMES[:5])
    inputs, _identity, _evidence, bars_out = lane.run(NAMES)
    assert len(bars_out["signals"]) == 20 and inputs.blocked_reason_codes == ()
    lane.bad_signal.add(NAMES[5])  # 6 of 25 (> 25 // 5): not one ticker's data
    with pytest.raises(ValueError, match="15 completed daily bars"):
        lane.run(NAMES)
    assert len(_lines(capsys.readouterr().out, "OPTIONS_ITEM_SET_ASIDE")) == 5  # only the first pass's names
