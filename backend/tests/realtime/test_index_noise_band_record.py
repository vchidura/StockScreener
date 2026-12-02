"""Index noise band record line (G106 section 17, Nov 30 2026): the rule equals the lab's CHECK30 form; the hook is
OFF by default, never raises and writes one line under RECORD."""
from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from realtime import advanced_options_index_noise_band as module

SESSION = date(2026, 11, 25)
OPENING = datetime(2026, 11, 25, 14, 30, tzinfo=timezone.utc)


def _session(day: date, opened: float, closes: list[float], *, final=True, mode="LIVE_OBSERVED"):
    start = datetime(day.year, day.month, day.day, 14, 30, tzinfo=timezone.utc)
    return [{"bar_start": start + timedelta(minutes=5 * slot), "open_price": opened if slot == 0 else close,
             "close_price": close, "is_final": final, "availability_mode": mode, "session_date": day}
            for slot, close in enumerate(closes)]


def _flat_history(move: float = 0.002, sessions: int = 14) -> list[dict]:
    rows, day = [], date(2026, 11, 2)
    for _ in range(sessions):
        rows += _session(day, 100.0, [100.0 * (1 + move)] * 78)
        day += timedelta(days=1)
    return rows


def test_sigma_needs_fourteen_full_sessions_and_skips_half_days():
    rows = _flat_history(sessions=13) + _session(date(2026, 11, 20), 100.0, [101.0] * 40)
    history = module.history_from_rows(rows, SESSION)
    assert history["full_sessions"] == 13 and history["sigma"] is None
    assert history["prior_close"] == 101.0 and history["last_session"] == date(2026, 11, 20)  # a half day still closes
    history = module.history_from_rows(_flat_history(), SESSION)
    assert history["full_sessions"] == 14
    assert history["sigma"] == pytest.approx([0.002] * 78)


def test_signal_is_the_first_half_hour_close_beyond_the_band():
    sigma = [0.002] * 78
    closes = {slot: 100.1 for slot in range(30)}
    closes[4] = 101.0          # 09:55: not a check time
    assert module.band_signal(100.0, 99.5, closes, sigma) is None
    closes[11] = 100.21        # 10:30, above max(open, prior close) x 1.002 = 100.2
    closes[17] = 99.0
    found = module.band_signal(100.0, 99.5, closes, sigma)
    assert found["slot"] == 11 and found["side"] == 1 and found["upper"] == pytest.approx(100.2)
    short = module.band_signal(100.0, 99.5, {5: 99.3}, sigma)  # below min(open, prior close) x 0.998 = 99.301
    assert short["side"] == -1 and short["slot"] == 5


def test_no_signal_in_the_last_half_hour():
    sigma = [0.002] * 78
    assert module.band_signal(100.0, 100.0, {71: 101.0}, sigma)["slot"] == 71   # 15:30 is the last check
    assert module.band_signal(100.0, 100.0, {77: 101.0}, sigma) is None


def test_rule_matches_the_lab_script():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
    lab = pytest.importorskip("index_noise_band_study")
    import random

    random.seed(7)
    sessions, rows, day, prior = [], [], date(2026, 9, 1), None
    for _ in range(40):
        price, bars = 100.0 + random.uniform(-1, 1), []
        opened = price
        for _slot in range(78):
            start = price
            price *= 1 + random.gauss(0, 0.0012)
            bars.append((start, max(start, price), min(start, price), price, 1000.0))
        sessions.append((str(day), prior, bars))
        rows.append((day, opened, [bar[3] for bar in bars]))
        prior = bars[-1][3]
        day += timedelta(days=1)
    expected = {row["day"]: (row["slot"], row["side"]) for row in lab.study(sessions, 6, False)}
    history, got, prior = [], {}, None
    for day, opened, closes in rows:
        sigma = module.sigma_by_slot(history)
        if sigma is not None and prior:
            found = module.band_signal(opened, prior, dict(enumerate(closes)), sigma)
            if found:
                got[str(day)] = (found["slot"], found["side"])
        history.append([abs(close / opened - 1) for close in closes])
        prior = closes[-1]
    assert got == expected and len(got) > 5


def _contract(ticker, strike, call_put="C", expiration=SESSION, underlying="QQQ"):
    return SimpleNamespace(contract_ticker=ticker, strike=Decimal(str(strike)), call_put=call_put,
                           expiration=expiration, underlying=underlying)


def test_name_entry_lists_the_nearest_same_day_contract_with_its_mark():
    history = module.history_from_rows(_flat_history(), SESSION)
    closes = [100.1] * 12
    closes[11] = 100.6
    today = _session(SESSION, 100.0, closes)
    contracts = (_contract("O:QQQ261125C00100000", 100), _contract("O:QQQ261125C00101000", 101),
                 _contract("O:QQQ261125P00100000", 100, "P"), _contract("O:QQQ261127C00101000", 101,
                                                                          expiration=date(2026, 11, 27)),
                 _contract("O:SPY261125C00101000", 101, underlying="SPY"))
    mark = SimpleNamespace(bid=Decimal("0.40"), ask=Decimal("0.42"), mark=Decimal("0.41"),
                           market_time=OPENING + timedelta(hours=1))
    entry = module.name_entry("QQQ", history=history, today=today, opening=OPENING, session_date=SESSION,
                              contracts=contracts,
                              marked=lambda ticker: mark if ticker == "O:QQQ261125C00101000" else None)
    assert entry["status"] == "OK" and entry["signal"]["slot"] == 11 and entry["signal"]["new"] is True
    assert entry["same_day_watched"] == 2
    assert [item["contract"] for item in entry["options"]] == ["O:QQQ261125C00101000", "O:QQQ261125C00100000"]
    assert entry["options"][0]["ask"] == "0.42" and entry["options"][1]["marked"] is False


def test_name_entry_statuses():
    assert module.name_entry("QQQ", history=None, today=(), opening=OPENING, session_date=SESSION, contracts=(),
                             marked=lambda ticker: None) == {"status": "NO_HISTORY"}
    short = module.history_from_rows(_flat_history(sessions=5), SESSION)
    assert module.name_entry("QQQ", history=short, today=(), opening=OPENING, session_date=SESSION, contracts=(),
                             marked=lambda ticker: None)["status"] == "HISTORY_SHORT"
    full = module.history_from_rows(_flat_history(), SESSION)
    late = _session(SESSION, 100.0, [100.0] * 3)[1:]
    assert module.name_entry("QQQ", history=full, today=late, opening=OPENING, session_date=SESSION, contracts=(),
                             marked=lambda ticker: None)["status"] == "NO_OPENING_BAR"


class _Broken:
    def execute(self, *args, **kwargs):
        raise RuntimeError("no database")


def test_hook_is_off_by_default_and_never_raises(capsys):
    assert module.record_index_noise_band(_Broken(), None, {}, None, lambda ticker: None, environ={}) is None
    assert capsys.readouterr().err == ""
    document = module.record_index_noise_band(_Broken(), None, {}, None, lambda ticker: None,
                                              environ={module.INDEX_NOISE_BAND_SETTING: "record"})
    assert document["status"] == "FAILED" and document["applied"] is False
    line = capsys.readouterr().err.strip()
    assert line.startswith(module.INDEX_NOISE_BAND_RECORD_EVENT + " ")
    assert json.loads(line.split(" ", 1)[1])["policy_sha256"] == module.POLICY_SHA256
    invalid = module.record_index_noise_band(_Broken(), None, {}, None, lambda ticker: None,
                                             environ={module.INDEX_NOISE_BAND_SETTING: "ON"})
    assert invalid["status"] == "INVALID_SETTING"


class _FailsOnInstruments:
    def __init__(self):
        self.statements = []

    def execute(self, statement, *args, **kwargs):
        self.statements.append(statement)
        if "rt.instruments" in statement:
            raise RuntimeError("statement failed")


def test_a_failed_statement_is_rolled_back_to_the_line_savepoint(capsys):
    cursor = _FailsOnInstruments()
    plan = SimpleNamespace(
        cutoff=OPENING + timedelta(minutes=36), control_plane=SimpleNamespace(session_date=SESSION),
        equity_input_receipt=SimpleNamespace(cutoff=OPENING + timedelta(minutes=35)),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(security_ids={"QQQ": "a", "SPY": "b"})))
    document = module.record_index_noise_band(cursor, plan, {}, None, lambda ticker: None,
                                              environ={module.INDEX_NOISE_BAND_SETTING: "RECORD"})
    capsys.readouterr()
    assert document["status"] == "FAILED" and "savepoint" not in document
    assert cursor.statements[0] == "SAVEPOINT index_noise_band_line"
    assert cursor.statements[-2:] == ["ROLLBACK TO SAVEPOINT index_noise_band_line",
                                      "RELEASE SAVEPOINT index_noise_band_line"]


def test_mode_values():
    assert module.mode({}) == "OFF" and module.mode({module.INDEX_NOISE_BAND_SETTING: " Record "}) == "RECORD"
    with pytest.raises(ValueError):
        module.mode({module.INDEX_NOISE_BAND_SETTING: "ON"})
