"""G106 OP11 (Nov 20): REALTIME_V3_BREADTH_STALE_DAY_VOLUME on the chain capture (OFF / RECORD / ON).

The provider keeps a contract's previous-session `day` block until a trade of the new session resets it. A row whose
`day.last_updated` is on a New York date before the capture's session date is STALE: RECORD counts it, ON stores its day
volume as 0. OFF changes nothing (no second pass, no line)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from realtime import advanced_options_breadth as breadth
from realtime import options_breadth_stale_day_volume as stale_module
from realtime.options_breadth_stale_day_volume import (
    STALE_DAY_VOLUME_POLICY_SHA256,
    STALE_DAY_VOLUME_RECORD_EVENT,
    STALE_DAY_VOLUME_SETTING,
    StaleDayVolume,
    StaleDayVolumeMode,
    stale_day_volume_mode,
)
from test_options_breadth import NOW, SESSION, UTC, _contract, _fetch, _Response, _Transport

# Pinned Nov 20: the rule's policy document and so the hash every line names.
POLICY_SHA256 = "12b0d559aaaf62bb9b6e5ac2e516d3627dfec38e67c01c58f80659c8e0caba78"

YESTERDAY_CLOSE = datetime(2026, 11, 6, 21, 15, tzinfo=UTC)  # Friday's last update (SESSION is Monday Nov 9)
LATE_EVENING_UTC = datetime(2026, 11, 9, 3, 0, tzinfo=UTC)  # Nov 8 22:00 New York: still before the session date
TODAY = datetime(2026, 11, 9, 14, 35, tzinfo=UTC)


def _ns(at: datetime) -> int:
    return int(at.timestamp()) * 1_000_000_000


def _row(ticker, *, updated=None, volume=120, oi=40, traded_at=TODAY, kind="call", strike=735.0):
    contract = _contract(ticker, kind=kind, strike=strike, volume=volume, oi=oi, trade=traded_at is not None)
    if updated is not None:
        contract["day"]["last_updated"] = _ns(updated)
    if traded_at is not None:
        contract["last_trade"]["sip_timestamp"] = _ns(traded_at)
    return contract


PAGE = {"results": [
    _row("O:SPY251120C00735000", updated=YESTERDAY_CLOSE, volume=3000, oi=600, traded_at=YESTERDAY_CLOSE),  # stale, unusual
    _row("O:SPY251120C00740000", updated=LATE_EVENING_UTC, volume=900, oi=200, traded_at=YESTERDAY_CLOSE),  # stale
    _row("O:SPY251120C00745000", updated=TODAY, volume=120, oi=40, traded_at=TODAY),  # traded today
    _row("O:SPY251120P00700000", updated=TODAY, volume=7, oi=300, traded_at=YESTERDAY_CLOSE, kind="put",
         strike=700.0),  # day block reset by a trade that did not move the last sale
    _row("O:SPY251120P00705000", volume=None, traded_at=None, kind="put", strike=705.0),  # no day block
    _row("O:SPY251120P00710000", updated=YESTERDAY_CLOSE, volume=0, oi=10, traded_at=YESTERDAY_CLOSE, kind="put",
         strike=710.0),  # both before, no volume
]}
STALE = ("O:SPY251120C00735000", "O:SPY251120C00740000")


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(STALE_DAY_VOLUME_SETTING, raising=False)


def _lines(text):
    return [json.loads(line.split(" ", 1)[1]) for line in text.splitlines()
            if line.startswith(STALE_DAY_VOLUME_RECORD_EVENT + " ")]


def _capture(monkeypatch, mode=None, pages=(PAGE,)):
    if mode is None:
        monkeypatch.delenv(STALE_DAY_VOLUME_SETTING, raising=False)
    else:
        monkeypatch.setenv(STALE_DAY_VOLUME_SETTING, mode)
    result, _tokens, _finished = _fetch(_Transport([_Response(page) for page in pages]))
    return result


# --- switch, start, policy -------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert stale_day_volume_mode({}) is StaleDayVolumeMode.OFF
    assert stale_day_volume_mode({STALE_DAY_VOLUME_SETTING: " "}) is StaleDayVolumeMode.OFF
    assert stale_day_volume_mode({STALE_DAY_VOLUME_SETTING: "record"}) is StaleDayVolumeMode.RECORD
    assert stale_day_volume_mode({STALE_DAY_VOLUME_SETTING: " On "}) is StaleDayVolumeMode.ON
    for bad in ("YES", "1", "TRUE", "ZERO"):
        with pytest.raises(ValueError, match=STALE_DAY_VOLUME_SETTING):
            stale_day_volume_mode({STALE_DAY_VOLUME_SETTING: bad})


def test_the_scheduler_checks_the_switch_at_start(monkeypatch):
    source = (Path(breadth.__file__).parents[1] / "scripts" / "run_advanced_options_v3_scheduler.py").read_text(
        encoding="utf-8")
    block = source[source.index("def parse_args"):source.index("    return args\n", source.index("def parse_args"))]
    assert "from realtime.options_breadth_stale_day_volume import stale_day_volume_mode" in block
    assert "stale_day_volume_mode()" in block
    monkeypatch.setenv(STALE_DAY_VOLUME_SETTING, "YES")
    with pytest.raises(ValueError, match=STALE_DAY_VOLUME_SETTING):  # a capture with one never runs either
        _fetch(_Transport([_Response(PAGE)]))


def test_policy_hash_is_pinned():
    assert stale_module.STALE_DAY_VOLUME_POLICY_DOCUMENT["version"] == "breadth_stale_day_volume_v1"
    assert STALE_DAY_VOLUME_POLICY_SHA256 == POLICY_SHA256


# --- OFF ---------------------------------------------------------------------------------------------------------------------

def test_off_is_the_capture_as_before(monkeypatch, capsys):
    called = []
    monkeypatch.setattr(StaleDayVolume, "apply", lambda self, document, rows: called.append(1) or rows)
    unset = _capture(monkeypatch)
    off = _capture(monkeypatch, "OFF")
    assert off == unset and called == [] and _lines(capsys.readouterr().err) == []
    volumes = {row.contract_ticker: row.day_volume for row in unset.rows}
    assert volumes[STALE[0]] == 3000 and volumes[STALE[1]] == 900  # yesterday's volume, as stored today


# --- RECORD ------------------------------------------------------------------------------------------------------------------

def test_record_stores_the_rows_as_parsed_and_counts_the_stale_ones(monkeypatch, capsys):
    off = _capture(monkeypatch)
    capsys.readouterr()
    record = _capture(monkeypatch, "RECORD")
    assert record == off
    (line,) = _lines(capsys.readouterr().err)
    assert (line["contract"], line["mode"], line["applied"], line["capture_status"]) == (
        "breadth-stale-day-volume-record-v1", "RECORD", False, "COMPLETE")
    assert line["policy_sha256"] == STALE_DAY_VOLUME_POLICY_SHA256 and line["session_date"] == SESSION.isoformat()
    assert (line["rows"], line["rows_seen"], line["stale_rows"]) == (6, 6, 2)
    assert line["stale_volume"] == 3900 and line["day_volume_total"] == 3000 + 900 + 120 + 7
    assert line["stale_volume_share"] == round(3900 / 4027, 4)
    assert line["stale_unusual"] == 1  # 3000 >= 3 x 600 and OI >= 500; 900 vs OI 200 is below the OI floor
    assert line["missing_last_updated"] == 1 and line["reset_without_last_sale"] == 1
    assert line["both_before_zero_volume"] == 1 and line["errors"] == 0
    assert [row["contract"] for row in line["largest_stale"]] == list(STALE)
    assert line["largest_stale"][1]["day_last_updated"] == LATE_EVENING_UTC.isoformat()  # New York date, not UTC


# --- ON ----------------------------------------------------------------------------------------------------------------------

def test_on_stores_stale_day_volume_as_zero_and_nothing_else(monkeypatch, capsys):
    off = {row.contract_ticker: row for row in _capture(monkeypatch).rows}
    capsys.readouterr()
    on = _capture(monkeypatch, "ON")
    (line,) = _lines(capsys.readouterr().err)
    assert line["applied"] is True and line["stale_rows"] == 2 and line["stale_volume"] == 3900
    for row in on.rows:
        before = off[row.contract_ticker]
        if row.contract_ticker in STALE:
            assert row.day_volume == 0 and before.day_volume > 0
            assert row.open_interest == before.open_interest and row.last_trade_at == before.last_trade_at
            assert row.bid == before.bid and row.delta == before.delta
        else:
            assert row == before


def test_pages_and_partial_captures_log_once_with_their_state(monkeypatch, capsys):
    first = {"results": PAGE["results"][:3], "next_url": "https://api.massive.com/v3/snapshot/options/SPY?cursor=2"}
    second = {"results": PAGE["results"][3:]}
    result = _capture(monkeypatch, "RECORD", pages=(first, second))
    (line,) = _lines(capsys.readouterr().err)
    assert result.state == "COMPLETE" and line["rows"] == 6 and line["stale_rows"] == 2
    monkeypatch.setenv(STALE_DAY_VOLUME_SETTING, "RECORD")
    partial, _tokens, _finished = _fetch(_Transport([_Response(first), _Response(second)]), maximum_pages=1)
    (line,) = _lines(capsys.readouterr().err)
    assert partial.state == "PARTIAL" and line["capture_status"] == "PARTIAL" and line["rows"] == 3


def test_a_failed_capture_logs_and_still_raises(monkeypatch, capsys):
    class _Failing:
        http_status, response_bytes = None, 0

        def get(self, url, params):
            raise ConnectionError("down")

    monkeypatch.setenv(STALE_DAY_VOLUME_SETTING, "RECORD")
    with pytest.raises(ConnectionError):
        _fetch(_Failing())
    (line,) = _lines(capsys.readouterr().err)
    assert line["capture_status"] == "RAISED:ConnectionError" and line["rows"] == 0


def test_the_pass_never_fails_a_capture():
    gate = StaleDayVolume(StaleDayVolumeMode.ON, "SPY", SESSION)
    rows, _skipped = breadth.parse_breadth_page(PAGE, underlying="SPY")
    assert gate.apply({"results": 5}, rows) == rows and gate.errors == 1  # unreadable: rows as parsed
    assert gate.document(status="COMPLETE", rows=0)["errors"] == 1
