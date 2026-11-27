"""G106 AL10 phase 1 (Nov 17): the Options watched-set rotation lane, retired in switch batch 2 (Nov 27 2026).

`REALTIME_V3_OPTIONS_SLOT_ROTATION` (options-scheduler, RECORD only) is no longer read: the scheduler starts no rotation
recorder whatever the key says, and the cycle result has no `slot_rotation` key. What other lanes import from the module
stays and is tested here: the row evaluation (U-SCAN), the capture-state read (U-SCAN / V-SKEW / V-CRUSH) and the
bounded log line (broad scan, REST trade pass, signal route)."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from realtime import advanced_options_slot_rotation as rotation
from realtime.contracts import canonical_sha256

UTC = timezone.utc
SESSION = date(2026, 11, 17)
OPEN = datetime(2026, 11, 17, 14, 30, tzinfo=UTC)
OLD_KEY = "REALTIME_V3_OPTIONS_SLOT_ROTATION"
# Pinned at the first build (image r134 candidate): U-SCAN prints `POLICY["tradable"]`, so the policy must not move.
PINNED_POLICY_SHA256 = "0b3d9302b00d27ee4eb8cfdf56bf27dc8790333d58a0736f55f22f8b9148988e"


def cutoff(index):
    return OPEN + timedelta(minutes=5 * index)


# ---- the retired lane ---------------------------------------------------------------------------------------------------

def test_only_the_imported_helpers_are_left():
    for name in ("SLOT_ROTATION_SETTING", "SlotRotationMode", "slot_rotation_mode", "parse_slot_rotation_mode",
                 "SlotRotationRecorder", "start_slot_rotation", "decide_window", "RotationState", "read_window_cursor",
                 "POLICY_SHA256"):
        assert not hasattr(rotation, name), name
    for name in ("CAPTURES_SQL", "LINE_BYTE_LIMIT", "POLICY", "ROW_COLUMNS", "WINDOW_SECONDS", "evaluate_row",
                 "render_line", "_print_line"):
        assert hasattr(rotation, name), name


@pytest.mark.parametrize("old", [None, "OFF", "RECORD", "ON", "junk"])
def test_the_scheduler_ignores_the_retired_key(monkeypatch, capsys, old):
    from test_advanced_options_levels import _service

    if old is None:
        monkeypatch.delenv(OLD_KEY, raising=False)
    else:
        monkeypatch.setenv(OLD_KEY, old)
    calls = _service(monkeypatch, None)
    assert "slot_rotation" not in calls[0]
    assert "OPTIONS_SLOT_ROTATION" not in capsys.readouterr().err


def test_the_policy_is_unchanged():
    assert canonical_sha256(rotation.POLICY) == PINNED_POLICY_SHA256
    assert canonical_sha256(json.loads(json.dumps(rotation.POLICY))) == PINNED_POLICY_SHA256
    assert rotation.POLICY["applied"] is False and rotation.WINDOW_SECONDS == 300


# ---- row evaluation (U-SCAN's) ------------------------------------------------------------------------------------------

def raw_row(ticker="O:SPY261127C00100000", *, observed=None, **overrides):
    observed = observed or cutoff(40) + timedelta(seconds=70)
    values = {
        "contract_ticker": ticker, "underlying": "SPY", "contract_type": "call",
        "expiration_date": date(2026, 11, 27), "strike_price": Decimal("100"), "day_volume": 1000,
        "open_interest": 500, "last_trade_price": Decimal("1.04"), "last_trade_at": observed - timedelta(seconds=3),
        "bid": Decimal("1.00"), "ask": Decimal("1.04"), "quote_at": observed - timedelta(seconds=5),
        "implied_volatility": 0.31, "delta": 0.45, "local_iv": 0.32, "local_delta": 0.5, "spot": Decimal("100.1"),
        "underlying_price": Decimal("100.0"), "observed_at": observed,
    }
    values.update(overrides)
    return values


def test_a_tradable_row_and_its_five_minute_activity():
    previous_observed = cutoff(39) + timedelta(seconds=70)
    prior = (400, 0.90, 0.30, 100.0, previous_observed.timestamp(), cutoff(39))
    evaluated = rotation.evaluate_row(raw_row(), prior, session_date=SESSION, session_open=OPEN,
                                      equity_cutoff=cutoff(40))
    assert evaluated["tradable"] and evaluated["reasons"] == []
    assert evaluated["delta"] == 0.5 and evaluated["iv"] == 0.32 and evaluated["spot"] == 100.1  # ours first
    assert evaluated["dte"] == 10 and evaluated["mid"] == pytest.approx(1.02)
    assert evaluated["dvol"] == 600
    assert evaluated["dprem"] == pytest.approx(600 * 1.02 * 100)
    intervals = (previous_observed - OPEN).total_seconds() / 300
    assert evaluated["burst"] == pytest.approx(600 / (400 / intervals))
    assert evaluated["div"] == pytest.approx(2.0)
    assert evaluated["pvd"] == pytest.approx(((1.02 - 0.90) - 0.5 * 0.1) / 0.90)
    assert evaluated["side"] == "DEMAND" and evaluated["dir"] == 1
    assert evaluated["last"] == "AT_ASK"


def test_put_demand_points_down_and_unclear_has_no_direction():
    previous_observed = cutoff(39) + timedelta(seconds=70)
    prior = (400, 0.90, 0.30, 100.0, previous_observed.timestamp(), cutoff(39))
    put = rotation.evaluate_row(
        raw_row("O:SPY261127P00100000", contract_type="put", local_delta=-0.5, spot=Decimal("99.9")), prior,
        session_date=SESSION, session_open=OPEN, equity_cutoff=cutoff(40))
    assert put["side"] == "DEMAND" and put["dir"] == -1
    unclear = rotation.evaluate_row(raw_row(local_iv=0.29), prior, session_date=SESSION, session_open=OPEN,
                                    equity_cutoff=cutoff(40))
    assert unclear["side"] == "UNCLEAR" and unclear["dir"] == 0


def test_values_from_an_older_window_give_no_five_minute_activity():
    older = cutoff(38) + timedelta(seconds=70)
    evaluated = rotation.evaluate_row(raw_row(), (400, 0.9, 0.3, 100.0, older.timestamp(), cutoff(38)),
                                      session_date=SESSION, session_open=OPEN, equity_cutoff=cutoff(40))
    assert "dvol" not in evaluated
    assert "dvol" not in rotation.evaluate_row(raw_row(), None, session_date=SESSION, session_open=OPEN,
                                               equity_cutoff=cutoff(40))


@pytest.mark.parametrize("overrides, reason", [
    ({"expiration_date": date(2026, 11, 17)}, "DTE"),
    ({"expiration_date": date(2027, 1, 30)}, "DTE"),
    ({"local_delta": 0.2}, "DELTA"),
    ({"local_delta": None, "delta": 0.75}, "DELTA"),
    ({"open_interest": 99}, "OI"),
    ({"open_interest": None}, "OI"),
    ({"day_volume": 499}, "VOLUME"),
    ({"bid": Decimal("0")}, "NO_BID"),
    ({"bid": Decimal("0.80"), "ask": Decimal("1.00")}, "SPREAD"),
    ({"bid": Decimal("0.20"), "ask": Decimal("0.21")}, "MID"),
    ({"quote_at": None}, "QUOTE_AGE"),
])
def test_each_tradable_filter_names_its_reason(overrides, reason):
    observed = cutoff(40) + timedelta(seconds=70)
    evaluated = rotation.evaluate_row(raw_row(observed=observed, **overrides), None, session_date=SESSION,
                                      session_open=OPEN, equity_cutoff=cutoff(40))
    assert reason in evaluated["reasons"] and not evaluated["tradable"]


def test_a_stale_quote_is_not_tradable():
    observed = cutoff(40) + timedelta(seconds=70)
    evaluated = rotation.evaluate_row(raw_row(observed=observed, quote_at=observed - timedelta(seconds=61)), None,
                                      session_date=SESSION, session_open=OPEN, equity_cutoff=cutoff(40))
    assert evaluated["reasons"] == ["QUOTE_AGE"]


def test_the_capture_read_and_the_row_columns():
    assert rotation.CAPTURES_SQL == (
        "SELECT underlying,state,observed_at FROM rt.option_breadth_captures "
        "WHERE session_date=%s AND equity_cutoff=%s ORDER BY underlying,observed_at DESC")
    assert rotation.ROW_COLUMNS[0] == "contract_ticker" and rotation.ROW_COLUMNS[-1] == "observed_at"
    assert len(rotation.ROW_COLUMNS) == 19


# ---- the bounded line ---------------------------------------------------------------------------------------------------

def test_a_huge_line_stays_under_the_docker_limit():
    small = rotation.render_line("ANY_RECORD", {"mode": "RECORD", "n": 1})
    assert small == 'ANY_RECORD {"mode":"RECORD","n":1}'
    huge = {"mode": "RECORD", "items": [{"c": "x" * 50, "n": index} for index in range(5_000)], "other": list(range(9))}
    line = rotation.render_line("ANY_RECORD", huge)
    document = json.loads(line.split(" ", 1)[1])
    assert len(line.encode("utf-8")) <= rotation.LINE_BYTE_LIMIT and document["truncated"] is True


def test_the_default_line_goes_to_stderr(capsys):
    rotation._print_line("ANY_RECORD", {"mode": "RECORD"})
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == 'ANY_RECORD {"mode":"RECORD"}\n'
