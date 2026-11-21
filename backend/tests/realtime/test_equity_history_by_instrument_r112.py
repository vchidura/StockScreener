"""G102 R112 (Nov 20): REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT on `load_equity_history_cursor`.

OFF (unset / blank / OFF) sends the statement and parameters exactly as before; ON adds one head predicate naming the
security's instruments and one parameter (the security id) right after the ticker. Any other value raises.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from uuid import UUID

import pytest

import realtime.equity_history as history
from realtime.preflight import ProviderTier

SECURITY = UUID("11111111-2222-3333-4444-555555555555")
COHORT = UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
CHECKED_AT = datetime(2026, 11, 20, 20, 48, 7, tzinfo=timezone.utc)
SESSIONS = (date(2026, 11, 18), date(2026, 11, 19))


class _Capture:
    def __init__(self):
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, tuple(params or ())))

    def fetchall(self):
        return []


def _statement(monkeypatch, value, **kwargs):
    if value is None:
        monkeypatch.delenv(history.EQUITY_HISTORY_BY_INSTRUMENT_SETTING, raising=False)
    else:
        monkeypatch.setenv(history.EQUITY_HISTORY_BY_INSTRUMENT_SETTING, value)
    monkeypatch.setattr(history, "resolve_equity_history_scopes_cursor",
                        lambda cursor, **_: (ProviderTier.MASSIVE_ADVANCED, ()))
    cursor = _Capture()
    read = history.load_equity_history_cursor(
        cursor, cohort_id=COHORT, security_id=SECURITY, ticker="SPY", interval=kwargs.get("interval", "1d"),
        adjusted=kwargs.get("adjusted", True), sessions=SESSIONS, checked_at=CHECKED_AT,
        source_kind=kwargs.get("source_kind"))
    assert read.rows == ()
    assert len(cursor.calls) == 1
    return cursor.calls[0]


@pytest.mark.parametrize("value, expected", [
    (None, False), ("", False), ("  ", False), ("OFF", False), ("off", False), (" Off ", False),
    ("ON", True), ("on", True), (" On ", True),
])
def test_switch_values(value, expected):
    environ = {} if value is None else {history.EQUITY_HISTORY_BY_INSTRUMENT_SETTING: value}
    assert history.equity_history_by_instrument(environ) is expected


@pytest.mark.parametrize("value", ["RECORD", "1", "true", "yes", "ONN"])
def test_switch_invalid_raises(value):
    with pytest.raises(ValueError, match="REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT"):
        history.equity_history_by_instrument({history.EQUITY_HISTORY_BY_INSTRUMENT_SETTING: value})


def test_invalid_value_fails_the_read(monkeypatch):
    with pytest.raises(ValueError):
        _statement(monkeypatch, "RECORD")


@pytest.mark.parametrize("off", [None, "", "OFF"])
def test_off_is_the_unswitched_statement(monkeypatch, off):
    sql, params = _statement(monkeypatch, off)
    assert "history_instrument" not in sql
    assert sql.count("%s") == len(params)
    baseline_sql, baseline_params = _statement(monkeypatch, None)
    assert (sql, params) == (baseline_sql, baseline_params)


@pytest.mark.parametrize("shape", [
    {"interval": "1d", "adjusted": True},
    {"interval": "1d", "adjusted": False},
    {"interval": "5m", "adjusted": False},
    {"interval": "1wk", "adjusted": True},
    {"interval": "1d", "adjusted": True, "source_kind": "NATIVE_REST"},
])
def test_on_adds_one_predicate_and_one_parameter(monkeypatch, shape):
    off_sql, off_params = _statement(monkeypatch, "OFF", **shape)
    on_sql, on_params = _statement(monkeypatch, "ON", **shape)
    assert on_sql.count(history._BY_INSTRUMENT_SQL) == 1
    assert on_sql.replace(history._BY_INSTRUMENT_SQL, "", 1) == off_sql
    assert on_sql.count("%s") == len(on_params)
    ticker_at = off_params.index("SPY")
    assert off_params[ticker_at - 1] == str(SECURITY)
    assert on_params == (*off_params[:ticker_at + 1], str(SECURITY), *off_params[ticker_at + 1:])
    # The predicate sits right after the ticker, so its placeholder takes the parameter right after the ticker's.
    head = on_sql.split(history._BY_INSTRUMENT_SQL)[0]
    assert head.count("%s") == ticker_at + 1


def test_predicate_names_the_head_and_the_instruments_table():
    assert history._BY_INSTRUMENT_SQL.startswith("AND current.instrument_id IN (SELECT ")
    assert "FROM rt.instruments AS history_instrument WHERE history_instrument.security_id=%s" in history._BY_INSTRUMENT_SQL
    assert history._BY_INSTRUMENT_SQL.count("%s") == 1
