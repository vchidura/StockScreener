"""R55 (Nov 12 night): `rt.option_breadth_current` keeps rows of contracts that left the band in earlier captures, so
the breadth read takes only each underlying's latest capture. Permanent since r189 (Nov 26 2026); was
REALTIME_V2_BREADTH_LATEST_CAPTURE_ONLY=ON (the key, if still set, has no effect)."""
from datetime import date, datetime, timezone

import pytest

from realtime import advanced_options_breadth as breadth

AT = datetime(2026, 11, 12, 19, 7, tzinfo=timezone.utc)
SESSION = date(2026, 11, 12)


class _Cursor:
    def __init__(self):
        self.calls = []
        self.description = [("x",)]
        self._sql = ""

    def execute(self, sql, params=()):
        self.calls.append((sql, tuple(params)))
        self._sql = sql

    def fetchall(self):
        return []


@pytest.fixture(autouse=True)
def _empty_cache():
    breadth._BREADTH_ROW_CACHE.clear()
    yield
    breadth._BREADTH_ROW_CACHE.clear()


def _breadth_query(cursor):
    return next((sql, params) for sql, params in cursor.calls if "SELECT breadth.*" in sql)


def _assert_latest_only(sql, params, names):
    assert "(breadth.underlying,breadth.observed_at) IN (SELECT latest.underlying,max(latest.observed_at)" in sql
    assert "GROUP BY latest.underlying" in sql and "latest.underlying=breadth.underlying" not in sql  # uncorrelated
    assert params == (SESSION, names, AT, SESSION, names, AT)
    assert sql.count("%s") == len(params)


def test_reads_only_the_latest_capture_per_underlying():
    cursor = _Cursor()
    breadth.load_breadth_screener_rows_cursor(cursor, session_date=SESSION, underlyings=("SPY", "QQQ"), available_by=AT)
    sql, params = _breadth_query(cursor)
    _assert_latest_only(sql, params, ["SPY", "QQQ"])


def test_the_old_switch_set_off_changes_nothing(monkeypatch):
    monkeypatch.setenv("REALTIME_V2_BREADTH_LATEST_CAPTURE_ONLY", "OFF")
    cursor = _Cursor()
    breadth.load_breadth_screener_rows_cursor(cursor, session_date=SESSION, underlyings=("SPY",), available_by=AT)
    sql, params = _breadth_query(cursor)
    _assert_latest_only(sql, params, ["SPY"])
