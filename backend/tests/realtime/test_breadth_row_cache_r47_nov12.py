"""R47 (Nov 12): the API process segfaulted in garbage collection while building the ~18,000 breadth rows of the Flow
read, once per page poll. The built rows are kept per process and reused while the stored rows are unchanged. Permanent
since r189 (Nov 26 2026); was REALTIME_V2_FLOW_BREADTH_CACHE=ON (the key, if still set, has no effect)."""
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from realtime import advanced_options_breadth as breadth

UTC = timezone.utc
AT = datetime(2026, 11, 11, 18, 8, tzinfo=UTC)
SESSION = date(2026, 11, 11)


def _row(ticker, observed=AT):
    return {
        "session_date": SESSION, "contract_ticker": ticker, "underlying": "SPY", "contract_type": "call",
        "expiration_date": date(2026, 11, 20), "strike_price": Decimal("600"), "day_volume": 10,
        "open_interest": 100, "bid": Decimal("1.00"), "ask": Decimal("1.20"), "spot": Decimal("590"),
        "observed_at": observed, "contract_id": 7,
    }


class _Cursor:
    """Dict cursor over rt.option_breadth_current (rows and their identity) and the two capture queries."""

    def __init__(self, rows):
        self.rows, self.sql, self.statements = rows, "", []
        self.description = [("x",)]

    def execute(self, sql, *_args):
        self.sql = sql
        self.statements.append(sql)

    def fetchall(self):
        if "count(*) AS row_count" in self.sql:
            if not self.rows:
                return []
            observed = [row["observed_at"] for row in self.rows]
            return [{
                "underlying": "SPY", "row_count": len(self.rows), "catalog_count": len(self.rows),
                "first_observed": min(observed), "last_observed": max(observed),
                "observed_sum": sum(item.timestamp() for item in observed),
            }]
        if "option_breadth_current" in self.sql:
            return [dict(row) for row in self.rows]
        return [{"underlying": "SPY", "state": "COMPLETE", "observed_at": AT, "contracts": len(self.rows), "reason": None}]

    def builds(self):
        return sum("SELECT breadth.*" in sql for sql in self.statements)

    def identity_reads(self):
        return sum("count(*) AS row_count" in sql for sql in self.statements)


@pytest.fixture(autouse=True)
def _empty_cache():
    breadth._BREADTH_ROW_CACHE.clear()
    yield
    breadth._BREADTH_ROW_CACHE.clear()


def _read(cursor):
    return breadth.load_breadth_screener_rows_cursor(
        cursor, session_date=SESSION, underlyings=("SPY",), available_by=AT)


def test_builds_once_while_the_stored_rows_are_unchanged():
    cursor = _Cursor([_row("O:SPY261120C00600000"), _row("O:SPY261120P00600000")])
    first = _read(cursor)
    second = _read(cursor)
    assert cursor.builds() == 1 and cursor.identity_reads() == 2
    assert first == second  # rows and capture labels
    assert first[0] is not second[0]  # each caller gets its own list


def test_a_cached_read_equals_a_fresh_build():
    rows = [_row("O:SPY261120C00600000"), _row("O:SPY261120P00600000")]
    fresh = _read(_Cursor(rows))
    breadth._BREADTH_ROW_CACHE.clear()
    cursor = _Cursor(rows)
    _read(cursor)
    assert _read(cursor) == fresh and cursor.builds() == 1


def test_the_old_switch_set_off_changes_nothing(monkeypatch):
    monkeypatch.setenv("REALTIME_V2_FLOW_BREADTH_CACHE", "OFF")
    cursor = _Cursor([_row("O:SPY261120C00600000")])
    _read(cursor)
    _read(cursor)
    assert cursor.builds() == 1 and cursor.identity_reads() == 2


def test_a_new_capture_rebuilds():
    cursor = _Cursor([_row("O:SPY261120C00600000")])
    _read(cursor)
    later = AT.replace(minute=13)
    cursor.rows = [_row("O:SPY261120C00600000", later)]  # same count, newer observed_at
    rows, _ = _read(cursor)
    assert cursor.builds() == 2
    assert rows[0]["market_data_time"] == later.isoformat()


def test_the_cache_holds_a_bounded_number_of_builds():
    cursor = _Cursor([_row("O:SPY261120C00600000")])
    for minute in range(5):
        cursor.rows = [_row("O:SPY261120C00600000", AT.replace(minute=minute))]
        _read(cursor)
    assert len(breadth._BREADTH_ROW_CACHE) == breadth._BREADTH_ROW_CACHE_SIZE


def test_tuple_cursor_identity():
    class _TupleCursor(_Cursor):
        def fetchall(self):
            return [tuple(item.values()) if isinstance(item, dict) else item for item in super().fetchall()]

    cursor = _TupleCursor([_row("O:SPY261120C00600000")])
    identity = breadth._breadth_rows_identity(cursor, SESSION, ("SPY",), AT)
    assert identity[0][0] == "SPY" and identity[0][1] == "1"
