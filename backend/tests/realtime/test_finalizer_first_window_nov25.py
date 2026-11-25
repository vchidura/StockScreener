"""Nov 25 2026, E:14:35: the session's first Equity window failed in the 5m finalizer. No STOCKS stream session is
subscribed at or before 09:30:00 (the stream subscribes 1-4 s after the open), so the finalizer had no gap-free
coverage, and a member with a minute without a trade (TJX 14:30, AMT 14:31) stayed pending although the gap repair had
recorded the minute as provider-confirmed empty and the input gate had passed on it. The finalizer now accepts the
same evidence for the member's own missing minutes."""
from __future__ import annotations

from datetime import timedelta
from unittest.mock import MagicMock

import pytest

import realtime.equity_interval_finalizer as finalizer
from realtime.confirmed_empty_minutes import CONFIRMED_EMPTY_MINUTES_SWITCH
from realtime.preflight import ProviderTier
from test_equity_interval_finalizer import END, POLICY, START, minute_bars, security, window


class _Cursor:
    """Answers the stream-gap query with the confirmed-empty minute starts."""

    def __init__(self, confirmed=()):
        self.confirmed, self.statements = tuple(confirmed), []

    def execute(self, sql, params=None):
        self.statements.append((sql, params))

    def fetchall(self):
        return [(start,) for start in self.confirmed]


def _without(bars, *minutes):
    drop = {START + timedelta(minutes=minute) for minute in minutes}
    return tuple(row for row in bars if row.bar_start not in drop)


@pytest.fixture
def switch_on(monkeypatch):
    monkeypatch.setenv(CONFIRMED_EMPTY_MINUTES_SWITCH, "ON")


def test_missing_minutes_are_covered_only_when_every_one_is_provider_confirmed_empty(switch_on):
    advanced = window(ProviderTier.MASSIVE_ADVANCED)
    bars = _without(minute_bars(security()), 0, 3)          # no bar for the first and the fourth minute
    both = _Cursor([START, START + timedelta(minutes=3)])
    assert finalizer._member_minutes_confirmed_empty_cursor(
        both, window=advanced, instrument_id=7, source_bars=bars) is True
    sql, params = both.statements[0]
    assert "provider_confirmed_empty_starts" in sql and "recovery_status='REPAIRED'" in sql
    assert params == (7, END, START, START, END)             # this member, gaps and minutes inside this window
    # One of the two minutes is not confirmed: still unknown.
    assert finalizer._member_minutes_confirmed_empty_cursor(
        _Cursor([START]), window=advanced, instrument_id=7, source_bars=bars) is False
    assert finalizer._member_minutes_confirmed_empty_cursor(
        _Cursor([]), window=advanced, instrument_id=7, source_bars=bars) is False
    # A complete window needs no evidence and reads nothing.
    complete = _Cursor([START])
    assert finalizer._member_minutes_confirmed_empty_cursor(
        complete, window=advanced, instrument_id=7, source_bars=minute_bars(security())) is False
    assert complete.statements == []


def test_with_the_switch_off_nothing_is_read_and_nothing_changes(monkeypatch):
    monkeypatch.delenv(CONFIRMED_EMPTY_MINUTES_SWITCH, raising=False)
    cursor = _Cursor([START])
    assert finalizer._member_minutes_confirmed_empty_cursor(
        cursor, window=window(ProviderTier.MASSIVE_ADVANCED), instrument_id=7,
        source_bars=_without(minute_bars(security()), 0)) is False
    assert cursor.statements == []


def _load(monkeypatch, missing, confirmed, *, session_coverage=False, checked_at=END + timedelta(seconds=15),
          tier=ProviderTier.MASSIVE_ADVANCED):
    """`missing`: the minutes of the window the member has no 1m bar for."""
    item = security()
    bars = _without(minute_bars(item), *missing)
    monkeypatch.setattr(finalizer, "_load_finalizer_security_cursor", MagicMock(return_value=item))
    monkeypatch.setattr(finalizer, "_load_finalizer_source_bars_cursor", MagicMock(return_value=bars))
    session = MagicMock(return_value=session_coverage)
    monkeypatch.setattr(finalizer, "_advanced_gap_free_coverage_cursor", session)
    cursor = _Cursor(confirmed)
    result = finalizer._load_finalizer_member_input_cursor(
        cursor, window=window(tier), instrument_id=7, checked_at=checked_at, policy_sha256=POLICY,
        build_id="build-1")
    return result, cursor


def test_the_first_window_derives_a_sparse_bar_for_a_member_with_a_confirmed_empty_minute(monkeypatch, switch_on):
    """Nov 25 E:14:35, TJX: no trade at 14:30, repaired as provider-confirmed empty at 14:32:06; the window ran at
    14:35:15, before its deadline. Before the fix this raised FiveMinuteFinalizerInputPending."""
    result, cursor = _load(monkeypatch, (0,), [START])
    assert result.outcome is finalizer.FiveMinuteFinalizerOutcome.COMPLETE
    assert result.gap_free_coverage is True and len(result.source_bars) == 4
    assert len(cursor.statements) == 1


def test_without_the_evidence_the_member_is_still_pending_before_the_deadline(monkeypatch, switch_on):
    with pytest.raises(finalizer.FiveMinuteFinalizerInputPending):
        _load(monkeypatch, (0,), [])
    # Past the deadline it is a GAP, as before: an unknown minute is never treated as no trade.
    late, _cursor = _load(monkeypatch, (0,), [], checked_at=END + timedelta(minutes=3))
    assert late.outcome is finalizer.FiveMinuteFinalizerOutcome.GAP and late.gap_free_coverage is False


def test_a_member_with_five_confirmed_empty_minutes_is_no_trade(monkeypatch, switch_on):
    result, _cursor = _load(monkeypatch, range(5), [START + timedelta(minutes=index) for index in range(5)])
    assert result.outcome is finalizer.FiveMinuteFinalizerOutcome.NO_TRADE and result.gap_free_coverage is True


def test_session_coverage_and_other_tiers_do_not_read_the_evidence(monkeypatch, switch_on):
    covered, cursor = _load(monkeypatch, (0,), [], session_coverage=True)
    assert covered.gap_free_coverage is True and cursor.statements == []      # as before: the session covers it
    with pytest.raises(finalizer.FiveMinuteFinalizerInputPending):
        _load(monkeypatch, (0,), [START], tier=ProviderTier.MASSIVE_DEVELOPER)
