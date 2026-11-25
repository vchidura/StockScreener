"""G106 RB after the Nov 25 review: each finding as a test (no provider calls, no database).
1 frozen inputs: test_os_activity_input_rb5.py (the stored selection). 2 coverage end. 3 the unsettled tail. 4 bounded
fetching and 429. 5 rejected provider rows. 6 body conflicts. 7 restart. 8 retention: test_options_broad_scan_rb.py and
test_partition_retention.py (daily session partitions, 14 days)."""
from __future__ import annotations

import json
import threading
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from realtime import options_broad_scan as scan
from realtime import options_rest_trades as rest
from realtime.migrations import V2_MIGRATIONS_DIR, load_realtime_migrations
from test_options_broad_scan_rb import SESSION, _ticker
from test_options_rest_trades_rb import (
    A, B, C, NOW, _aggregate, _candidate, _classify, _Ledger, _row, _run, _task, _trade, _url,
)

MINUTE = timedelta(minutes=1)


# ---- 2: a window needs both of its boundaries covered -----------------------------------------------------------------

def test_a_window_whose_end_is_not_covered_is_unknown_never_zero():
    candidate = _candidate(A, 600)
    # The review's case: coverage ended 20 minutes before the fetch; the last five minutes were never covered.
    ended = rest.Coverage(NOW - 60 * MINUTE, NOW - 20 * MINUTE)
    for state in (rest.COVERAGE_COMPLETE, rest.COVERAGE_NO_CHANGE, rest.COVERAGE_FAILED):
        row = _row(candidate, state, ended, _aggregate())
        assert [row[f"window_{name}_volume"] for name in ("5m", "10m", "30m")] == [None, None, None], state
        assert row["detail"]["window_unknown"]["5m"] == "COVERAGE_ENDS_BEFORE_WINDOW_END"
    # Fetched up to now, but the time before the window's end was not yet fetched after the settle time.
    unsettled = rest.Coverage(NOW - 60 * MINUTE, NOW, settled_to=NOW - 5 * MINUTE)
    assert _row(candidate, rest.COVERAGE_COMPLETE, unsettled, _aggregate())["window_5m_volume"] is None
    covered = rest.Coverage(NOW - 60 * MINUTE, NOW, settled_to=NOW - MINUTE)
    row = _row(candidate, rest.COVERAGE_COMPLETE, covered, _aggregate(volume_300=7, trades_300=1))
    assert row["window_5m_volume"] == 7 and row["detail"]["window_unknown"] == {}


def test_trades_after_the_settled_boundary_are_provisional_and_stay_out_of_the_windows():
    assert "settled" in rest.AGGREGATE_SQL and "%(end_ns)s" in rest.AGGREGATE_SQL
    tail_at = rest._ns(NOW - timedelta(seconds=20))
    aggregate = _aggregate(volume_300=50, trades_300=4, tail_volume=30, tail_trades=2, tail_premium=Decimal("6000"),
                           tail_latest_ns=tail_at, latest_ns=rest._ns(NOW - 2 * MINUTE))
    row = _row(_candidate(A, 600), rest.COVERAGE_COMPLETE, rest.Coverage(NOW - 31 * MINUTE, NOW), aggregate)
    assert row["window_end"] == NOW - MINUTE and row["window_5m_volume"] == 50
    assert row["latest_trade_at"] == NOW - 2 * MINUTE                    # the newest SETTLED trade
    assert row["detail"]["provisional_tail"] == {
        "volume": 30, "trades": 2, "premium": "6000", "latest_trade_at": (NOW - timedelta(seconds=20)).isoformat(),
        "from": (NOW - MINUTE).isoformat(), "to": NOW.isoformat()}


# ---- 3: the unsettled tail is fetched again although the chain volume is unchanged ------------------------------------

def test_an_unchanged_contract_is_fetched_once_more_while_its_tail_is_unsettled():
    quiet = _candidate(C, 0)
    assert quiet.change.traded is False
    # The chain last showed a change 5.5 minutes ago; the fetch right after it settled only up to 6 minutes ago. A
    # trade the snapshot already counted but REST had not published is still owed.
    owed = rest.Coverage(NOW - 40 * MINUTE, NOW - 5 * MINUTE, settled_to=NOW - 6 * MINUTE,
                         changed_at=NOW - timedelta(minutes=5, seconds=30))
    tasks, skipped = rest.plan_fetch([quiet], {C: owed}, fetch_to=NOW, request_cap=400)
    assert [(task.kind, task.fetch_from, task.changed_at) for task in tasks] == [
        ("TAIL", NOW - timedelta(minutes=6, seconds=30), owed.changed_at)] and skipped == {}
    # After that fetch everything up to the change is settled: the contract rests until its volume changes again.
    settled = rest.Coverage(NOW - 40 * MINUTE, NOW, settled_to=NOW - MINUTE, changed_at=owed.changed_at)
    assert rest.plan_fetch([quiet], {C: settled}, fetch_to=NOW + 5 * MINUTE, request_cap=400) == (
        [], {C: rest.COVERAGE_NO_CHANGE})
    # A change seen seconds ago cannot be settled by a fetch now: it waits for a later window, still owed.
    fresh = rest.Coverage(NOW - 40 * MINUTE, NOW - timedelta(seconds=10), settled_to=NOW - timedelta(seconds=70),
                          changed_at=NOW - timedelta(seconds=20))
    assert rest.plan_fetch([quiet], {C: fresh}, fetch_to=NOW, request_cap=400)[1] == {C: rest.COVERAGE_NO_CHANGE}
    assert fresh.tail_unsettled
    later, _ = rest.plan_fetch([quiet], {C: fresh}, fetch_to=NOW + 5 * MINUTE, request_cap=400)
    assert [task.kind for task in later] == ["TAIL"]


def test_a_changed_contract_is_read_again_from_its_settled_time():
    changed = _candidate(B, 40)
    covered = rest.Coverage(NOW - 40 * MINUTE, NOW - 5 * MINUTE, settled_to=NOW - 8 * MINUTE)
    (task,), _ = rest.plan_fetch([changed], {B: covered}, fetch_to=NOW, request_cap=400)
    assert (task.kind, task.fetch_from) == ("INCREMENTAL", NOW - 8 * MINUTE)       # older than the 90 s overlap
    # The change time is the snapshot's day.last_updated when it has one that is not after the capture.
    observation = changed.observation
    assert task.changed_at == rest.change_time(observation)
    from dataclasses import replace

    early = replace(observation, day_last_updated=observation.observed_at - 3 * MINUTE)
    assert rest.change_time(early) == observation.observed_at - 3 * MINUTE
    for odd in (None, observation.observed_at + MINUTE):
        assert rest.change_time(replace(observation, day_last_updated=odd)) == observation.observed_at
    assert rest.POLICY["settle_seconds"] == 60 and rest.POLICY["initial_lookback_seconds"] == 1860


def test_contracts_the_last_pass_did_not_finish_go_first():
    first, second = _candidate(A, 600), _candidate(B, 40)
    tasks, _ = rest.plan_fetch([first, second], {}, fetch_to=NOW, request_cap=1, carried={B})
    assert [task.contract_ticker for task in tasks] == [B]


# ---- 4: bounded fetching, prompt stop on 429 --------------------------------------------------------------------------

def test_with_every_answer_a_429_only_the_requests_in_flight_are_sent():
    tickers = [_ticker("SPY", date(2026, 12, 18), "call", 600 + index) for index in range(12)]
    outcome, ledger, calls = _run([_task(ticker) for ticker in tickers],
                                  {_url(ticker): (429, {}) for ticker in tickers}, workers=2)
    # The review's case: two workers, twelve queued requests. Before: all twelve were sent.
    assert outcome.stopped == "HTTP_429" and len(calls) <= 2 and outcome.requests == len(calls)
    assert len(ledger.reserved) == len(ledger.finished) == len(calls)
    assert all(result.state == rest.COVERAGE_FAILED and result.reason == "HTTP_429" for result in outcome.results)
    assert outcome.not_started == 12 - len(calls)


def test_never_more_requests_in_flight_than_workers_and_reservations_are_small():
    tickers = [_ticker("SPY", date(2026, 12, 18), "call", 600 + index) for index in range(20)]
    lock, state, groups = threading.Lock(), {"now": 0, "peak": 0}, []

    def http(url, _params):
        with lock:
            state["now"] += 1
            state["peak"] = max(state["peak"], state["now"])
        time.sleep(0.01)
        with lock:
            state["now"] -= 1
        return 200, json.dumps({"results": [_trade(10, 1)]}).encode(), None

    ledger = _Ledger()

    def reserve(requests):
        groups.append(len(requests))
        return ledger.reserve(requests)

    received = []
    outcome = rest.fetch_tasks([_task(ticker) for ticker in tickers], http=http, reserve=reserve,
                               finish=ledger.finish, classify=_classify, clock=lambda: NOW,
                               deadline=NOW + MINUTE, request_cap=400, workers=3, sink=received.extend)
    assert state["peak"] <= 3 and outcome.max_in_flight <= 3 and max(groups) <= 3
    assert outcome.requests == 20 == len(ledger.finished) and outcome.rows == 20 == len(received)
    # With a sink nothing is kept on the results: the pass holds one chunk, not every trade.
    assert all(result.trades == [] and result.trade_count == 1 for result in outcome.results)
    assert all(result.state == rest.COVERAGE_COMPLETE for result in outcome.results)


def test_the_row_and_byte_limits_end_a_pass_and_leave_the_rest_for_the_next():
    tasks = [_task(A), _task(B), _task(C)]
    page = (200, {"results": [_trade(10, 1), _trade(20, 2)]})
    rows, _ledger, calls = _run(tasks, {_url(A): page, _url(B): page, _url(C): page}, workers=1, row_limit=2)
    assert rows.stopped == "PASS_ROW_LIMIT" and calls == [_url(A)]
    assert [result.state for result in rows.results] == [
        rest.COVERAGE_COMPLETE, rest.COVERAGE_BUDGET, rest.COVERAGE_BUDGET]
    size, _ledger, calls = _run(tasks, {_url(A): page, _url(B): page, _url(C): page}, workers=1, byte_limit=10)
    assert size.stopped == "PASS_BYTE_LIMIT" and calls == [_url(A)] and size.response_bytes > 10


def test_following_pages_go_before_new_first_pages_and_have_reserved_room():
    more = f"{_url(A)}?cursor=abc"
    outcome, _ledger, calls = _run([_task(A), _task(B)], {
        _url(A): (200, {"results": [_trade(10, 1)], "next_url": more}),
        more: (200, {"results": [_trade(20, 2)]}),
        _url(B): (200, {"results": []}),
    }, workers=1)
    assert calls == [_url(A), more, _url(B)]
    assert [result.state for result in outcome.results] == [rest.COVERAGE_COMPLETE, rest.COVERAGE_COMPLETE]
    # First pages cannot use the whole window: following pages and retries always have room.
    assert rest.POLICY["max_first_page_requests"] < rest.POLICY["max_requests_per_window"]
    assert rest.POLICY["fetch_seconds"] < rest.POLICY["pass_seconds"]


def test_an_error_on_the_callers_side_still_closes_the_ledger_rows_in_flight():
    ledger = _Ledger()

    def sink(_trades):
        raise RuntimeError("store down")

    try:
        rest.fetch_tasks([_task(A), _task(B)],
                         http=lambda *_a: (200, json.dumps({"results": [_trade(10, 1)]}).encode(), None),
                         reserve=ledger.reserve, finish=ledger.finish, classify=_classify, clock=lambda: NOW,
                         deadline=NOW + MINUTE, request_cap=400, workers=2, sink=sink)
    except RuntimeError:
        pass
    else:
        raise AssertionError("the store error must reach the pass")
    assert len(ledger.finished) + 1 >= len(ledger.reserved)     # only the answer being handled is left to the pass


# ---- 5: rejected provider rows are not complete data ------------------------------------------------------------------

def test_a_page_with_an_unusable_row_is_not_complete_and_says_why():
    outcome, _ledger, _calls = _run([_task(A)], {_url(A): (200, {"results": [
        {"sip_timestamp": 10, "price": 2.0, "size": 1},                         # no sequence number
        _trade(20, 2, size=0), _trade(30, 3, price="x"), "junk",
    ]})})
    (result,) = outcome.results
    # The review's case: one unusable trade used to return COMPLETE with zero usable trades.
    assert (result.state, result.reason, result.unusable, result.trade_count) == (
        rest.COVERAGE_REJECTED, "UNUSABLE_ROWS", 4, 0)
    assert result.unusable_reasons == {"SEQUENCE_NUMBER": 1, "SIZE": 1, "PRICE": 1, "NOT_AN_OBJECT": 1}
    candidate = _candidate(A, 600)
    tainted = rest.Coverage(NOW - 31 * MINUTE, NOW, rejects=((NOW - 5 * MINUTE, NOW),))
    row = _row(candidate, rest.COVERAGE_REJECTED, tainted, _aggregate())
    assert row["window_5m_volume"] is None and row["coverage_state"] == "DATA_REJECTED"
    assert row["detail"]["window_unknown"]["5m"] == "COVERAGE_DATA_REJECTED"
    # A later complete batch: only the windows that hold the rejected interval stay unknown.
    earlier = rest.Coverage(NOW - 31 * MINUTE, NOW, rejects=((NOW - 20 * MINUTE, NOW - 12 * MINUTE),))
    row = _row(candidate, rest.COVERAGE_COMPLETE, earlier, _aggregate(volume_600=9))
    assert (row["window_5m_volume"], row["window_10m_volume"], row["window_30m_volume"]) == (0, 9, None)
    assert row["detail"]["window_unknown"] == {"30m": "REJECTED_ROWS_IN_WINDOW"}


# ---- 6: a changed body is a second row, never a silent first-wins -----------------------------------------------------

def test_the_body_hash_covers_everything_beside_the_identity():
    def trade(**changes):
        base = dict(contract_ticker=A, sip_timestamp_ns=10, sequence_number=1, exchange=304, price=Decimal("2.0"),
                    size=10, correction=0, conditions=(209, 233), participant_timestamp_ns=7, treatment="INCLUDED")
        return rest.RestTrade(**{**base, **changes})

    same = trade()
    assert isinstance(same.body_hash, UUID)
    assert same.body_hash == trade(conditions=(233, 209)).body_hash == trade(price=Decimal("2.00")).body_hash
    assert same.body_hash == trade(treatment="EXCLUDED").body_hash        # the treatment is derived, not a body field
    # The review's case: the same execution delivered again with other conditions.
    for changed in (trade(conditions=(209,)), trade(participant_timestamp_ns=8), trade(price=Decimal("2.01")),
                    trade(size=11), trade(correction=1), trade(participant_timestamp_ns=None)):
        assert changed.body_hash != same.body_hash
    migration = next(item for item in load_realtime_migrations(V2_MIGRATIONS_DIR) if item.sequence == 57)
    assert ("PRIMARY KEY (session_date, contract_ticker, sip_timestamp_ns, sequence_number, exchange, body_hash)"
            in migration.sql)
    assert "body_hash" in rest.TRADE_COLUMNS and "count(*) AS bodies" in rest.AGGREGATE_SQL


# ---- 7: a restart continues from the committed state ------------------------------------------------------------------

class _Cursor:
    def __init__(self, rows):
        self.rows, self.statements = rows, []

    def execute(self, sql, params=None):
        self.statements.append((sql, params))

    def fetchall(self):
        return self.rows


def test_coverage_is_written_to_the_row_and_read_back_after_a_restart():
    coverage = rest.Coverage(NOW - 31 * MINUTE, NOW, settled_to=NOW - MINUTE, changed_at=NOW - 2 * MINUTE,
                             rejects=((NOW - 9 * MINUTE, NOW - 4 * MINUTE),))
    row = _row(_candidate(A, 600), rest.COVERAGE_COMPLETE, coverage, _aggregate())
    stored = json.loads(json.dumps(row["detail"]["coverage"]))
    assert rest.coverage_from_row(row["covered_from"], row["covered_to"], stored) == coverage
    cursor = _Cursor([(A, row["covered_from"], row["covered_to"], stored),
                      (B, NOW - 10 * MINUTE, NOW - 5 * MINUTE, None)])
    restored = rest.restore_coverage_cursor(cursor, session_date=SESSION)
    assert restored[A] == coverage and restored[B] == rest.Coverage(NOW - 10 * MINUTE, NOW - 5 * MINUTE)
    assert "DISTINCT ON (contract_ticker)" in cursor.statements[-1][0]
    # With the coverage back, the next fetch is incremental, not another 30-minute first fetch.
    (task,), _ = rest.plan_fetch([_candidate(A, 600)], restored, fetch_to=NOW + 5 * MINUTE, request_cap=400)
    assert (task.kind, task.fetch_from) == ("INCREMENTAL", NOW - timedelta(seconds=90))


def test_resident_broad_candidates_are_read_back_after_a_restart():
    cutoff = datetime(2026, 11, 24, 19, 10, tzinfo=NOW.tzinfo)
    previous = cutoff - 5 * MINUTE
    rows = [
        (A, ["BROAD_JUMP"], None, previous),                 # triggered in the last batch: the full residence
        (B, ["RETAINED"], "3", previous),                    # had three windows left
        (C, ["RETAINED", "MONITORED"], "0", previous),       # its residence ended
        ("O:SPY261218C00720000", ["QUOTE_ONLY_TOP_UP"], None, previous),
    ]
    assert scan.read_retained_cursor(_Cursor(rows), session_date=SESSION, equity_cutoff=cutoff) == {A: 6, B: 3}
    # Two windows passed without a batch (the scheduler was down): the residence ran on.
    late = [(ticker, sources, left, cutoff - 15 * MINUTE) for ticker, sources, left, _at in rows]
    assert scan.read_retained_cursor(_Cursor(late), session_date=SESSION, equity_cutoff=cutoff) == {A: 4, B: 1}
    # A retained candidate that no longer triggers is still a candidate in the first window after the restart.
    from test_options_broad_scan_rb import _change

    selection = scan.select_candidates([_change(B, 0)], session_date=SESSION, retained={B: 3})
    assert [(item.contract_ticker, item.sources) for item in selection.candidates] == [(B, ("RETAINED",))]
