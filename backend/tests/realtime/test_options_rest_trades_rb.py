"""G106 RB3 / RB4: the targeted REST trade pass, coverage and activity rows (no provider calls, no database)."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from realtime import options_broad_scan as scan
from realtime import options_rest_trades as rest
from test_options_broad_scan_rb import SESSION, T0, T1, _change, _ticker

UTC = timezone.utc
NOW = datetime(2026, 11, 24, 19, 8, 30, tzinfo=UTC)
A = _ticker("SPY", date(2026, 12, 18), "call", 700)
B = _ticker("SPY", date(2026, 12, 18), "call", 705)
C = _ticker("SPY", date(2026, 12, 18), "call", 710)


def _candidate(ticker, volume, *, before=1000, **kwargs):
    selection = scan.select_candidates([_change(ticker, volume, before=before, **kwargs)], session_date=SESSION,
                                       monitored={ticker})
    return selection.candidates[0]


def _trade(ns, sequence, *, price=2.0, size=10, conditions=(209,), exchange=304, **extra):
    return {"sip_timestamp": ns, "sequence_number": sequence, "price": price, "size": size,
            "conditions": list(conditions), "exchange": exchange, **extra}


def _classify(conditions):
    return "INCLUDED" if conditions else "UNKNOWN"


# ---- switches ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("old", [None, "OFF", "RECORD", "ON", "junk"])
def test_the_pass_always_starts_whatever_the_retired_keys_say(monkeypatch, old):
    """Permanent since switch batch 2 (was REALTIME_V3_OPTIONS_REST_TRADES=RECORD, which needed the broad scan's key):
    either old key, still in the compose file until a later cleanup, is ignored, never refused."""
    for key in ("REALTIME_V3_OPTIONS_REST_TRADES", "REALTIME_V3_OPTIONS_BROAD_SCAN"):
        if old is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, old)
    monkeypatch.delenv(rest.CANCEL_NETTING_SETTING, raising=False)
    lines = []
    recorder = rest.start_rest_trades(emit=lambda event, document: lines.append((event, document)))
    assert isinstance(recorder, rest.RestTradesRecorder) and recorder.mode is rest.RestTradesMode.RECORD
    ((event, document),) = lines
    assert event == rest.REST_TRADES_SETTING_EVENT
    assert (document["mode"], document["setting"], document["applied"]) == (
        "RECORD", "REALTIME_V3_OPTIONS_REST_TRADES", False)
    assert [member.value for member in rest.RestTradesMode] == ["RECORD"]
    assert not hasattr(rest, "rest_trades_mode") and not hasattr(rest, "parse_rest_trades_mode")


def test_the_session_request_ceiling_and_the_budget_scope():
    assert rest.session_request_ceiling({}) == 100_000  # Nov 26: was 30,000
    assert rest.session_request_ceiling({rest.SESSION_REQUEST_CEILING_ENV: "20000"}) == 20_000
    for raw in ("999", "500001", "1e4", "-5"):
        with pytest.raises(ValueError):
            rest.session_request_ceiling({rest.SESSION_REQUEST_CEILING_ENV: raw})
    scope = rest.rest_trades_budget(session_date=SESSION, authorization_reference="AUTH",
                                    authorized_until=NOW + timedelta(hours=2), environ={})
    assert scope.authorization_reference == "AUTH:REST_TRADES" and scope.request_ceiling == 100_000
    assert scope.account_request_ceiling == 1_000_000                 # charged to the shared account ceiling


# ---- pages ------------------------------------------------------------------------------------------------------------

def test_a_page_keeps_every_usable_execution_with_its_identity_fields():
    trades, unusable = rest.parse_trades_page({"results": [
        _trade(1_795_535_406_119_712_917, 1074893010, price=2.11, size=1),
        _trade(1_795_535_406_119_712_917, 1074893012, price=2.11, size=1),        # same instant, another sequence
        _trade(1_795_535_406_200_000_000, 5, correction=1, participant_timestamp=7),
        _trade(1_795_535_406_300_000_000, 6, conditions=()),
        {"sip_timestamp": 1, "price": 2.0, "size": 1},                          # no sequence number
        _trade(1_795_535_406_400_000_000, 8, size=0),
    ]}, contract_ticker=A, classify=_classify)
    assert unusable == 2 and len(trades) == 4
    assert [trade.sequence_number for trade in trades[:2]] == [1074893010, 1074893012]
    assert trades[0].price == Decimal("2.11") and trades[0].exchange == 304 and trades[0].correction == 0
    assert (trades[2].correction, trades[2].participant_timestamp_ns) == (1, 7)
    assert trades[3].treatment == "UNKNOWN"
    assert rest.parse_trades_page({"status": "OK"}, contract_ticker=A, classify=_classify) == ([], 0)
    with pytest.raises(rest.TradePageError):
        rest.parse_trades_page({"error": "x"}, contract_ticker=A, classify=_classify)


# ---- the plan ---------------------------------------------------------------------------------------------------------

def test_the_first_fetch_covers_the_lookback_and_later_ones_overlap_the_covered_end():
    first, known, quiet, never = (_candidate(A, 600), _candidate(B, 40), _candidate(C, 0),
                                  _candidate(_ticker("SPY", date(2026, 12, 18), "put", 600), 0, before=0))
    coverage = {B: rest.Coverage(NOW - timedelta(minutes=40), NOW - timedelta(minutes=5)),
                C: rest.Coverage(NOW - timedelta(minutes=40), NOW - timedelta(minutes=5))}
    tasks, skipped = rest.plan_fetch([first, known, quiet, never], coverage, fetch_to=NOW, request_cap=400)
    assert [(task.contract_ticker, task.kind, task.fetch_from) for task in tasks] == [
        (A, "INITIAL", NOW - timedelta(minutes=31)),          # the 30-minute window plus the settle time
        (B, "INCREMENTAL", NOW - timedelta(minutes=5, seconds=90)),
    ]
    # Unchanged chain volume: not fetched. No trade today at all: not fetched either.
    assert skipped == {C: rest.COVERAGE_NO_CHANGE, never.contract_ticker: rest.COVERAGE_NO_CHANGE}
    capped, over = rest.plan_fetch([first, known], coverage, fetch_to=NOW, request_cap=1)
    assert [task.contract_ticker for task in capped] == [A] and over == {B: rest.COVERAGE_BUDGET}
    url, params = rest.trades_request(tasks[0])
    assert url == f"https://api.massive.com/v3/trades/{A}" and params["sort"] == "timestamp"
    assert int(params["timestamp.lt"]) - int(params["timestamp.gte"]) == 1860 * 1_000_000_000


# ---- the fetch --------------------------------------------------------------------------------------------------------

class _Ledger:
    def __init__(self, budget=10_000):
        self.budget, self.reserved, self.finished = budget, [], []

    def reserve(self, requests):
        granted = list(requests)[: max(0, self.budget - len(self.reserved))]
        self.reserved.extend(granted)
        return [("token", request) for request in granted]

    def finish(self, finished):
        self.finished.extend(finished)


def _run(tasks, responses, *, ledger=None, cap=400, clock=lambda: NOW, deadline=NOW + timedelta(seconds=60),
         workers=2, **options):
    ledger = ledger or _Ledger()
    calls = []

    def http(url, params):
        calls.append(url)
        answer = responses[url].pop(0) if isinstance(responses[url], list) else responses[url]
        if isinstance(answer, BaseException):
            return None, b"", answer
        status, document = answer
        return status, json.dumps(document).encode(), None

    outcome = rest.fetch_tasks(tasks, http=http, reserve=ledger.reserve, finish=ledger.finish, classify=_classify,
                               clock=clock, deadline=deadline, request_cap=cap, workers=workers, **options)
    return outcome, ledger, calls


def _task(ticker):
    return rest.FetchTask(ticker, NOW - timedelta(minutes=5), NOW, "INCREMENTAL")


def _url(ticker):
    return f"https://api.massive.com/v3/trades/{ticker}"


def test_every_page_is_followed_and_every_request_is_reserved_and_finished():
    more = f"{_url(A)}?cursor=abc"
    outcome, ledger, calls = _run([_task(A), _task(B)], {
        _url(A): (200, {"results": [_trade(10, 1)], "next_url": more}),
        more: (200, {"results": [_trade(20, 2), _trade(30, 3)]}),
        _url(B): (200, {"status": "OK"}),
    })
    a, b = outcome.results
    assert (a.state, a.pages, len(a.trades)) == (rest.COVERAGE_COMPLETE, 2, 3)
    assert (b.state, b.pages, b.trades) == (rest.COVERAGE_COMPLETE, 1, [])
    assert outcome.requests == 3 == len(ledger.reserved) == len(ledger.finished) and outcome.statuses == {"200": 3}
    assert sorted(rows for _token, _request, _status, _bytes, rows, error in ledger.finished
                  if error is None) == [0, 1, 2]


def test_a_503_is_retried_once_and_a_second_one_fails_only_that_contract():
    outcome, ledger, _calls = _run([_task(A), _task(B)], {
        _url(A): [(503, {}), (200, {"results": [_trade(10, 1)]})],
        _url(B): [(503, {}), (503, {})],
    })
    a, b = outcome.results
    assert (a.state, len(a.trades)) == (rest.COVERAGE_COMPLETE, 1)
    assert (b.state, b.reason) == (rest.COVERAGE_FAILED, "HTTP_503")
    assert outcome.requests == 4 and outcome.statuses == {"200": 1, "503": 3}
    assert sorted(request.attempt for _token, request, *_rest in ledger.finished) == [1, 1, 2, 2]


def test_a_429_ends_the_pass_and_what_is_not_fetched_says_so():
    outcome, ledger, calls = _run([_task(A), _task(B), _task(C)], {
        _url(A): (429, {}),
        _url(B): (200, {"results": [_trade(10, 1)], "next_url": f"{_url(B)}?cursor=2"}),
        f"{_url(B)}?cursor=2": (200, {"results": []}),
        _url(C): (200, {"results": []}),
    }, workers=1)
    a, b, c = outcome.results
    # One worker: the 429 is the first answer, so nothing else is sent.
    assert outcome.stopped == "HTTP_429" and calls == [_url(A)] and outcome.requests == 1
    assert (a.state, a.reason) == (rest.COVERAGE_FAILED, "HTTP_429")
    assert (b.state, b.reason) == (c.state, c.reason) == (rest.COVERAGE_FAILED, "HTTP_429")
    assert len(ledger.reserved) == len(ledger.finished) == 1 and outcome.not_started == 2


def test_the_window_cap_the_session_budget_the_deadline_and_a_bad_next_url():
    capped, _ledger, _calls = _run([_task(A), _task(B)], {_url(A): (200, {"results": []})}, cap=1)
    assert [result.state for result in capped.results] == [rest.COVERAGE_COMPLETE, rest.COVERAGE_BUDGET]
    assert capped.stopped == "WINDOW_REQUEST_CAP"
    broke, _ledger, _calls = _run([_task(A), _task(B)], {_url(A): (200, {"results": []})}, ledger=_Ledger(budget=1))
    assert (broke.results[1].state, broke.results[1].reason, broke.stopped) == (
        rest.COVERAGE_BUDGET, "SESSION_BUDGET", "SESSION_BUDGET")
    late, _ledger, calls = _run([_task(A)], {}, deadline=NOW)
    assert late.results[0].state == rest.COVERAGE_DEADLINE and calls == [] and late.requests == 0
    evil, _ledger, _calls = _run([_task(A)], {
        _url(A): (200, {"results": [_trade(10, 1)], "next_url": "https://evil.example/v3/trades/x"})})
    assert (evil.results[0].state, evil.results[0].reason) == (rest.COVERAGE_PARTIAL, "NEXT_URL_NOT_APPROVED")
    timeout, _ledger, _calls = _run([_task(A)], {_url(A): TimeoutError("slow")})
    assert (timeout.results[0].state, timeout.results[0].reason) == (rest.COVERAGE_FAILED, "TimeoutError")
    assert timeout.statuses == {"ERR:TimeoutError": 1}


# ---- activity rows ----------------------------------------------------------------------------------------------------

def _aggregate(**values):
    base = {name: 0 for name in rest.AGGREGATE_FIELDS}
    base.update({f"premium_{seconds}": Decimal(0) for seconds in (300, 600, 1800)})
    base["latest_ns"] = None
    base.update(values)
    return base


def _row(candidate, state, coverage, aggregate=None):
    return rest.activity_row(candidate, batch_id=UUID(int=9), batch_sequence=3, session_date=SESSION, fetch_to=NOW,
                             coverage_state=state, coverage=coverage, aggregate=aggregate, result=None)


def test_a_window_is_reported_only_as_far_as_the_coverage_reaches():
    candidate = _candidate(A, 600)
    latest = rest._ns(NOW - timedelta(seconds=40))
    aggregate = _aggregate(volume_300=120, trades_300=9, premium_300=Decimal("24000"), volume_600=200, trades_600=14,
                           premium_600=Decimal("40000"), volume_1800=900, trades_1800=40,
                           premium_1800=Decimal("180000"), latest_ns=latest, conflicts=1)
    row = _row(candidate, rest.COVERAGE_COMPLETE, rest.Coverage(NOW - timedelta(minutes=12), NOW), aggregate)
    assert (row["window_5m_volume"], row["window_10m_trades"], row["window_10m_premium"]) == (120, 14, Decimal("40000"))
    assert row["window_30m_volume"] is None and row["window_30m_premium"] is None       # 12 minutes covered, not 30
    assert row["unclassified_premium"] is None and row["latest_trade_at"] == NOW - timedelta(seconds=40)
    assert row["capabilities"] == ["CHAIN_SNAPSHOT", "REST_TRADES"] and row["sources"] == ["BROAD_JUMP", "MONITORED"]
    assert row["detail"]["not_aggregated"] == {"conflicts": 1, "corrections": 0, "not_included": 0}
    assert row["window_end"] == NOW - timedelta(seconds=60)           # the windows end at the settled boundary
    assert row["detail"]["window_unknown"] == {"30m": "COVERAGE_STARTS_AFTER_WINDOW_START"}
    full = _row(candidate, rest.COVERAGE_COMPLETE, rest.Coverage(NOW - timedelta(minutes=31), NOW), aggregate)
    assert full["window_30m_volume"] == 900
    # All REST premium is unclassified: it never becomes directional flow.
    assert (full["unclassified_premium"], full["classified_fraction"]) == (Decimal("180000"), 0.0)
    assert full["ask_premium"] == full["bid_premium"] == full["inside_premium"] == Decimal(0)


def test_missing_coverage_is_null_never_zero_and_the_day_volume_is_its_own_measurement():
    candidate = _candidate(A, 600)
    for state in (rest.COVERAGE_PARTIAL, rest.COVERAGE_FAILED, rest.COVERAGE_BUDGET, rest.COVERAGE_DEADLINE):
        row = _row(candidate, state, rest.Coverage(NOW - timedelta(minutes=30), NOW - timedelta(minutes=2)),
                   _aggregate(volume_300=50, trades_300=5))
        assert row["window_5m_volume"] is None and row["window_30m_trades"] is None, state
    never = _row(candidate, rest.COVERAGE_FAILED, None)
    assert never["window_5m_volume"] is None and never["covered_from"] is None
    assert never["capabilities"] == ["CHAIN_SNAPSHOT"]
    # A covered contract without a single execution in the interval reads zero, not unknown.
    empty = _row(candidate, rest.COVERAGE_COMPLETE, rest.Coverage(NOW - timedelta(minutes=31), NOW))
    assert (empty["window_5m_volume"], empty["window_30m_trades"], empty["window_30m_premium"]) == (0, 0, Decimal(0))
    assert (never["day_volume"], never["day_volume_state"], never["open_interest"]) == (1600, "SNAPSHOT", 100000)
    assert never["day_volume_observed_at"] == T1 and never["open_interest_reference_date"] == SESSION
    quiet = _row(_candidate(A, 0), rest.COVERAGE_NO_CHANGE, rest.Coverage(NOW - timedelta(minutes=30), T0),
                 _aggregate(volume_1800=70, trades_1800=4))
    # An unchanged snapshot does not extend what was fetched: the windows are unknown, the state says why.
    assert quiet["window_30m_volume"] is None and quiet["coverage_state"] == rest.COVERAGE_NO_CHANGE
    assert quiet["detail"]["window_unknown"]["5m"] == "COVERAGE_ENDS_BEFORE_WINDOW_END"


def test_the_shadow_gates_keep_unknown_apart_from_fail():
    def row(ticker, *, volume, oi, latest_seconds=None, trades_10m=None, trades_30m=None, state="SNAPSHOT",
            expiry=date(2026, 12, 18)):
        return {"contract_ticker": ticker, "session_date": SESSION, "expiration_date": expiry, "day_volume": volume,
                "day_volume_state": state, "open_interest": oi,
                "latest_trade_at": None if latest_seconds is None else NOW - timedelta(seconds=latest_seconds),
                "window_10m_trades": trades_10m, "window_30m_trades": trades_30m}

    gates = rest.lane_shadow([
        row("PASS", volume=3000, oi=1000, latest_seconds=120),
        row("OLD", volume=3000, oi=1000, latest_seconds=1200, trades_10m=0, trades_30m=5),
        row("LOW", volume=1000, oi=1000, latest_seconds=60),
        row("STALE", volume=0, oi=1000, state="STALE_PRIOR_SESSION", latest_seconds=60),
        row("UNCOVERED", volume=3000, oi=1000),
        row("ZERO", volume=9000, oi=1000, latest_seconds=60, expiry=SESSION),
    ], fetch_to=NOW)
    o1, os_, o3 = gates["o1_participation"], gates["os_participation"], gates["o3_leg_activity"]
    assert (o1["pass"], o1["fail"], o1["unknown"], o1["contracts"]) == (1, 3, 2, ["PASS"])
    assert (os_["pass"], os_["contracts"]) == (3, ["PASS", "OLD", "ZERO"]) and os_["unknown"] == 2
    assert (o3["pass"], o3["fail"], o3["unknown"]) == (3, 1, 2)


def test_a_frozen_read_needs_exactly_one_of_a_freeze_time_or_recorded_batch_ids():
    with pytest.raises(ValueError):
        rest.load_contract_activity_cursor(None, session_date=SESSION)
    with pytest.raises(ValueError):
        rest.load_contract_activity_cursor(None, session_date=SESSION, freeze_at=NOW, batch_ids=["x"])


def test_a_pass_keeps_one_http_session_per_worker_thread_and_closes_them():
    """The single-attempt transport opens, mounts and closes a session per request; the kept session makes those
    no-ops, so a worker's requests share one connection."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    made = []

    class _Fake:
        def __init__(self):
            self.closed = False
            made.append(self)

        def close(self):
            self.closed = True

    pool = rest.SessionPool(_Fake)
    assert pool.session() is pool.session()
    barrier = threading.Barrier(2)

    def worker(_index):
        barrier.wait(timeout=5)
        return pool.session()

    with ThreadPoolExecutor(max_workers=2) as executor:
        others = list(executor.map(worker, range(2)))
    assert len({id(item) for item in others}) == 2 and len(made) == 3
    pool.close()
    assert all(item.closed for item in made)

    kept = rest._KeptSession()
    adapter = kept._session.get_adapter("https://api.massive.com/")
    with kept as session:                       # what the transport does on every request
        session.mount("https://", object())
    assert kept._session.get_adapter("https://api.massive.com/") is adapter and adapter.max_retries.total == 0
    kept.close()
