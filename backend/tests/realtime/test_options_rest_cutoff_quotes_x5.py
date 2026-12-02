"""G106 X5 / RB10: as-of-cutoff REST quotes in the Options window role (unit tests, no database, no provider).

The switch and the start check, OFF doing nothing at all, the promotion set (unique legs across sources, whole requests,
the cap, monitored legs first, streamed legs skipped), RB5's needs_stream_promotion as the source, the fetch against a
fake transport (the as-of query, a quote after the cutoff, an empty answer, a timeout, a 429 stop, a charged 503 retry,
the deadline, the budgets, the in-flight limit), the stream's 1 s cutoff mark rule, the ON building blocks (a REST mark
only from a pinned quote within 1 s; publication freshness and monitoring kept separate), the window step's statuses
without a database, its place in the window, and the window role's optional provider key."""
from __future__ import annotations

import inspect
import json
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from requests import Timeout

from realtime import advanced_options_activity_input as activity
from realtime import options_rest_cutoff_quotes as x5
from realtime.contracts import canonical_sha256

UTC = timezone.utc
SESSION = date(2026, 11, 25)
CUTOFF = datetime(2026, 11, 25, 15, 2, 30, 123456, tzinfo=UTC)
K_NS = x5.to_ns(CUTOFF)
A, B, C, D, E = (f"O:NVDA261204C00{strike}000" for strike in (150, 155, 160, 165, 170))
RB5_ON = {activity.OS_ACTIVITY_INPUT_SETTING: "ON", "REALTIME_V3_OS_PARTICIPATION": "ON"}


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    monkeypatch.delenv(x5.SETTING, raising=False)
    activity._WINDOW.update(key=None, read=None, document=None)
    x5._PROCESS.update(unavailable_said=False, partitions=set())
    yield
    activity._WINDOW.update(key=None, read=None, document=None)


def _quote(sip_ns, *, bid=1.10, ask=1.20, bid_size=5, ask_size=7, bid_exchange=316, ask_exchange=323):
    return json.dumps({"status": "OK", "request_id": "req-1", "results": [{
        "sip_timestamp": sip_ns, "sequence_number": 42, "bid_price": bid, "ask_price": ask, "bid_size": bid_size,
        "ask_size": ask_size, "bid_exchange": bid_exchange, "ask_exchange": ask_exchange}]}).encode()


def _row(age_seconds, **values):
    row = {"status": "OK", "sip_timestamp_ns": K_NS - int(round(age_seconds * 1e9)), "bid": Decimal("1.10"),
           "ask": Decimal("1.20"), "bid_size": 5, "ask_size": 7, "bid_exchange": 316, "ask_exchange": 323,
           "contract_ticker": A, "quote_id": uuid4(), "received_at": CUTOFF + timedelta(seconds=9)}
    row.update(values)
    return row


# ---- the switch and the start check ------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" record ", "RECORD"), ("On", "ON")])
def test_the_switch(raw, expected):
    environ = {} if raw is None else {x5.SETTING: raw}
    assert x5.rest_cutoff_quotes_mode(environ).value == expected


@pytest.mark.parametrize("raw", ["1", "true", "RECORDING", "SHADOW"])
def test_any_other_value_is_refused(raw):
    with pytest.raises(ValueError, match=x5.SETTING):
        x5.rest_cutoff_quotes_mode({x5.SETTING: raw})


def test_off_starts_without_reading_anything(monkeypatch):
    monkeypatch.setattr(x5, "load_policy", lambda *_a, **_k: pytest.fail("OFF read the policy"))
    assert x5.prepare_rest_cutoff_quotes({}) is x5.RestCutoffQuotesMode.OFF
    assert x5.prepare_rest_cutoff_quotes({x5.SETTING: "off"}) is x5.RestCutoffQuotesMode.OFF


def test_on_is_refused_at_start_because_it_is_not_built():
    with pytest.raises(ValueError, match="not built"):
        x5.prepare_rest_cutoff_quotes({x5.SETTING: "ON", **RB5_ON, "POLYGON_API_KEY": "k"})


def test_record_needs_rb5_and_the_window_roles_provider_key():
    with pytest.raises(ValueError, match="REALTIME_V3_OS_ACTIVITY_INPUT"):
        x5.prepare_rest_cutoff_quotes({x5.SETTING: "RECORD", "POLYGON_API_KEY": "k"})
    # (r190: OS participation is permanent since r189, so the "participation OFF" refusal can no longer occur; the
    # activity-input refusal above still guards RB5.)
    with pytest.raises(ValueError, match="provider-key-file"):
        x5.prepare_rest_cutoff_quotes({x5.SETTING: "RECORD", **RB5_ON})
    # The health probe checks the setting without the key file.
    assert x5.prepare_rest_cutoff_quotes({x5.SETTING: "RECORD", **RB5_ON},
                                         require_provider_key=False) is x5.RestCutoffQuotesMode.RECORD
    assert x5.prepare_rest_cutoff_quotes({x5.SETTING: "RECORD", **RB5_ON, "POLYGON_API_KEY": "k"}) is (
        x5.RestCutoffQuotesMode.RECORD)


@pytest.mark.parametrize("raw", ["99", "5001", "abc", "-5", "2,400"])
def test_a_session_ceiling_out_of_range_is_refused(raw):
    with pytest.raises(ValueError, match=x5.SESSION_REQUEST_CEILING_ENV):
        x5.prepare_rest_cutoff_quotes({x5.SETTING: "RECORD", **RB5_ON, "POLYGON_API_KEY": "k",
                                       x5.SESSION_REQUEST_CEILING_ENV: raw})


def test_the_session_ceiling_default_and_override():
    policy = x5.load_policy()
    assert x5.session_request_ceiling(policy, {}) == 2400
    assert x5.session_request_ceiling(policy, {x5.SESSION_REQUEST_CEILING_ENV: "3000"}) == 3000


def test_the_policy_file_is_pinned_by_its_content():
    policy = x5.load_policy()
    document = json.loads(x5.POLICY_PATH.read_text(encoding="utf-8"))
    assert policy.sha256 == canonical_sha256(document) and policy.version == "options-rest-cutoff-quotes-v1"
    assert (policy.max_unique_contracts, policy.workers, policy.max_requests_per_window) == (20, 6, 30)
    assert (policy.fetch_seconds, policy.request_timeout_seconds, policy.latest_start_after_cutoff_seconds) == (4, 3, 120)
    assert policy.maximum_mark_age_seconds == 1 and policy.record_ages == (1, 5, 15)
    assert policy.retry_statuses == frozenset({500, 502, 503, 504}) and policy.retry_attempts == 2
    assert 429 in policy.stop_statuses and policy.priority == x5.SOURCES


@pytest.mark.parametrize("change", [
    lambda document: document["cutoff_mark"].update(maximum_age_seconds=5),     # keep the stream's 1 s
    lambda document: document["promotion"].update(priority=["NEEDS_STREAM_PROMOTION", "MONITORED", "CHAIN_ONLY"]),
    lambda document: document.update(applied=True),
    lambda document: document["fetch"].update(workers=12),
    lambda document: document["fetch"].update(stop_on_status=[503]),
    lambda document: document.update(record_ages_seconds=[5, 15]),
])
def test_a_policy_that_changes_the_rules_is_refused(change):
    document = json.loads(x5.POLICY_PATH.read_text(encoding="utf-8"))
    change(document)
    with pytest.raises(ValueError):
        x5.policy_from_document(document)


# ---- OFF -----------------------------------------------------------------------------------------------------------------

class _Untouchable:
    def __getattr__(self, name):
        raise AssertionError(f"OFF touched the provider ({name})")


def test_off_returns_at_once_touching_nothing():
    lines = []
    for environ in ({}, {x5.SETTING: ""}, {x5.SETTING: "OFF"}, {x5.SETTING: "invalid"}):
        assert x5.run_window_rest_cutoff_quotes(_Untouchable(), _Untouchable(), window_id=uuid4(), environ=environ,
                                                emit=lambda *args: lines.append(args)) is None
    assert lines == []


def test_on_never_acts_if_it_got_past_the_start():
    lines = []
    result = x5.run_window_rest_cutoff_quotes(_Untouchable(), SimpleNamespace(cutoff=CUTOFF), environ={x5.SETTING: "ON"},
                                              emit=lambda event, document: lines.append(document))
    assert result == {"status": "ON_NOT_BUILT"} and lines[0]["status"] == "ON_NOT_BUILT"


# ---- the promotion set ---------------------------------------------------------------------------------------------------

def _request(source, *legs, weight=1, ratio=None, key=None):
    return x5.PromotionRequest(source, key or f"{source}:{'+'.join(legs)}", tuple(legs), weight, ratio)


def test_unique_legs_are_counted_once_across_sources():
    built = x5.build_promotion_set([
        _request(x5.SOURCE_PROMOTION, A, ratio=9.0), _request(x5.SOURCE_CHAIN_ONLY, A),
        _request(x5.SOURCE_CHAIN_ONLY, B), _request(x5.SOURCE_PROMOTION, C, ratio=4.0),
    ], bound=(), cap=20)
    assert built.contracts == (A, C, B)
    assert built.sources[A] == (x5.SOURCE_PROMOTION, x5.SOURCE_CHAIN_ONLY) and built.sources[B] == (x5.SOURCE_CHAIN_ONLY,)
    assert len(built.admitted) == 4 and built.dropped == ()


def test_twenty_contracts_are_not_twenty_two_leg_packages():
    legs = [f"O:SPY261218C00{700 + index:03d}000" for index in range(30)]
    requests = [_request(x5.SOURCE_PROMOTION, legs[2 * index], legs[2 * index + 1], ratio=30.0 - index)
                for index in range(15)]
    built = x5.build_promotion_set(requests, bound=(), cap=20)
    assert len(built.contracts) == 20 and len(built.admitted) == 10
    assert [reason for _request_, reason in built.dropped] == ["UNIQUE_CONTRACT_CAP"] * 5
    assert built.document()["dropped"] == {"UNIQUE_CONTRACT_CAP": 5}


def test_a_request_is_admitted_whole_or_not_at_all():
    built = x5.build_promotion_set([
        _request(x5.SOURCE_PROMOTION, A, B, ratio=9.0), _request(x5.SOURCE_PROMOTION, C, D, E, ratio=8.0),
        _request(x5.SOURCE_PROMOTION, C, ratio=1.0),
    ], bound=(), cap=3)
    assert built.contracts == (A, B, C)                       # the three-leg package did not fit; the single leg did
    assert [(request.legs, reason) for request, reason in built.dropped] == [((C, D, E), "UNIQUE_CONTRACT_CAP")]


def test_monitored_legs_are_reserved_first():
    built = x5.build_promotion_set([
        _request(x5.SOURCE_PROMOTION, A, weight=5, ratio=50.0), _request(x5.SOURCE_PROMOTION, B, ratio=40.0),
        _request(x5.SOURCE_MONITORED, C, D, key="PACKAGE:1"),
    ], bound=(), cap=3)
    assert built.contracts == (C, D, A) and built.sources[C] == (x5.SOURCE_MONITORED,)
    assert [request.legs for request, _reason in built.dropped] == [(B,)]


def test_a_streamed_leg_needs_no_rest_quote_and_does_not_count():
    built = x5.build_promotion_set([
        _request(x5.SOURCE_MONITORED, A, B), _request(x5.SOURCE_PROMOTION, C), _request(x5.SOURCE_PROMOTION, D),
    ], bound=(A, D.lower()), cap=2)
    assert built.contracts == (B, C)
    assert [(request.legs, reason) for request, reason in built.dropped] == [((D,), "ALL_LEGS_STREAMED")]


def test_signals_wanting_one_contract_merge_and_rank_by_how_many_want_it():
    built = x5.build_promotion_set([
        _request(x5.SOURCE_PROMOTION, B, ratio=30.0, key="OS:b"),
        *[_request(x5.SOURCE_PROMOTION, A, ratio=ratio, key="OS:a") for ratio in (4.0, 6.0, 5.0)],
    ], bound=(), cap=1)
    assert built.contracts == (A,) and built.admitted[0].weight == 3 and built.admitted[0].ratio == 6.0


def test_the_order_is_deterministic():
    requests = [_request(x5.SOURCE_PROMOTION, ticker, ratio=3.0) for ticker in (E, C, A, D, B)]
    first = x5.build_promotion_set(requests, bound=(), cap=3)
    second = x5.build_promotion_set(list(reversed(requests)), bound=(), cap=3)
    assert first.contracts == second.contracts == (A, B, C)


# ---- RB5 names the contracts ---------------------------------------------------------------------------------------------

def test_rb5_needs_stream_promotion_becomes_the_windows_request_and_is_only_read():
    import test_os_activity_input_rb5 as rb5
    from realtime.advanced_options_os_participation import contract_participation

    stream = contract_participation([rb5._stream(rb5.STREAMED, 2, volume=900)], rb5.CUTOFF)
    cursor = rb5._Cursor((4, 7, rb5.CUTOFF - timedelta(minutes=2)), [rb5._row(rb5.BROAD, volume=9000, oi=500)])
    rows, identity = activity.apply_os_activity_input(
        cursor, rb5._plan(), stream, rb5._signals(), evaluate=rb5._evaluate(),
        is_bound=lambda ticker: ticker != rb5.BROAD, environ={rb5.SETTING: "RECORD"})
    key, document = activity._WINDOW["key"], dict(activity._WINDOW["document"])
    requests, state = x5.rb5_promotion_requests(UUID(int=5), rb5.CUTOFF)
    assert [(request.source, request.legs, request.ratio) for request in requests] == [
        (x5.SOURCE_PROMOTION, (rb5.BROAD,), 18.0)]
    assert state == {"status": "OK", "count": 1, "listed": 1, "truncated": False}
    # Reading changed nothing RB5 keeps, and the lanes' rows and identity are RB5's own (RECORD: today's rows).
    assert activity._WINDOW["key"] == key and activity._WINDOW["document"] == document
    assert set(rows) == {rb5.STREAMED} and identity is None
    # Another window, or another cohort, is never read.
    assert x5.rb5_promotion_requests(UUID(int=5), rb5.CUTOFF + timedelta(minutes=5))[0] == ()
    assert x5.rb5_promotion_requests(UUID(int=6), rb5.CUTOFF)[1] == {"status": "NO_RB5_DOCUMENT"}


def test_the_chain_only_hook_is_empty_while_the_os_chain_price_switch_is_off(monkeypatch):
    monkeypatch.delenv("REALTIME_V3_OS_CHAIN_PRICE", raising=False)
    assert x5.chain_only_requests(SimpleNamespace()) == ((), {"status": "OFF"})


# ---- the fetch -----------------------------------------------------------------------------------------------------------

class _Fake:
    """`answers[ticker]` = responses in order: bytes (200 body), an int (that HTTP status), or an exception."""

    def __init__(self, answers, *, budget=None, clock=None, pause=0.0):
        self.answers = {ticker: list(values) for ticker, values in answers.items()}
        self.budget, self.calls, self.reserved, self.finished = budget, [], [], []
        self.now = [CUTOFF + timedelta(seconds=8)]
        self.clock = clock or (lambda: self.now[0])
        self.pause, self.lock, self.active, self.peak = pause, threading.Lock(), 0, 0

    def http(self, url, params):
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.calls.append((url, dict(params)))
            answer = self.answers[url.rsplit("/", 1)[1]].pop(0)
        if self.pause:
            time.sleep(self.pause)
        with self.lock:
            self.active -= 1
        requested = received = self.clock()
        if isinstance(answer, BaseException):
            return None, b"", answer, requested, received
        if isinstance(answer, int):
            return answer, b'{"status":"ERROR"}', None, requested, received
        return 200, answer, None, requested, received

    def reserve(self, attempts):
        tokens = []
        for attempt in attempts:
            if self.budget is not None and len(self.reserved) >= self.budget:
                break
            self.reserved.append(attempt)
            tokens.append((uuid4(), self.clock()))
        return tokens

    def finish(self, finished):
        self.finished.extend(finished)

    def run(self, contracts, *, cap=30, workers=6, deadline=None):
        return x5.fetch_cutoff_quotes(
            contracts, cutoff=CUTOFF, http=self.http, reserve=self.reserve, finish=self.finish, clock=self.clock,
            deadline=deadline or CUTOFF + timedelta(seconds=12), request_cap=cap, workers=workers)


def test_the_request_is_the_newest_quote_at_or_before_the_cutoff():
    assert K_NS == 1795618950123456000
    url, params = x5.quotes_request(A.lower(), CUTOFF)
    assert url == f"https://api.massive.com/v3/quotes/{A.lower()}"
    assert params == {"timestamp.lte": "1795618950123456000", "order": "desc", "sort": "timestamp", "limit": "1"}
    fake = _Fake({A: [_quote(K_NS - 400_000_000)]})
    report = fake.run([A])
    assert fake.calls == [(f"https://api.massive.com/v3/quotes/{A}", params)]
    (outcome,) = report.outcomes
    assert outcome.status == "OK" and outcome.attempts == 1 and outcome.provider_request_id == "req-1"
    assert (outcome.bid, outcome.ask, outcome.bid_size, outcome.ask_size) == (Decimal("1.1"), Decimal("1.2"), 5, 7)
    assert outcome.quote_at <= CUTOFF and x5.quote_age_seconds(outcome.as_row(), CUTOFF) == 0.4
    assert len(fake.finished) == 1 and fake.finished[0][2] is outcome


def test_a_quote_after_the_cutoff_is_rejected_even_by_one_nanosecond():
    fake = _Fake({A: [_quote(K_NS + 1)], B: [_quote(K_NS)]})
    after, at = fake.run([A, B]).outcomes
    assert after.status == "REJECTED_AFTER_CUTOFF" and after.reason == "MARKET_TIME_AFTER_CUTOFF"
    assert x5.cutoff_mark_reasons(after.as_row(), cutoff=CUTOFF, maximum_age_seconds=1) == (
        "REST_QUOTE_REJECTED_AFTER_CUTOFF",)
    assert at.status == "OK" and x5.cutoff_mark_reasons(at.as_row(), cutoff=CUTOFF, maximum_age_seconds=1) == ()


def test_an_empty_answer_is_an_explicit_empty_result():
    fake = _Fake({A: [json.dumps({"status": "OK", "request_id": "r", "results": []}).encode()],
                  B: [json.dumps({"status": "OK"}).encode()], C: [b"not json"]})
    empty, missing, broken = fake.run([A, B, C]).outcomes
    assert (empty.status, empty.provider_request_id) == ("EMPTY", "r") and missing.status == "EMPTY"
    assert (broken.status, broken.reason) == ("INVALID", "UNREADABLE_JSON")


def test_a_timeout_leaves_an_explicit_result_without_stalling_the_others():
    fake = _Fake({A: [Timeout("read timed out")], B: [_quote(K_NS - 1)]})
    timed_out, quoted = fake.run([A, B]).outcomes
    assert (timed_out.status, timed_out.attempts) == ("TIMEOUT", 1) and quoted.status == "OK"
    assert x5.cutoff_mark_reasons(timed_out.as_row(), cutoff=CUTOFF, maximum_age_seconds=1) == ("REST_QUOTE_TIMEOUT",)


def test_a_429_stops_scheduling_at_once():
    fake = _Fake({ticker: [429] if ticker == A else [_quote(K_NS - 1)] for ticker in (A, B, C, D, E)})
    report = fake.run([A, B, C, D, E], workers=1)
    assert report.stopped == "HTTP_429" and report.requests == 1 and len(fake.calls) == 1
    assert [outcome.status for outcome in report.outcomes] == ["HTTP_429"] + ["NOT_FETCHED_RATE_LIMIT"] * 4
    assert report.not_started == 4 and [outcome.attempts for outcome in report.outcomes] == [1, 0, 0, 0, 0]


def test_a_503_is_retried_once_and_every_attempt_is_charged():
    fake = _Fake({A: [503, _quote(K_NS - 2_000_000_000)], B: [503, 502]})
    report = fake.run([A, B])
    retried, failed = report.outcomes
    assert (retried.status, retried.attempts, len(retried.ledger_request_ids)) == ("OK", 2, 2)
    assert (failed.status, failed.attempts, len(failed.ledger_request_ids)) == ("HTTP_502", 2, 2)
    assert report.requests == 4 and report.retries == 2 and len(fake.reserved) == 4 and len(fake.finished) == 4
    assert sorted(attempt.attempt for attempt in fake.reserved) == [1, 1, 2, 2]
    assert report.statuses == {"200": 1, "502": 1, "503": 2}


def test_the_deadline_ends_scheduling():
    fake = _Fake({ticker: [_quote(K_NS - 1)] for ticker in (A, B, C, D)})
    original = fake.http

    def slow(url, params):
        answer = original(url, params)
        fake.now[0] = CUTOFF + timedelta(seconds=30)          # the first answers land after the deadline
        return answer

    fake.http = slow
    report = fake.run([A, B, C, D], workers=2)
    assert report.stopped == "DEADLINE" and report.requests == 2
    assert [outcome.status for outcome in report.outcomes] == ["OK", "OK", "NOT_FETCHED_DEADLINE",
                                                               "NOT_FETCHED_DEADLINE"]


def test_the_session_budget_and_the_window_cap_end_scheduling():
    fake = _Fake({ticker: [_quote(K_NS - 1)] for ticker in (A, B, C, D, E)}, budget=2)
    report = fake.run([A, B, C, D, E], workers=6)
    assert report.stopped == "SESSION_BUDGET" and report.requests == 2
    assert [outcome.status for outcome in report.outcomes][2:] == ["NOT_FETCHED_BUDGET"] * 3
    capped = _Fake({ticker: [_quote(K_NS - 1)] for ticker in (A, B, C, D, E)}).run([A, B, C, D, E], cap=3, workers=1)
    assert capped.stopped == "WINDOW_REQUEST_CAP" and capped.requests == 3
    assert [outcome.status for outcome in capped.outcomes][3:] == ["NOT_FETCHED_BUDGET"] * 2


def test_at_most_six_requests_are_in_flight():
    tickers = [f"O:SPY261218C00{700 + index:03d}000" for index in range(20)]
    fake = _Fake({ticker: [_quote(K_NS - 1)] for ticker in tickers}, pause=0.02)
    report = fake.run(tickers, workers=6)
    assert fake.peak <= 6 and report.max_in_flight == 6 and all(item.status == "OK" for item in report.outcomes)


# ---- the cutoff mark rule ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("values,reasons", [
    ({"sip_timestamp_ns": K_NS}, ()),
    ({"sip_timestamp_ns": K_NS - 1_000_000_000}, ()),                          # exactly 1 s: the stream admits it
    ({"sip_timestamp_ns": K_NS - 1_000_000_001}, ("REST_QUOTE_STALE",)),
    ({"sip_timestamp_ns": K_NS + 1}, ("REST_QUOTE_AFTER_CUTOFF",)),
    ({"ask": Decimal("1.00")}, ("REST_QUOTE_CROSSED_OR_NONPOSITIVE",)),
    ({"bid": Decimal("0")}, ("REST_QUOTE_CROSSED_OR_NONPOSITIVE",)),
    ({"ask_size": 0}, ("REST_QUOTE_CROSSED_OR_NONPOSITIVE",)),
    ({"bid_exchange": None}, ("REST_QUOTE_ONE_SIDED_OR_INVALID",)),
    ({"status": "EMPTY"}, ("REST_QUOTE_EMPTY",)),
    ({"status": "NOT_FETCHED_BUDGET"}, ("REST_QUOTE_NOT_FETCHED_BUDGET",)),
])
def test_the_cutoff_mark_rule_is_the_streams_one_second(values, reasons):
    assert x5.cutoff_mark_reasons(_row(0.5, **values), cutoff=CUTOFF, maximum_age_seconds=1) == reasons


# ---- ON building blocks --------------------------------------------------------------------------------------------------

def test_a_rest_mark_comes_only_from_a_pinned_quote_within_one_second():
    policy = x5.load_policy()
    pin = "a" * 64
    mark, reasons = x5.rest_cutoff_mark(_row(0.9), cutoff=CUTOFF, selection_sha256=pin, policy=policy)
    assert reasons == () and mark.mark_source == "REST_AS_OF_CUTOFF" and mark.midpoint == Decimal("1.15")
    assert mark.market_time <= CUTOFF and mark.selection_sha256 == pin and mark.policy_sha256 == policy.sha256
    stale, why = x5.rest_cutoff_mark(_row(4.0), cutoff=CUTOFF, selection_sha256=pin, policy=policy)
    assert stale is None and why == ("REST_QUOTE_STALE",)                      # a 5 s or 15 s quote is RECORD only
    unpinned, why = x5.rest_cutoff_mark(_row(0.9, quote_id=None), cutoff=CUTOFF, selection_sha256=pin, policy=policy)
    assert unpinned is None and why == ("REST_QUOTE_NOT_PINNED",)
    row = _row(0.2)
    first, _ = x5.rest_cutoff_mark(row, cutoff=CUTOFF, selection_sha256=pin, policy=policy)
    again, _ = x5.rest_cutoff_mark(row, cutoff=CUTOFF, selection_sha256=pin, policy=policy)
    other, _ = x5.rest_cutoff_mark(row, cutoff=CUTOFF, selection_sha256="b" * 64, policy=policy)
    assert first.evidence_id == again.evidence_id and first.evidence_id != other.evidence_id   # the pin is identity


def test_publication_freshness_and_monitoring_stay_separate_from_the_cutoff_mark():
    mark, _ = x5.rest_cutoff_mark(_row(0.1), cutoff=CUTOFF, selection_sha256="c" * 64, policy=x5.load_policy())
    assert x5.rest_mark_publication_hold(mark) == (x5.HOLD_FRESHNESS, x5.HOLD_MONITORING)
    assert x5.rest_mark_publication_hold(mark, freshness_evaluated=True) == (x5.HOLD_MONITORING,)
    assert x5.rest_mark_publication_hold(mark, freshness_evaluated=True, monitoring_available=True) == ()
    assert x5.rest_mark_publication_hold(None) == ()


# ---- the window step without a database ---------------------------------------------------------------------------------

class _Provider:
    def __init__(self, missing=(), fail=False):
        self.missing, self.fail, self.statements = list(missing), fail, []

    def transaction(self, *_args, **_kwargs):
        if self.fail:
            raise RuntimeError("database unavailable")
        provider = self

        class _Unit:
            def __enter__(self):
                return SimpleNamespace(cursor=_Cursor(provider))

            def __exit__(self, *_exc):
                return False

        return _Unit()


class _Cursor:
    def __init__(self, provider):
        self.provider, self.rows = provider, []

    def execute(self, sql, params=None):
        self.provider.statements.append(sql)
        self.rows = [{"name": name} for name in self.provider.missing] if "to_regclass" in sql else []

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None


def _plan():
    budget = SimpleNamespace(authorization_reference="AUTH", provider_authorization_reference="AUTH",
                             authorized_until=CUTOFF + timedelta(hours=5))
    return SimpleNamespace(
        cutoff=CUTOFF, control_plane=SimpleNamespace(session_date=SESSION, cohort_id=UUID(int=5),
                                                     provider_budget=budget),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=())))


RECORD = {x5.SETTING: "RECORD", **RB5_ON, "POLYGON_API_KEY": "secret-key"}


def test_without_migration_058_the_step_says_so_once_and_fetches_nothing():
    lines = []
    provider = _Provider(missing=list(x5.TABLES))
    for _ in range(2):
        result = x5.run_window_rest_cutoff_quotes(
            provider, _plan(), window_id=uuid4(), environ=RECORD, clock=lambda: CUTOFF + timedelta(seconds=8),
            transport_factory=lambda *_a, **_k: pytest.fail("fetched without the tables"),
            emit=lambda event, document: lines.append((event, document)))
        assert result["status"] == "UNAVAILABLE"
    assert [event for event, _document in lines] == [x5.UNAVAILABLE_EVENT]
    assert lines[0][1]["reason"] == "MIGRATION_058_g106_option_rest_cutoff_quotes_NOT_APPLIED"


def test_before_the_cutoff_nothing_is_read_fetched_or_pinned():
    lines, provider = [], _Provider()
    result = x5.run_window_rest_cutoff_quotes(
        provider, _plan(), environ=RECORD, clock=lambda: CUTOFF - timedelta(seconds=1),
        emit=lambda event, document: lines.append(document))
    assert result["status"] == "BEFORE_CUTOFF" and provider.statements == []


def test_a_failure_is_a_line_and_a_fault_never_an_error_and_never_the_key():
    lines, faults = [], []
    result = x5.run_window_rest_cutoff_quotes(
        _Provider(fail=True), _plan(), window_id=uuid4(), environ=RECORD, clock=lambda: CUTOFF + timedelta(seconds=8),
        emit=lambda event, document: lines.append((event, document)), fault=lambda **kwargs: faults.append(kwargs))
    assert result["status"] == "FAILED" and "database unavailable" in result["reason"]
    assert lines[0][1]["status"] == "FAILED" and faults[0]["kind"] == x5.FAILED_FAULT
    assert "secret-key" not in json.dumps([lines, faults], default=str)


def test_an_empty_promotion_set_fetches_nothing(monkeypatch):
    stored = {}
    monkeypatch.setattr(x5._WindowStep, "store", lambda self, promotion_set, report, **kwargs: stored.update(
        contracts=promotion_set.contracts, requests=report.requests) or {
        "status": "PINNED", "pin": {"quotes": 0}, "seconds": 0.0, "session_requests_reserved": None})
    lines = []
    result = x5.run_window_rest_cutoff_quotes(
        _Provider(), _plan(), window_id=uuid4(), environ=RECORD, clock=lambda: CUTOFF + timedelta(seconds=8),
        transport_factory=lambda *_a, **_k: pytest.fail("fetched with nothing to fetch"),
        emit=lambda event, document: lines.append(document))
    assert result["status"] == "PINNED" and stored == {"contracts": (), "requests": 0}
    (line,) = lines
    assert line["coverage"]["contracts"] == 0 and line["promotion"]["sources"]["rb5"] == {"status": "NO_RB5_DOCUMENT"}
    assert line["promotion"]["sources"]["chain_only"] == {"status": "OFF"}


def test_migration_058_is_the_next_realtime_migration_without_grants_and_the_registry_lists_its_relations():
    from realtime.equity_live024_compatibility import POST024_RELATIONS
    from realtime.migrations import V2_MIGRATIONS_DIR, load_realtime_migrations, plan_realtime_migrations
    from realtime.relation_registry import PARTITION_POLICY_SEEDS, RELATIONS, grants
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    migrations = load_realtime_migrations(V2_MIGRATIONS_DIR)
    migration = next(item for item in migrations if item.sequence == 58)
    # The realtime sequence's 058; backend/migrations/058_option_detector_management_status.sql is another sequence.
    assert migration.version == "058_g106_option_rest_cutoff_quotes" == x5.MIGRATION
    assert migration.path.parent.name == "sql_v2"
    applied = {item.version: item.checksum_sha256 for item in migrations if item.sequence <= 57}
    plan = plan_realtime_migrations(EXPECTED_V2_DATABASE_NAME, applied, migrations)
    assert [item.version for item in plan.pending] == ["058_g106_option_rest_cutoff_quotes"]
    for name in x5.TABLES:
        assert f"CREATE TABLE {name} (" in migration.sql and name in POST024_RELATIONS
        spec = RELATIONS[name]
        assert (spec.domain, spec.retention, spec.partitioned, spec.writes, spec.delete, spec.api) == (
            "options", "HOT_TTL", True, "APPEND", False, True)
        assert grants()[name] == {"SELECT": ("app", "api"), "INSERT": ("app",), "UPDATE": ("app",)}
        assert PARTITION_POLICY_SEEDS[name] == ("DAILY", "HOT_TTL", "CALENDAR_DAYS", 14)
        assert f"('{name}', 'DAILY', 'session_date', 'date', 'HOT_TTL', 'CALENDAR_DAYS', 14," in migration.sql
        assert f"trg_{name.replace('.', '_')}_immutable" in migration.sql
    assert migration.sql.count("PARTITION BY RANGE (session_date)") == 2
    assert "REFERENCES" not in migration.sql and "SELECT rt.ensure_partitions" not in migration.sql
    assert not [line for line in migration.sql.splitlines() if line.strip().upper().startswith(("GRANT", "REVOKE"))]


def test_a_late_window_pins_explicit_not_fetched_outcomes(monkeypatch):
    activity._WINDOW.update(key=(str(UUID(int=5)), CUTOFF.isoformat(), ("NVDA",)), document={
        "status": "OK", "needs_stream_promotion_count": 1, "needs_stream_promotion": [{"contract": A, "ratio": 9.0}]})
    stored = {}
    monkeypatch.setattr(x5._WindowStep, "store", lambda self, promotion_set, report, **kwargs: stored.update(
        statuses=[outcome.status for outcome in report.outcomes]) or {
        "status": "PINNED", "pin": {}, "seconds": 0.0, "session_requests_reserved": None})
    x5.run_window_rest_cutoff_quotes(
        _Provider(), _plan(), environ=RECORD, clock=lambda: CUTOFF + timedelta(seconds=121),
        transport_factory=lambda *_a, **_k: pytest.fail("fetched for a late window"), emit=lambda *_a: None)
    assert stored == {"statuses": ["NOT_FETCHED_LATE_START"]}


# ---- the window, the setting line, the launcher --------------------------------------------------------------------------

def test_the_window_runs_the_step_after_its_first_assembly_and_before_the_plan_freezes():
    from realtime import advanced_options_p8_window as window

    source = inspect.getsource(window.build_and_run_p8_serial_window)
    preflight = source.index("native_candidate,\n    ).preflight()")
    step = source.index("run_window_rest_cutoff_quotes(provider, native_candidate, window_id=binding.window_id, "
                        "preflight=native_preflight)")
    freeze = source.index("native_plan = freeze_advanced_options_native_input_plan(")
    assert preflight < source.index('_stop_checkpoint(stop_requested, "NATIVE_PREFLIGHT")') < step < freeze


def test_the_setting_line_names_the_policy_and_never_the_key():
    lines = []
    x5.log_rest_cutoff_quotes_setting(x5.RestCutoffQuotesMode.RECORD, emit=lambda event, document: lines.append(
        (event, document)), environ=RECORD)
    ((event, document),) = lines
    assert event == x5.SETTING_EVENT and document["policy_sha256"] == x5.load_policy().sha256
    assert document["session_request_ceiling"] == 2400 and "secret-key" not in json.dumps(document, default=str)
    x5.log_rest_cutoff_quotes_setting(x5.RestCutoffQuotesMode.OFF, emit=lambda *args: lines.append(args))
    assert len(lines) == 1


def test_the_window_service_start_refuses_on_and_an_incomplete_record_and_logs_the_setting(monkeypatch, capsys):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    start = ["--docker-service-kind", "WINDOW", "--continuous"]
    monkeypatch.setenv(x5.SETTING, "ON")
    with pytest.raises(ValueError, match="not built"):
        cli._docker_service_main(start)
    monkeypatch.setenv(x5.SETTING, "RECORD")
    monkeypatch.delenv("POLYGON_API_KEY", raising=False)
    with pytest.raises(ValueError, match=activity.OS_ACTIVITY_INPUT_SETTING):
        cli._docker_service_main(start)
    for name, value in RB5_ON.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match="provider-key-file"):
        cli._docker_service_main(start)
    monkeypatch.setenv("POLYGON_API_KEY", "secret-key")
    capsys.readouterr()
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(start)
    lines = [line for line in capsys.readouterr().err.splitlines() if line.startswith(x5.SETTING_EVENT + " ")]
    assert len(lines) == 1 and json.loads(lines[0].split(" ", 1)[1])["mode"] == "RECORD"
    assert "secret-key" not in lines[0]
    monkeypatch.setenv(x5.SETTING, "OFF")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(start)
    assert not [line for line in capsys.readouterr().err.splitlines() if line.startswith(x5.SETTING_EVENT)]


def test_the_window_role_may_take_the_provider_key_only_from_its_file(tmp_path):
    from scripts import run_realtime_v2_container as container

    app, key = tmp_path / "app", tmp_path / "key"
    app.write_text("app-dsn", encoding="utf-8")
    key.write_text("provider-key", encoding="utf-8")
    keyless = container.parse_args(["--component", "options-p8-window", "--app-dsn-file", str(app), "--", "python"])
    assert set(keyless.secret_paths) == {"app_dsn"}
    assert container.child_environment("options-p8-window", keyless.secret_paths, {"PATH": "p"}) == {
        "PATH": "p", "REALTIME_V2_APP_DSN": "app-dsn"}                          # exactly as before
    keyed = container.parse_args(["--component", "options-p8-window", "--app-dsn-file", str(app),
                                  "--provider-key-file", str(key), "--", "python"])
    assert container.child_environment("options-p8-window", keyed.secret_paths, {"PATH": "p"}) == {
        "PATH": "p", "REALTIME_V2_APP_DSN": "app-dsn", "POLYGON_API_KEY": "provider-key"}
    with pytest.raises(RuntimeError, match="secret file"):                       # never an ambient key
        container.child_environment("options-p8-window", keyless.secret_paths, {"POLYGON_API_KEY": "ambient"})
    with pytest.raises(SystemExit):                                              # still required: the app DSN
        container.parse_args(["--component", "options-p8-window", "--provider-key-file", str(key), "--", "python"])
    for component in ("options-p8-flow", "options-p8-market-state", "bridge"):  # the others stay exact
        with pytest.raises(SystemExit):
            container.parse_args(["--component", component, "--app-dsn-file", str(app),
                                  "--provider-key-file", str(key), "--", "python"])
