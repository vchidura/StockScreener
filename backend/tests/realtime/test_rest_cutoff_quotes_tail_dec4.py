"""r207 route item 1 (Dec 4 2026): the X5 quotes step's tail - REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES_TAIL. No database,
never the provider: the window step runs the REAL single-attempt transport over a fake HTTP session that sleeps an
injected latency (and raises a read timeout when the socket timeout it is given is shorter), with the ledger and the
store replaced by recorders.

The switch, its budget and the start check; OFF exactly as before (no key, same outcomes, same requests); RECORD = OFF
plus the `fetch.tail` measurements; ON cuts the slow request at the budget as TIMEOUT, never adds a request, and the
step returns at the budget instead of waiting for it; the Dec 3 14:58 window's numbers through `tail_document`."""
from __future__ import annotations

import json
import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from requests.exceptions import ReadTimeout

from options.data.polygon_http import SingleAttemptPolygonHttpTransport
from realtime import acquisition_ledger, provider_budget
from realtime import advanced_options_activity_input as activity
from realtime import options_rest_cutoff_quotes as x5

UTC = timezone.utc
RB5_ON = {activity.OS_ACTIVITY_INPUT_SETTING: "ON", "REALTIME_V3_OS_PARTICIPATION": "ON"}
RECORD = {x5.SETTING: "RECORD", **RB5_ON, "POLYGON_API_KEY": "secret-key"}
TICKERS = [f"O:NVDA261218C00{150 + index:03d}000" for index in range(12)]
SLOW = TICKERS[7]


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    for name in (x5.SETTING, x5.TAIL_SETTING, x5.TAIL_SECONDS_ENV):
        monkeypatch.delenv(name, raising=False)
    activity._WINDOW.update(key=None, read=None, document=None)
    x5._PROCESS.update(unavailable_said=False, partitions=set())
    yield
    activity._WINDOW.update(key=None, read=None, document=None)


# ---- the switch, the budget, the start check, the setting line -----------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" record ", "RECORD"), ("On", "ON")])
def test_the_switch(raw, expected):
    environ = {} if raw is None else {x5.TAIL_SETTING: raw}
    assert x5.tail_mode(environ).value == expected


@pytest.mark.parametrize("raw", ["yes", "1", "CUT"])
def test_any_other_value_is_refused(raw):
    with pytest.raises(ValueError, match=x5.TAIL_SETTING):
        x5.tail_mode({x5.TAIL_SETTING: raw})


@pytest.mark.parametrize("raw,expected", [(None, 1.0), (" ", 1.0), ("0.5", 0.5), ("2.25", 2.25), ("3.5", 3.5)])
def test_the_budget(raw, expected):
    assert x5.tail_seconds({} if raw is None else {x5.TAIL_SECONDS_ENV: raw}) == expected


@pytest.mark.parametrize("raw", ["0.4", "3.6", "4", "abc", "nan", "inf", "-1"])
def test_a_budget_outside_half_a_second_to_three_and_a_half_is_refused(raw):
    with pytest.raises(ValueError, match=x5.TAIL_SECONDS_ENV):
        x5.tail_seconds({x5.TAIL_SECONDS_ENV: raw})


def test_the_start_check():
    # Unset: X5's start check exactly as before (OFF stays OFF, RECORD stays RECORD).
    assert x5.prepare_rest_cutoff_quotes({}) is x5.RestCutoffQuotesMode.OFF
    assert x5.prepare_rest_cutoff_quotes(RECORD) is x5.RestCutoffQuotesMode.RECORD
    for tail in ("RECORD", "ON"):
        assert x5.prepare_rest_cutoff_quotes({**RECORD, x5.TAIL_SETTING: tail}) is x5.RestCutoffQuotesMode.RECORD
        with pytest.raises(ValueError, match="needs REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES=RECORD"):
            x5.prepare_rest_cutoff_quotes({x5.TAIL_SETTING: tail})
    with pytest.raises(ValueError, match=x5.TAIL_SETTING):
        x5.prepare_rest_cutoff_quotes({**RECORD, x5.TAIL_SETTING: "maybe"})
    with pytest.raises(ValueError, match=x5.TAIL_SECONDS_ENV):
        x5.prepare_rest_cutoff_quotes({**RECORD, x5.TAIL_SETTING: "ON", x5.TAIL_SECONDS_ENV: "9"})
    assert x5.prepare_rest_cutoff_quotes({x5.TAIL_SETTING: "OFF"}) is x5.RestCutoffQuotesMode.OFF


def test_the_setting_line_names_the_tail_only_when_it_is_not_off():
    lines = []
    x5.log_rest_cutoff_quotes_setting(x5.RestCutoffQuotesMode.RECORD, emit=lambda event, doc: lines.append(doc),
                                      environ=RECORD)
    assert "tail" not in lines[0]
    x5.log_rest_cutoff_quotes_setting(x5.RestCutoffQuotesMode.RECORD, emit=lambda event, doc: lines.append(doc),
                                      environ={**RECORD, x5.TAIL_SETTING: "on", x5.TAIL_SECONDS_ENV: "0.75"})
    assert lines[1]["tail"] == {"mode": "ON", "setting": x5.TAIL_SETTING, "version": x5.TAIL_VERSION, "budget_s": 0.75}
    assert {key: value for key, value in lines[1].items() if key != "tail"} == lines[0]


# ---- the window step over the real transport with injected latency ----------------------------------------------------------

class _FakeResponse:
    def __init__(self, body: bytes):
        self.status_code, self.headers, self._body = 200, {"Content-Type": "application/json"}, body
        self.raw = self

    def read(self, _amount, decode_content=True):
        body, self._body = self._body, b""
        return body

    def close(self):
        pass


class _FakeSession:
    """A kept HTTP session: sleeps the contract's latency, or the socket timeout it was given if that is shorter (and
    then raises the read timeout requests raises)."""

    def __init__(self, latencies, cutoff_ns, calls):
        self.latencies, self.cutoff_ns, self.calls = latencies, cutoff_ns, calls

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def mount(self, *_args):
        pass

    def get(self, url, *, params, headers, timeout, allow_redirects, stream):
        ticker = url.rsplit("/", 1)[1]
        self.calls.append((ticker, timeout))
        latency = self.latencies.get(ticker, 0.01)
        if latency > timeout:
            time.sleep(timeout)
            raise ReadTimeout("read timed out")
        time.sleep(latency)
        return _FakeResponse(json.dumps({"status": "OK", "request_id": f"r-{ticker}", "results": [{
            "sip_timestamp": self.cutoff_ns - 700_000_000, "sequence_number": 7, "bid_price": 1.1, "ask_price": 1.2,
            "bid_size": 4, "ask_size": 6, "bid_exchange": 301, "ask_exchange": 302}]}).encode())


class _Provider:
    def transaction(self, *_args, **_kwargs):
        class _Unit:
            def __enter__(self):
                return SimpleNamespace(cursor=SimpleNamespace(execute=lambda *a, **k: None, fetchall=lambda: [],
                                                              fetchone=lambda: None))

            def __exit__(self, *_exc):
                return False

        return _Unit()


def _run(monkeypatch, environ, *, latencies):
    cutoff = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=8)
    cohort = UUID(int=5)
    activity._WINDOW.update(key=(str(cohort), cutoff.isoformat(), ("NVDA",)), document={
        "status": "OK", "needs_stream_promotion_count": len(TICKERS),
        "needs_stream_promotion": [{"contract": ticker, "ratio": 9.0} for ticker in TICKERS]})
    budget = SimpleNamespace(authorization_reference="AUTH", provider_authorization_reference="AUTH",
                             authorized_until=cutoff + timedelta(hours=5))
    plan = SimpleNamespace(cutoff=cutoff, control_plane=SimpleNamespace(session_date=date(2026, 12, 3),
                                                                         cohort_id=cohort, provider_budget=budget),
                           enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=())))
    reserved, finished, stored, lines, calls = [], [], {}, [], []
    monkeypatch.setattr(x5, "tables_missing_cursor", lambda cursor: [])
    monkeypatch.setattr(x5, "read_selection_cursor", lambda cursor, **kwargs: None)
    monkeypatch.setattr(x5, "monitored_requests_cursor", lambda cursor, **kwargs: ())
    monkeypatch.setattr(x5, "chain_only_requests", lambda plan: ((), {"status": "OFF"}))
    monkeypatch.setattr(provider_budget, "reserve_coordinated_provider_request_cursor",
                        lambda cursor, scope, reservation, **kwargs: reserved.append(reservation))
    monkeypatch.setattr(acquisition_ledger, "finish_provider_request_cursor",
                        lambda cursor, request_id, completion: finished.append((request_id, completion)))

    def store(self, promotion_set, report, **kwargs):
        stored.update(contracts=promotion_set.contracts, outcomes=report.outcomes, requests=report.requests)
        return {"status": "PINNED", "pin": {"quotes": len(report.outcomes)}, "seconds": 0.0,
                "session_requests_reserved": report.requests}

    monkeypatch.setattr(x5._WindowStep, "store", store)
    cutoff_ns = x5.to_ns(cutoff)

    def transport_factory(api_key, *, maximum_response_bytes, deadline, clock, session_factory, timeout_seconds):
        return SingleAttemptPolygonHttpTransport(
            api_key, deadline=deadline, maximum_response_bytes=maximum_response_bytes, timeout_seconds=timeout_seconds,
            clock=clock, session_factory=lambda: _FakeSession(latencies, cutoff_ns, calls))

    started = time.monotonic()
    result = x5.run_window_rest_cutoff_quotes(
        _Provider(), plan, window_id=uuid4(), environ=environ, transport_factory=transport_factory,
        emit=lambda event, document: lines.append((event, document)))
    return SimpleNamespace(result=result, line=lines[-1][1], stored=stored, reserved=reserved, finished=finished,
                           calls=calls, seconds=time.monotonic() - started)


def _statuses(run):
    return {outcome.contract_ticker: outcome.status for outcome in run.stored["outcomes"]}


def test_off_waits_for_the_slow_request_as_before_and_adds_no_key(monkeypatch):
    run = _run(monkeypatch, RECORD, latencies={SLOW: 1.2})
    assert run.result["status"] == "PINNED" and "tail" not in run.line["fetch"]
    assert set(_statuses(run).values()) == {"OK"} and run.stored["requests"] == len(TICKERS) == len(run.reserved)
    assert run.line["fetch"]["fetch_seconds"] >= 1.2 and run.line["fetch"]["max_in_flight"] == 6
    # The request's own socket timeout is the policy's 3 s (well inside the 4 s deadline).
    assert max(timeout for _ticker, timeout in run.calls) <= 3.0


def test_record_measures_the_tail_and_changes_nothing_else(monkeypatch):
    off = _run(monkeypatch, RECORD, latencies={SLOW: 1.2})
    record = _run(monkeypatch, {**RECORD, x5.TAIL_SETTING: "RECORD", x5.TAIL_SECONDS_ENV: "0.5"},
                  latencies={SLOW: 1.2})
    assert _statuses(record) == _statuses(off) and record.stored["requests"] == off.stored["requests"]
    assert len(record.reserved) == len(off.reserved) and len(record.finished) == len(off.finished)
    tail = record.line["fetch"]["tail"]
    assert tail["mode"] == "RECORD" and tail["budget_s"] == 0.5 and tail["would_cut"] == 1
    assert tail["would_cut_contracts"] == [SLOW] and tail["fetch_seconds_if_cut"] == 0.5
    (slow,) = [item for item in tail["slow"] if item["contract"] == SLOW]
    assert slow["latency_s"] >= 1.2 and slow["status"] == "OK" and slow["worker_request"] >= 1
    assert tail["latency_s"]["n"] == len(TICKERS) and tail["latency_s"]["max"] >= 1.2
    # Every other key of the line is the OFF line's (timings aside).
    timing = {"fetch_seconds", "received_after_cutoff_s", "started_after_cutoff_s", "deadline_after_cutoff_s", "tail"}
    assert {key for key in record.line["fetch"] if key not in timing} == {key for key in off.line["fetch"]
                                                                         if key not in timing}
    assert record.line["coverage"]["quoted"] == off.line["coverage"]["quoted"] == len(TICKERS)


def test_on_cuts_the_slow_request_at_the_budget_and_never_adds_a_request(monkeypatch):
    on = _run(monkeypatch, {**RECORD, x5.TAIL_SETTING: "ON", x5.TAIL_SECONDS_ENV: "0.5"}, latencies={SLOW: 2.5})
    statuses = _statuses(on)
    assert statuses[SLOW] == "TIMEOUT" and all(status == "OK" for ticker, status in statuses.items() if ticker != SLOW)
    assert on.stored["requests"] == len(TICKERS) == len(on.reserved) == len(on.finished)   # one charged attempt each
    assert on.line["fetch"]["retries"] == 0 and on.line["fetch"]["fetch_seconds"] < 1.2      # not the 2.5 s
    assert on.seconds < 1.5
    tail = on.line["fetch"]["tail"]
    assert tail["mode"] == "ON" and tail["cut"] == 1 and tail["cut_contracts"] == [SLOW]
    # The slow request's socket timeout was the time left to the budget, not the policy's 3 s.
    assert max(timeout for ticker, timeout in on.calls if ticker == SLOW) <= 0.5
    completion = [completion for _request, completion in on.finished if completion.outcome.value == "TIMEOUT"]
    assert len(completion) == 1                                                   # the ledger closes it as a timeout


def test_on_leaves_a_window_without_a_slow_request_as_off_does(monkeypatch):
    off = _run(monkeypatch, RECORD, latencies={})
    on = _run(monkeypatch, {**RECORD, x5.TAIL_SETTING: "ON"}, latencies={})
    assert _statuses(on) == _statuses(off) and on.stored["requests"] == off.stored["requests"]
    assert on.line["fetch"]["tail"]["cut"] == 0 and on.line["fetch"]["stopped"] is None


def test_on_never_starts_a_request_after_the_budget(monkeypatch):
    # Every request slow: six start at once, the budget ends them, the other six are never sent or charged.
    on = _run(monkeypatch, {**RECORD, x5.TAIL_SETTING: "ON", x5.TAIL_SECONDS_ENV: "0.5"},
              latencies={ticker: 2.0 for ticker in TICKERS})
    statuses = list(_statuses(on).values())
    assert statuses.count("TIMEOUT") == 6 and statuses.count("NOT_FETCHED_DEADLINE") == 6
    assert on.stored["requests"] == 6 == len(on.reserved) and on.line["fetch"]["stopped"] == "DEADLINE"
    assert on.line["fetch"]["tail"]["cut"] == 12 and on.seconds < 1.5


# ---- the Dec 3 14:58 window through the record ------------------------------------------------------------------------------

def test_the_dec3_slow_window_would_have_been_cut_at_one_second():
    """14:58: 25 requests, 24 landed 0.17-0.42 s after the fetch started, one (NOW 261204P86) at 2.85 s; fetch 2.82 s."""
    start = datetime(2026, 12, 3, 14, 59, 1, 568000, tzinfo=UTC)
    landed = [0.169, 0.169, 0.171, 0.173, 0.173, 0.174, 0.192, 0.199, 0.2, 0.202, 0.204, 0.205, 0.211, 0.219, 0.224,
              0.226, 0.229, 0.238, 0.249, 0.25, 0.253, 0.261, 0.271, 0.422, 2.852]
    outcomes = []
    for index, offset in enumerate(landed):
        ticker = "O:NOW261204P00086000" if offset > 2 else f"O:X{index:02d}"
        requested = start + timedelta(seconds=max(0.0, offset - 0.03 if offset < 1 else 0.05))
        outcomes.append(x5.QuoteOutcome(ticker, "OK", attempts=1, ledger_request_ids=[uuid4()],
                                        requested_at=requested, received_at=start + timedelta(seconds=offset)))
    record = x5.tail_document(outcomes, mode=x5.TailMode.RECORD, seconds=1.0, fetch_started_at=start,
                              fetch_seconds=2.822)
    assert record["would_cut"] == 1 and record["would_cut_contracts"] == ["O:NOW261204P00086000"]
    assert record["fetch_seconds_if_cut"] == 1.0 and record["slow"][0]["contract"] == "O:NOW261204P00086000"
    assert record["latency_s"]["max"] == 2.802 and record["latency_s"]["p50"] < 0.05
