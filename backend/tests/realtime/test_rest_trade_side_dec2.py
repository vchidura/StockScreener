"""G106 RB12 (W10, Dec 2 2026): the aggressor side of REST trades, RECORD only (options_rest_trade_side)."""
from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest

from realtime import options_rest_trade_side as side
from realtime import options_rest_trades as rest
from realtime.option_flow.classifier import AggressionPolicy, classify_aggression
from realtime.option_flow.quote_cache import QuoteLookup, QuoteView

UTC = timezone.utc
DAY = date(2026, 12, 1)
SPY = "O:SPY261201C00600000"
QQQ = "O:QQQ261218P00500000"
T0 = int(datetime(2026, 12, 1, 16, 0, tzinfo=UTC).timestamp()) * 1_000_000_000
MS = 1_000_000
VERDICTS = side.condition_verdicts()


def _trade(ticker=SPY, ns=T0, sequence=1, price="2.10", size=10, conditions=(209,)):
    return side.SideTrade(ticker, ns, sequence, 300, Decimal(price), size, tuple(conditions))


def _quote(source, at_ns, bid, ask, standing_to=None):
    return side.SourceQuote(source, at_ns, Decimal(bid), Decimal(ask), standing_to)


def _one(trade, quote):
    return side.classify_trade(trade, quote, verdict=VERDICTS(trade.conditions))


# ---- the switch ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw", [None, "", " ", "off", "OFF"])
def test_unset_blank_or_off_is_off(raw):
    environ = {} if raw is None else {side.TRADE_SIDE_SETTING: raw}
    assert side.trade_side_mode(environ) is side.TradeSideMode.OFF
    assert side.start_trade_side(side.trade_side_mode(environ)) is None


def test_record_is_the_only_other_value_and_on_is_refused_with_its_reason():
    assert side.trade_side_mode({side.TRADE_SIDE_SETTING: " record "}) is side.TradeSideMode.RECORD
    with pytest.raises(ValueError, match="not accepted yet"):
        side.trade_side_mode({side.TRADE_SIDE_SETTING: "ON"})
    for bad in ("SHADOW", "1", "yes"):
        with pytest.raises(ValueError, match="OFF or RECORD"):
            side.trade_side_mode({side.TRADE_SIDE_SETTING: bad})


def test_the_trade_pass_reads_the_switch_at_start(monkeypatch):
    monkeypatch.delenv(side.TRADE_SIDE_SETTING, raising=False)
    assert rest.RestTradesRecorder(emit=lambda *_a: None, fault=lambda **_k: None).trade_side is None
    monkeypatch.setenv(side.TRADE_SIDE_SETTING, "RECORD")
    assert isinstance(rest.RestTradesRecorder(emit=lambda *_a: None, fault=lambda **_k: None).trade_side,
                      side.RestTradeSideRecorder)
    monkeypatch.setenv(side.TRADE_SIDE_SETTING, "ON")
    with pytest.raises(ValueError, match="not accepted yet"):
        rest.start_rest_trades(emit=lambda *_a: None, fault=lambda **_k: None)


def test_the_start_line_has_a_trade_side_key_only_in_record():
    for mode, present in (("OFF", False), ("RECORD", True)):
        lines = []
        recorder = rest.RestTradesRecorder(emit=lambda event, document: lines.append((event, document)),
                                           fault=lambda **_k: None, trade_side=mode)
        recorder.start()
        (event, document), = lines
        assert event == rest.REST_TRADES_SETTING_EVENT and ("trade_side" in document) is present
        if present:
            assert document["trade_side"]["policy_sha256"] == side.POLICY_SHA256
            assert document["trade_side"]["applied"] is False


# ---- the rule: the flow engine's own ---------------------------------------------------------------------------------

def test_the_rest_side_is_the_stream_rule_on_the_same_quote():
    cases = [("2.10", "2.00", "2.10", 200), ("2.20", "2.00", "2.10", 900), ("2.00", "2.00", "2.10", 50),
             ("1.95", "2.00", "2.10", 3_000), ("2.07", "2.00", "2.10", 400), ("2.05", "2.00", "2.10", 0),
             ("2.05", "2.10", "2.10", 10), ("2.05", "2.20", "2.10", 10), ("0.05", "0", "0.10", 100),
             ("2.05", "2.00", "2.10", 6_000)]
    for price, bid, ask, age in cases:
        trade = _trade(price=price)
        ours = _one(trade, _quote(side.SOURCE_STREAM_QUOTE, trade.sip_timestamp_ns - age * MS, bid, ask))
        view = QuoteView(float(bid), float(ask), 0, 0, (trade.sip_timestamp_ns - age * MS) // MS, 0, None, None)
        theirs = classify_aggression(float(price), QuoteLookup(view, None, age, age == 0),
                                     verdict=VERDICTS((209,)), quote_listed=True, policy=AggressionPolicy())
        assert (ours.side_class, ours.confidence, ours.position) == (
            theirs.side_class.value, theirs.confidence.value, theirs.position), (price, bid, ask, age)


def test_directions_methods_and_confidence():
    trade = _trade(price="2.10")
    fresh = _one(trade, _quote(side.SOURCE_CHAIN, trade.sip_timestamp_ns - 400 * MS, "2.00", "2.10"))
    assert (fresh.direction, fresh.method, fresh.confidence, fresh.quote_age_ms) == ("BOUGHT", "AT_OR_ABOVE_ASK",
                                                                                     "HIGH", 400.0)
    sold = _one(_trade(price="2.00"), _quote(side.SOURCE_CHAIN, T0 - 2_000 * MS, "2.00", "2.10"))
    assert (sold.direction, sold.confidence) == ("SOLD", "MEDIUM")
    above = _one(_trade(price="2.08"), _quote(side.SOURCE_CHAIN, T0 - MS, "2.00", "2.10"))
    assert (above.direction, above.method, above.sided) == ("LEAN_BOUGHT", "INSIDE_ABOVE_MID", False)
    middle = _one(_trade(price="2.05"), _quote(side.SOURCE_CHAIN, T0 - MS, "2.00", "2.10"))
    assert (middle.direction, middle.method) == ("MID", "INSIDE_AT_MID")
    stale = _one(trade, _quote(side.SOURCE_CHAIN, T0 - 6_000 * MS, "2.00", "2.10"))
    assert (stale.side_class, stale.direction, stale.confidence) == ("QUOTE_STALE", "UNSIDED", "NONE")
    crossed = _one(trade, _quote(side.SOURCE_CHAIN, T0 - MS, "2.20", "2.10"))
    assert (crossed.side_class, crossed.direction) == ("QUOTE_CROSSED_OR_LOCKED", "UNSIDED")
    none = _one(trade, None)
    assert (none.side_class, none.source, none.quote_age_ms) == ("NO_QUOTE", None, None)
    same_ms = _one(_trade(price="2.10", ns=T0 + 500_000), _quote(side.SOURCE_CHAIN, T0 + 100, "2.00", "2.10"))
    assert same_ms.confidence == "LOW" and "QUOTE_IN_SAME_MILLISECOND" in same_ms.reasons


def test_a_quote_proven_standing_is_used_whatever_its_age_at_most_medium():
    trade = _trade(price="2.10")
    standing = _one(trade, _quote(side.SOURCE_CHAIN, T0 - 60_000 * MS, "2.00", "2.10", standing_to=T0 + 30_000 * MS))
    assert (standing.direction, standing.confidence, standing.method, standing.standing) == (
        "BOUGHT", "MEDIUM", "AT_OR_ABOVE_ASK_STANDING", True)
    assert standing.quote_age_ms == 60_000.0
    # Standing only up to a time before the trade proves nothing at the trade.
    not_proven = _one(trade, _quote(side.SOURCE_CHAIN, T0 - 60_000 * MS, "2.00", "2.10", standing_to=T0 - MS))
    assert not_proven.side_class == "QUOTE_STALE"


def test_a_multi_leg_or_unknown_condition_never_gets_a_side():
    from realtime.option_flow.conditions import load_default_live_semantics

    semantics = load_default_live_semantics()
    multi = next(code for code in range(0, 300) if semantics.classify((code,)).is_multi_leg
                 and semantics.classify((code,)).volume_eligible)
    result = _one(_trade(conditions=(multi,)), _quote(side.SOURCE_CHAIN, T0 - MS, "2.00", "2.10"))
    assert (result.side_class, result.direction) == ("EXCLUDED_COMPLEX", "UNSIDED")
    unknown = _one(_trade(conditions=()), _quote(side.SOURCE_CHAIN, T0 - MS, "2.00", "2.10"))
    assert unknown.side_class == "NOT_CLASSIFIED"


# ---- sources ---------------------------------------------------------------------------------------------------------

def test_the_freshest_source_wins_ties_in_order_and_a_standing_quote_counts_as_fresh():
    trade = _trade()
    book = side.QuoteBook([
        (SPY, _quote(side.SOURCE_STREAM_QUOTE, T0 - 3_000 * MS, "1.00", "1.10")),
        (SPY, _quote(side.SOURCE_CHAIN, T0 - 800 * MS, "2.00", "2.10")),
        (SPY, _quote(side.SOURCE_CHAIN, T0 + 5 * MS, "9.00", "9.10")),           # after the trade: never used
        (QQQ, _quote(side.SOURCE_CHAIN, T0 - 800 * MS, "5.00", "5.10")),
    ])
    sources = (side.SOURCE_STREAM_QUOTE, side.SOURCE_CHAIN, side.SOURCE_CUTOFF)
    assert side.best_quote(book, trade, sources).bid == Decimal("2.00")
    tied = side.QuoteBook([(SPY, _quote(side.SOURCE_CUTOFF, T0 - 800 * MS, "3.00", "3.10")),
                           (SPY, _quote(side.SOURCE_CHAIN, T0 - 800 * MS, "2.00", "2.10"))])
    assert side.best_quote(tied, trade, sources).source == side.SOURCE_CHAIN
    standing = side.QuoteBook([(SPY, _quote(side.SOURCE_CUTOFF, T0 - 40_000 * MS, "3.00", "3.10", T0 + MS)),
                               (SPY, _quote(side.SOURCE_CHAIN, T0 - 800 * MS, "2.00", "2.10"))])
    assert side.best_quote(standing, trade, sources).source == side.SOURCE_CUTOFF
    assert side.best_quote(book, _trade(ticker="O:NONE"), sources) is None


def test_a_stream_print_of_the_same_execution_keeps_the_streams_side_and_is_never_added_again():
    trade = _trade(sequence=77, price="2.00")
    stream = {(SPY, 77): (T0 // MS, side.StreamSide("AT_OR_ABOVE_ASK", "HIGH", T0 - 100 * MS, Decimal("1.90"),
                                                    Decimal("2.00")))}
    book = side.QuoteBook([(SPY, _quote(side.SOURCE_CHAIN, T0 - MS, "2.00", "2.10"))])
    (result,) = side.side_trades([trade], book, verdicts=VERDICTS, stream=stream)
    assert (result.source, result.direction, result.quote_age_ms) == (side.SOURCE_STREAM_PRINT, "BOUGHT", 100.0)
    # Two milliseconds apart: not the same execution, the stored quotes side it.
    moved = side.side_trades([_trade(sequence=77, price="2.00", ns=T0 + 2 * MS)], book, verdicts=VERDICTS,
                             stream=stream)
    assert moved[0].source == side.SOURCE_CHAIN and moved[0].direction == "SOLD"
    summary = side.summarize([result] + moved)
    assert summary["already_streamed"]["trades"] == 1
    assert summary["would_add"]["bought"]["trades"] == 0 and summary["would_add"]["sold"]["trades"] == 1


def test_the_summary_counts_sided_unsided_ages_and_the_would_add_totals():
    book = side.QuoteBook([(SPY, _quote(side.SOURCE_CHAIN, T0 - 500 * MS, "2.00", "2.10")),
                           (QQQ, _quote(side.SOURCE_CHAIN, T0 - 20_000 * MS, "5.00", "5.10"))])
    trades = [_trade(price="2.10", size=10), _trade(price="2.00", size=5, sequence=2),
              _trade(price="2.06", size=1, sequence=3), _trade(ticker=QQQ, price="5.10", size=3)]
    summary = side.summarize(side.side_trades(trades, book, verdicts=VERDICTS))
    assert summary["trades"]["trades"] == 4 and summary["sided"]["trades"] == 2 and summary["sided_share"] == 0.5
    assert summary["would_add"]["bought"] == {"trades": 1, "volume": 10, "premium": "2100.00"}
    assert summary["would_add"]["sold"] == {"trades": 1, "volume": 5, "premium": "1000.00"}
    assert summary["would_add"]["lean_bought"]["trades"] == 1 and summary["would_add"]["net_premium"] == "1100.00"
    assert summary["quote_age"]["<=1s"] == 3 and summary["quote_age"]["<=60s"] == 1
    assert summary["by_method"]["QUOTE_STALE"]["trades"] == 1
    assert summary["by_underlying"]["SPY"] == [3, 2, "2100.00", "1000.00"]


def test_the_large_prints_asked_for_are_the_biggest_unsided_ones_capped():
    results = [side.classify_trade(_trade(sequence=index, size=100 + index, price="3.00"), None,
                                   verdict=VERDICTS((209,))) for index in range(20)]
    results.append(side.classify_trade(_trade(sequence=99, size=10, price="3.00"), None, verdict=VERDICTS((209,))))
    wanted = side.large_print_requests(results)
    assert len(wanted) == side.POLICY["large_print"]["max_requests_per_window"]
    assert [trade.size for trade in wanted] == sorted((100 + index for index in range(20)), reverse=True)[:12]
    assert all(trade.premium >= 25_000 for trade in wanted)


# ---- the few REST quotes (fakes only: never the provider) ------------------------------------------------------------

def test_the_quote_request_is_as_of_the_trade_nanosecond_and_a_later_quote_is_never_used():
    trade = _trade(ns=T0 + 123)
    url, params = side.quote_request(trade)
    assert url == f"{side.BASE_URL}/v3/quotes/{SPY}" and params["timestamp.lte"] == str(T0 + 123)
    assert (params["order"], params["sort"], params["limit"]) == ("desc", "timestamp", "1")
    ok = json.dumps({"results": [{"sip_timestamp": T0 - 50, "bid_price": 2.0, "ask_price": 2.1}]}).encode()
    status, quote = side.parse_quote(ok, at_or_before_ns=T0 + 123)
    assert status == "OK" and (quote.bid, quote.ask, quote.at_ns) == (Decimal("2.0"), Decimal("2.1"), T0 - 50)
    later = json.dumps({"results": [{"sip_timestamp": T0 + 124, "bid_price": 2.0, "ask_price": 2.1}]}).encode()
    assert side.parse_quote(later, at_or_before_ns=T0 + 123) == ("AFTER_TRADE", None)
    assert side.parse_quote(b"{}", at_or_before_ns=T0)[0] == "EMPTY"
    assert side.parse_quote(b"nope", at_or_before_ns=T0)[0] == "INVALID"


def _fetch(trades, responses, *, budget=100, clock=lambda: datetime(2026, 12, 1, 16, 5, tzinfo=UTC)):
    reserved, finished = [], []

    def reserve(group):
        tokens = []
        for trade in group:
            if len(reserved) >= budget:
                break
            reserved.append(trade)
            tokens.append(len(reserved))
        return tokens

    def http(url, params):
        return responses(url, params)

    fetch = side.fetch_quotes(trades, http=http, reserve=reserve, finish=lambda rows: finished.extend(rows),
                              clock=clock, deadline=clock() + timedelta(seconds=8), workers=2)
    return fetch, reserved, finished


def test_every_request_is_reserved_and_finished_and_a_429_stops_the_rest():
    trades = [_trade(sequence=index, size=200) for index in range(6)]
    ok = json.dumps({"results": [{"sip_timestamp": T0 - 1_000, "bid_price": 2.0, "ask_price": 2.1}]}).encode()
    fetch, reserved, finished = _fetch(trades, lambda url, params: (200, ok, None))
    assert fetch.requested == 6 and len(reserved) == len(finished) == 6 and fetch.statuses == {"OK": 6}
    assert len(fetch.quotes) == 6 and fetch.stopped is None
    fetch, reserved, finished = _fetch(trades, lambda url, params: (429, b"", None))
    assert fetch.stopped == "HTTP_429" and fetch.requested == 2 and len(finished) == 2
    assert all(row[4] is not None for row in finished)                  # finished as failed
    fetch, reserved, finished = _fetch(trades, lambda url, params: (200, ok, None), budget=3)
    assert fetch.stopped == "SESSION_BUDGET" and fetch.requested == 3 and len(finished) == 3


# ---- the stored read and the recorder (fake store) -------------------------------------------------------------------

class _Cursor:
    def __init__(self, store):
        self.store, self._rows = store, []

    def execute(self, statement, parameters=None):
        self.store.statements.append(statement)
        if statement in self.store.fail:
            raise RuntimeError("relation missing")
        self._rows = self.store.answers.get(statement, [])

    def fetchall(self):
        return list(self._rows)


class _Store:
    def __init__(self, answers, fail=()):
        self.answers, self.fail, self.statements = answers, set(fail), []

    def cursor(self):
        return _Cursor(self)


class _Provider:
    def __init__(self, store):
        self.store = store

    def transaction(self, _role, read_only=False, **_kwargs):
        @contextmanager
        def unit():
            yield SimpleNamespace(cursor=self.store.cursor())
        return unit()


def _answers():
    return {
        side.TRADES_SQL: [
            (SPY, T0, 1, 300, 1, True, True, Decimal("2.10"), 10, [209]),
            (SPY, T0 + 7_000 * MS, 2, 300, 1, True, True, Decimal("2.00"), 300, [209]),  # $60,000, stale quote
            (SPY, T0 + 9 * MS, 3, 300, 2, True, True, Decimal("2.00"), 5, [209]),       # two bodies
            (QQQ, T0, 4, 300, 1, False, True, Decimal("5.00"), 5, [209]),               # correction
            (QQQ, T0 + MS, 5, 300, 1, True, True, Decimal("5.10"), 3, [209]),
        ],
        side.STREAM_SQL: [(QQQ, 5, T0 // MS + 1, "AT_OR_BELOW_BID", "HIGH", (T0 - 200 * MS) // 1_000,
                           Decimal("5.10"), Decimal("5.20"), None)],
        side.CHAIN_SQL: [(SPY, (T0 - 300 * MS) // 1_000, (T0 + 1_000 * MS) // 1_000, Decimal("2.00"),
                          Decimal("2.10"))],
        side.CUTOFF_SQL: [],
    }


def test_the_stored_read_keeps_eligible_executions_and_every_source():
    store = _Store(_answers())
    read = side.read_batch_cursor(store.cursor(), session_date=DAY, batch_sequence=7)
    assert [trade.sequence_number for trade in read.trades] == [1, 2, 5]
    assert read.not_eligible == {"CONFLICTING_BODIES": 1, "CORRECTION": 1} and read.identities == 5
    assert read.stream[(QQQ, 5)][1].side_class == "AT_OR_BELOW_BID"
    assert read.book.counts[side.SOURCE_STREAM_QUOTE] == 1 and read.book.counts[side.SOURCE_CHAIN] == 1
    # A failed optional source is rolled back to its savepoint and said, never raised.
    store = _Store(_answers(), fail={side.CUTOFF_SQL})
    read = side.read_batch_cursor(store.cursor(), session_date=DAY, batch_sequence=7)
    assert read.not_eligible["_sources"] == {side.SOURCE_CUTOFF: "FAILED:RuntimeError"}
    assert "ROLLBACK TO SAVEPOINT rest_trade_side_cutoff_quote" in store.statements


def test_the_recorder_sides_a_batch_asks_for_the_large_print_and_logs_one_line(monkeypatch):
    from realtime import acquisition_ledger, provider_budget

    reserved, finished_ids = [], []
    monkeypatch.setattr(provider_budget, "reserve_coordinated_provider_request_cursor",
                        lambda _cursor, budget, reservation, **_k: reserved.append((budget, reservation)))
    monkeypatch.setattr(acquisition_ledger, "finish_provider_request_cursor",
                        lambda _cursor, request_id, completion: finished_ids.append((request_id, completion)))
    requests = []

    class _Transport:
        def __init__(self, api_key, **kwargs):
            self.http_status = None
            assert api_key == "k" and kwargs["maximum_response_bytes"] == side.RESPONSE_BYTE_CEILING

        def get(self, url, params):
            requests.append((url, dict(params)))
            body = {"results": [{"sip_timestamp": int(params["timestamp.lte"]) - 400 * MS, "bid_price": 2.0,
                                 "ask_price": 2.1}]}
            return SimpleNamespace(status_code=200, body=json.dumps(body).encode())

    lines = []
    recorder = side.RestTradeSideRecorder(emit=lambda event, document: lines.append((event, document)),
                                          verdicts=VERDICTS)
    now = datetime(2026, 12, 1, 16, 6, tzinfo=UTC)
    outcome = recorder.record_batch(
        _Provider(_Store(_answers())), session_date=DAY, batch_id=UUID(int=9), batch_sequence=7,
        window_id=UUID(int=3), equity_cutoff=now - timedelta(minutes=1), clock=lambda: now, api_key="k",
        transport_factory=_Transport, cohort_id=UUID(int=5), authorization_reference="AUTH",
        authorized_until=now + timedelta(hours=1))
    assert outcome["status"] == "RECORDED" and outcome["requests"] == 1 and outcome["eligible"] == 3
    (event, document), = lines
    assert event == side.TRADE_SIDE_RECORD_EVENT and document["applied"] is False
    assert requests == [(f"{side.BASE_URL}/v3/quotes/{SPY}", {"timestamp.lte": str(T0 + 7_000 * MS), "order": "desc",
                                                               "sort": "timestamp", "limit": "1"})]
    budget, reservation = reserved[0]
    assert budget.authorization_reference == "AUTH:REST_TRADE_SIDE" and budget.request_ceiling == 2_000
    assert reservation.endpoint_class == side.ENDPOINT_CLASS and len(finished_ids) == 1
    assert document["sources"]["JOURNAL"] == {"state": "NOT_MOUNTED"}
    assert document["sources"]["REST_QUOTE"]["requested"] == 1
    assert document["sided"]["trades"] == 3 and document["already_streamed"]["trades"] == 1
    assert document["would_add"]["bought"]["trades"] == 1 and document["would_add"]["sold"]["trades"] == 1
    assert document["by_source"] == {"CHAIN_SNAPSHOT": 1, "REST_QUOTE": 1, "STREAM_PRINT": 1}
    assert document["scope"]["not_eligible"] == {"CONFLICTING_BODIES": 1, "CORRECTION": 1}


def test_a_failed_step_logs_why_and_never_raises():
    lines = []
    recorder = side.RestTradeSideRecorder(emit=lambda event, document: lines.append((event, document)),
                                          verdicts=VERDICTS)
    now = datetime(2026, 12, 1, 16, 6, tzinfo=UTC)
    outcome = recorder.record_batch(
        _Provider(_Store(_answers(), fail={side.TRADES_SQL})), session_date=DAY, batch_id=UUID(int=9),
        batch_sequence=7, window_id=None, equity_cutoff=now, clock=lambda: now, api_key="k",
        transport_factory=None, cohort_id=UUID(int=5), authorization_reference="AUTH",
        authorized_until=now + timedelta(hours=1))
    assert outcome["status"] == "FAILED" and lines[0][0] == side.TRADE_SIDE_FAILED_EVENT


def test_the_trade_pass_calls_the_side_step_after_its_commit_only_in_record(monkeypatch):
    calls = []

    class _Side:
        def start_document(self):
            return {"mode": "RECORD"}

        def record_batch(self, provider, **kwargs):
            calls.append(kwargs)
            return {"status": "RECORDED"}

    monkeypatch.setattr(rest, "insert_trades_cursor", lambda *_a, **_k: [])
    monkeypatch.setattr(rest, "insert_batch_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(rest, "insert_activity_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(rest, "activity_rows_cursor", lambda *_a, **_k: ([], None, rest.FEATURE_REVISION))

    class _Plain:
        def transaction(self, _role, read_only=False, **_kwargs):
            @contextmanager
            def unit():
                yield SimpleNamespace(cursor=SimpleNamespace(execute=lambda *_a, **_k: None,
                                                             fetchone=lambda: (0,), fetchall=lambda: []))
            return unit()

    from realtime.options_broad_scan import Candidate, ContractChange, Observation

    now = datetime(2026, 12, 1, 16, 6, tzinfo=UTC)
    observation = Observation(SPY, "SPY", "call", date(2026, 12, 1), Decimal("600"), 10, Decimal("2"), now, 100,
                              Decimal("2"), now, Decimal("2"), Decimal("2.1"), now, Decimal("600"), now, "c",
                              "COMPLETE", now)
    candidate = Candidate(SPY, ContractChange(observation, None, "OK", 300.0, 0, Decimal(0), "UNAVAILABLE", 0,
                                              "SNAPSHOT"), ("BROAD_JUMP",), ("CHAIN_SNAPSHOT",), 0, "0", True, None,
                          1, None, None)
    for trade_side, expected in ((None, 0), (_Side(), 1)):
        recorder = rest.RestTradesRecorder(emit=lambda *_a: None, fault=lambda **_k: None,
                                           classify=lambda c: "INCLUDED",
                                           trade_side="OFF" if trade_side is None else trade_side)
        result = recorder.run_window(
            _Plain(), session_date=DAY, equity_cutoff=now - timedelta(minutes=1), window_id="w", candidates=[candidate],
            clock=lambda: now, api_key="k", transport_factory=None, cohort_id=UUID(int=5),
            authorization_reference="AUTH", authorized_until=now + timedelta(hours=1))
        assert result["status"] == "RECORDED", result
        assert ("trade_side" in result) is bool(expected) and len(calls) == expected
    assert calls[0]["batch_sequence"] == 1 and calls[0]["authorization_reference"] == "AUTH"


# ---- the journal source (a real journal file of the writer's schema; never the live volume) --------------------------

GENERATION = UUID("00000000-0000-4000-8000-0000000000a1")


def _journal(root, quotes, *, generation=GENERATION):
    """`quotes`: (instrument_id, source_timestamp_ms, bid, ask) in offset order, one frame each."""
    import hashlib
    import sqlite3

    from realtime.journal import RawJournalWriter

    path = root / "options-acquisition" / "g1" / "options.sqlite"
    path.parent.mkdir(parents=True)
    RawJournalWriter(path, generation=generation).close()
    connection = sqlite3.connect(path)
    for number, (instrument_id, stamp_ms, bid, ask) in enumerate(quotes, start=1):
        payload = f"frame-{number}".encode()
        received = datetime(2026, 12, 1, 16, 0, tzinfo=UTC).isoformat()
        connection.execute(
            "INSERT INTO raw_messages(journal_generation,stream_session_id,message_number,feed,received_at,"
            "received_monotonic_ns,byte_length,payload,payload_sha256,schema_version,committed_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,1,?)",
            (str(generation), str(UUID(int=77)), number, "OPTIONS", received, number, len(payload), payload,
             hashlib.sha256(payload).hexdigest(), received))
        connection.execute(
            "INSERT INTO normalized_events(raw_offset,event_index,normalizer_version,instrument_id,provider_symbol,"
            "underlying,asset_class,shard_id,event_kind,source_session,source_sequence,source_timestamp,"
            "source_timestamp_unit,event_at,price_text,size_text,bid_text,ask_text,bid_size,ask_size,exchange,"
            "conditions_json,quality,reason_codes_json,details_json,payload_sha256,committed_at) "
            "VALUES(?,0,'n1',?,?,'SPY','OPTION',0,'Q','2026-12-01',?,?,'ms',?,NULL,NULL,?,?,10,12,NULL,'[]','GOOD',"
            "'[]','{}',?,?)",
            (number, instrument_id, SPY, number, stamp_ms, received, bid, ask,
             hashlib.sha256(f"event-{number}".encode()).hexdigest(), received))
    connection.commit()
    connection.close()
    return "options-acquisition/g1/options.sqlite"


def test_the_journal_gives_the_newest_streamed_quote_at_or_before_the_trade(tmp_path):
    relative = _journal(tmp_path, [(7, T0 // MS - 3_000, "1.90", "2.00"), (7, T0 // MS - 400, "2.00", "2.10"),
                                   (7, T0 // MS + 50, "2.50", "2.60"), (8, T0 // MS - 100, "5.00", "5.10")])
    trades = [_trade(price="2.10"), _trade(ticker=QQQ, price="5.00"), _trade(ticker="O:NOTBOUND", price="1")]
    read = side.journal_quotes(trades, root=tmp_path, registrations=[(str(GENERATION), relative)],
                               instruments={SPY: 7, QQQ: 8})
    assert (read.state, read.lookups, read.found, read.contracts) == ("OK", 2, 2, 2)
    book = side.QuoteBook(read.quotes)
    results = side.side_trades(trades[:2], book, verdicts=VERDICTS)
    assert [(result.source, result.direction, result.quote_age_ms) for result in results] == [
        (side.SOURCE_JOURNAL, "BOUGHT", 400.0), (side.SOURCE_JOURNAL, "SOLD", 100.0)]
    wrong = side.journal_quotes(trades, root=tmp_path, registrations=[(str(UUID(int=1)), relative)],
                                instruments={SPY: 7})
    assert wrong.state == "JOURNAL_GENERATION_MISMATCH" and not wrong.quotes
    assert side.journal_quotes(trades, root=tmp_path, registrations=[], instruments={SPY: 7}).state == \
        "NO_JOURNAL_REGISTERED"
    escaped = side.journal_quotes(trades, root=tmp_path, registrations=[(str(GENERATION), "../x.sqlite")],
                                  instruments={SPY: 7})
    assert escaped.state == "UNAVAILABLE:ValueError"


def test_the_journal_is_read_only_when_its_directory_is_mounted(tmp_path, monkeypatch):
    monkeypatch.delenv(side.JOURNAL_DIR_ENV, raising=False)
    assert side.journal_root() is None
    monkeypatch.setenv(side.JOURNAL_DIR_ENV, str(tmp_path / "missing"))
    assert side.journal_root() is None
    monkeypatch.setenv(side.JOURNAL_DIR_ENV, str(tmp_path))
    assert side.journal_root() == tmp_path


def test_the_recorder_sides_bound_contracts_from_the_mounted_journal(tmp_path):
    relative = _journal(tmp_path, [(7, (T0 + 7_000 * MS) // MS - 300, "1.95", "2.00")])
    answers = _answers()
    answers[side.JOURNAL_REGISTRY_SQL] = [(str(GENERATION), relative)]
    answers[side.QUOTED_CONTRACTS_SQL] = [(SPY, 7)]
    lines = []
    recorder = side.RestTradeSideRecorder(emit=lambda event, document: lines.append((event, document)),
                                          verdicts=VERDICTS, journal_root=lambda: tmp_path)
    now = datetime(2026, 12, 1, 16, 6, tzinfo=UTC)
    outcome = recorder.record_batch(
        _Provider(_Store(answers)), session_date=DAY, batch_id=UUID(int=9), batch_sequence=7, window_id=None,
        equity_cutoff=now, clock=lambda: now, api_key="k", transport_factory=None, cohort_id=UUID(int=5),
        authorization_reference="AUTH", authorized_until=now + timedelta(hours=1))
    (_event, document), = lines
    assert outcome["requests"] == 0                                       # the journal sided the large print
    assert document["sources"]["JOURNAL"]["state"] == "OK" and document["sources"]["JOURNAL"]["found"] == 1
    assert document["by_source"]["JOURNAL"] == 1 and document["by_method"]["AT_OR_ABOVE_ASK"]["trades"] == 2


def test_the_line_measures_agreement_with_the_stream_without_the_prints_own_quote():
    stream = {(SPY, 1): (T0 // MS, side.StreamSide("AT_OR_ABOVE_ASK", "HIGH", T0 - 100 * MS, Decimal("2.00"),
                                                   Decimal("2.10"))),
              (SPY, 2): (T0 // MS + 10, side.StreamSide("AT_OR_BELOW_BID", "HIGH", T0 - 100 * MS, Decimal("2.00"),
                                                        Decimal("2.10")))}
    book = side.QuoteBook([
        (SPY, _quote(side.SOURCE_STREAM_QUOTE, T0 - 100 * MS, "2.00", "2.10", T0)),     # the print's own: never used
        (SPY, _quote(side.SOURCE_JOURNAL, T0 - 200 * MS, "2.00", "2.10")),
    ])
    trades = [_trade(sequence=1, price="2.10"), _trade(sequence=2, price="2.10", ns=T0 + 10 * MS)]
    results = side.side_trades(trades, book, verdicts=VERDICTS, stream=stream)
    agreement = side.stream_agreement(results, book, verdicts=VERDICTS)
    assert (agreement["matched"], agreement["both_sided"], agreement["same_class"]) == (2, 2, 1)
    assert (agreement["tide_both"], agreement["tide_same"], agreement["class_agreement"]) == (2, 1, 0.5)
    assert agreement["by_source"] == {"JOURNAL": [2, 1]}
