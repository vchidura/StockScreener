"""Nov 25 (live): two freshness labels that said STALE while nothing was late.

1. The ticker banner and the setup labels read STALE for a minute or two after every :00 / :30: a 30m bar (and 1h at
   :30) was compared with its boundary, but it is in a publication only after its Equity window publishes.
   REALTIME_V2_TICKER_PUBLICATION_GRACE_SECONDS (API role; unset = exactly as before) gives the publication an
   allowance; the "ahead of the provider-qualified watermark" refusal does not move.
2. With r186's running close the summary rows show the live price, but the summary (Market Conditions, the market
   board, All Tickers) kept the 1d chart's clock: STALE, as of yesterday's close. Rows that carry `bar_date` now take
   the clock of the quotes they show; rows without it are read exactly as before.
"""
import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from equity.calendar import latest_expected_market_time, staleness_state
from realtime import ticker_repository
from realtime.market_board import build_market_board
from realtime.portal_compatibility_repository import SNAPSHOT_RELATION
from realtime.retained_market_context import retained_market_conditions
from realtime.ticker_repository import (
    PUBLICATION_GRACE_SWITCH, RealtimeTickerWorkspaceRepository, TickerPublicationUnavailable,
    _carries_running_close, _running_close_market_time, publication_grace_seconds,
)

UTC = timezone.utc
ADVANCED, DEVELOPER = "MASSIVE_ADVANCED", "MASSIVE_DEVELOPER"
PREVIOUS_CLOSE = datetime(2026, 11, 24, 21, 0, tzinfo=UTC)  # Tue Nov 24 16:00 ET


def at(hour, minute, second=0, day=25):
    return datetime(2026, 11, day, hour, minute, second, tzinfo=UTC)  # Nov 25 opens 14:30 UTC (09:30 ET)


def _before_nov25(market_time, cutoff, interval, provider_tier):
    """`_availability` as it was before Nov 25, kept here to prove the unset switch changes nothing."""
    delay = 15 if provider_tier == DEVELOPER else 0
    expected = latest_expected_market_time(cutoff - timedelta(minutes=delay), interval)
    actual = ticker_repository._stamp(market_time)
    if actual > expected:
        raise TickerPublicationUnavailable("ahead of the provider-qualified watermark")
    return dict(staleness_state(actual, expected, is_fresh=actual == expected), expected_market_time=expected.isoformat())


@pytest.fixture
def grace(monkeypatch):
    def set_grace(value):
        if value is None:
            monkeypatch.delenv(PUBLICATION_GRACE_SWITCH, raising=False)
        else:
            monkeypatch.setenv(PUBLICATION_GRACE_SWITCH, value)
    set_grace(None)
    return set_grace


# Problem 1 - the publication allowance ----------------------------------------------------------------------------


def test_switch_unset_blank_off_or_zero_is_off_whole_seconds_up_to_300_and_anything_else_refuses():
    for environ in ({}, {PUBLICATION_GRACE_SWITCH: ""}, {PUBLICATION_GRACE_SWITCH: " "},
                    {PUBLICATION_GRACE_SWITCH: "off"}, {PUBLICATION_GRACE_SWITCH: "0"}):
        assert publication_grace_seconds(environ) == 0
    assert publication_grace_seconds({PUBLICATION_GRACE_SWITCH: " 240 "}) == 240
    assert publication_grace_seconds({PUBLICATION_GRACE_SWITCH: "300"}) == 300
    for invalid in ("301", "-1", "2.5", "4m", "ON", "1e2", "0240x", "２４０"):
        with pytest.raises(ValueError, match=PUBLICATION_GRACE_SWITCH):
            publication_grace_seconds({PUBLICATION_GRACE_SWITCH: invalid})


def test_an_invalid_value_refuses_the_repository_start_and_the_read(grace):
    grace("4m")
    with pytest.raises(ValueError, match=PUBLICATION_GRACE_SWITCH):
        RealtimeTickerWorkspaceRepository(lambda: None)
    with pytest.raises(ValueError, match=PUBLICATION_GRACE_SWITCH):
        ticker_repository._availability(at(16, 0), at(16, 30, 45), "30m", ADVANCED)


def _grid():
    """Reads around every boundary of a session and its edges, with the published bar current, one bar behind,
    two bars behind and a session behind."""
    cutoffs = [at(13, 0), at(14, 30), at(14, 31), at(15, 0, 30), at(15, 2), at(15, 4, 59), at(15, 30, 45),
               at(16, 30, 30), at(16, 33, 59), at(16, 34), at(20, 59), at(21, 0, 30), at(21, 4), at(22, 0),
               datetime(2026, 11, 28, 15, 0, tzinfo=UTC)]
    for interval in ("5m", "15m", "30m", "1h", "1d", "1wk", "1mo"):
        for cutoff in cutoffs:
            for provider_tier in (ADVANCED, DEVELOPER):
                delay = timedelta(minutes=15 if provider_tier == DEVELOPER else 0)
                expected = latest_expected_market_time(cutoff - delay, interval)
                earlier = [expected, PREVIOUS_CLOSE, PREVIOUS_CLOSE - timedelta(days=7)]
                for back in (1, 2):
                    step = {"5m": 5, "15m": 15, "30m": 30, "1h": 60}.get(interval)
                    if step:
                        earlier.append(expected - timedelta(minutes=step * back))
                for actual in earlier:
                    if actual <= expected:
                        yield actual.isoformat(), cutoff, interval, provider_tier


@pytest.mark.parametrize("value", [None, "", "0", "OFF", " off "])
def test_off_every_state_is_byte_identical_to_before(grace, value):
    grace(value)
    cases = list(_grid())
    assert len(cases) > 500
    for case in cases:
        assert json.dumps(ticker_repository._availability(*case)) == json.dumps(_before_nov25(*case)), case
    # the refusal of a source ahead of its watermark is unchanged
    with pytest.raises(TickerPublicationUnavailable, match="ahead of the provider-qualified watermark"):
        ticker_repository._availability(at(16, 30), at(16, 29, 59), "30m", ADVANCED)


def test_a_half_hour_bar_due_but_inside_the_allowance_is_ready_and_after_it_is_stale(grace):
    # 11:30:45 ET: the 11:00-11:30 bar is due; the window that holds it publishes about 1-2 minutes later.
    read = (at(16, 0).isoformat(), at(16, 30, 45), "30m", ADVANCED)
    grace(None)
    before = ticker_repository._availability(*read)
    assert (before["status"], before["staleness_sessions"]) == ("STALE", 0)
    grace("240")
    state = ticker_repository._availability(*read)
    assert state == dict(before, status="READY", minimum_fresh_market_time=at(16, 0).isoformat(),
                         publication_grace_seconds=240)
    assert state["expected_market_time"] == at(16, 30).isoformat()  # still the bar that is due
    # inside the allowance up to 240 s after the boundary, STALE from then on (0 sessions, counted as before)
    assert ticker_repository._availability(at(16, 0).isoformat(), at(16, 33, 59), "30m", ADVANCED)["status"] == "READY"
    late = ticker_repository._availability(at(16, 0).isoformat(), at(16, 34), "30m", ADVANCED)
    assert (late["status"], late["staleness_sessions"], late["minimum_fresh_market_time"]) == (
        "STALE", 0, at(16, 30).isoformat())
    # the published bar itself is READY either way
    assert ticker_repository._availability(at(16, 30).isoformat(), at(16, 30, 45), "30m", ADVANCED)["status"] == "READY"


def test_the_hour_bar_at_half_past_and_the_first_bar_of_the_day(grace):
    grace("240")
    # 1h bars end at :30 ET (11:30 ET = 16:30 UTC)
    assert ticker_repository._availability(at(15, 30).isoformat(), at(16, 31, 30), "1h", ADVANCED)["status"] == "READY"
    # 10:00:30 ET: the first 30m bar of the day is due; the chart still ends with yesterday's close. Before, this was
    # "1 session behind"; inside the allowance it is READY and 0 sessions.
    grace(None)
    assert ticker_repository._availability(PREVIOUS_CLOSE.isoformat(), at(15, 0, 30), "30m", ADVANCED)[
        "staleness_sessions"] == 1
    grace("240")
    first = ticker_repository._availability(PREVIOUS_CLOSE.isoformat(), at(15, 0, 30), "30m", ADVANCED)
    assert (first["status"], first["staleness_sessions"]) == ("READY", 0)
    # the daily bar after the close, and the developer tier's 15-minute delay on top of the allowance
    assert ticker_repository._availability(PREVIOUS_CLOSE.isoformat(), at(21, 1), "1d", ADVANCED)["status"] == "READY"
    daily_late = ticker_repository._availability(PREVIOUS_CLOSE.isoformat(), at(21, 5), "1d", ADVANCED)
    assert (daily_late["status"], daily_late["staleness_sessions"]) == ("STALE", 1)
    assert ticker_repository._availability(at(16, 0).isoformat(), at(16, 46), "30m", DEVELOPER)["status"] == "READY"


def test_a_late_bar_stays_stale_and_a_source_ahead_still_refuses(grace):
    grace("300")
    late = ticker_repository._availability(at(15, 30).isoformat(), at(16, 45), "30m", ADVANCED)
    assert (late["status"], late["expected_market_time"]) == ("STALE", at(16, 30).isoformat())
    with pytest.raises(TickerPublicationUnavailable, match="ahead of the provider-qualified watermark"):
        ticker_repository._availability(at(17, 0).isoformat(), at(16, 45), "30m", ADVANCED)
    # no more than one 5m bar can be pending: two bars behind is STALE at the largest allowance
    assert ticker_repository._availability(at(16, 20).isoformat(), at(16, 30, 1), "5m", ADVANCED)["status"] == "STALE"


def _multi_payload():
    frames = {"30m": at(16, 0), "1h": at(15, 30), "1d": PREVIOUS_CLOSE}
    return {
        "_retained_read_state": None,
        "_chart_source": {"provider_tier": ADVANCED, "instrument_id": 1},
        "multi": {
            "ticker": "SPY", "as_of": at(16, 0, 52).isoformat(), "errors": {},
            "setups": {frame: {"last_close": 700.0} for frame in frames},
            "setup_sources": {frame: "MATERIALIZED_CURRENT_PROJECTION" for frame in frames},
            "setup_read_metrics": {frame: {"market_time": stamp.isoformat(), "status": "READY",
                                           "evidence_id": f"evidence-{frame}"} for frame, stamp in frames.items()},
        },
    }


def _read_multi(monkeypatch, read_at):
    repository = RealtimeTickerWorkspaceRepository(lambda: None)
    monkeypatch.setattr(repository, "_snapshot", lambda *args, **kwargs: _multi_payload())
    return repository.read("SPY", "multi", available_by=read_at)


def test_the_banner_source_setup_read_metrics_off_as_before_and_on_ready_inside_the_allowance(grace, monkeypatch):
    read_at = at(16, 30, 50)  # 11:30:50 ET, the E:11:30 window not yet published
    grace(None)
    before = _read_multi(monkeypatch, read_at)
    expected = _multi_payload()["multi"]
    for frame, metric in expected["setup_read_metrics"].items():
        metric.update(_before_nov25(metric["market_time"], read_at, frame, ADVANCED))
    assert json.dumps(before) == json.dumps(expected)
    assert before["setup_read_metrics"]["30m"]["status"] == "STALE"  # the banner's "30m, 0 sessions behind"
    grace("240")
    after = _read_multi(monkeypatch, read_at)
    assert {frame: metric["status"] for frame, metric in after["setup_read_metrics"].items()} == {
        "30m": "READY", "1h": "READY", "1d": "READY"}
    assert after["setup_read_metrics"]["30m"]["staleness_sessions"] == 0


# Problem 2 - running-close summaries take the clock of the prices they show ------------------------------------


def _summary_payload(*, running, quotes_at=(at(15, 30), at(15, 30))):
    overview = []
    for ticker, sector, close in (("SPY", "ETF", 703.53), ("JPM", "Financials", 250.5)):
        item = dict(ticker=ticker, sector=sector, date="2026-11-25", open=1.0, high=2.0, low=0.5, close=close,
                    volume=100, chg_pct=-2.12, rel_vol=1.1, high_52w=720.0, pct_from_high=-2.3, low_52w=500.0,
                    pct_from_low=40.7, sma_20=710.0, sma_50=700.0, sma_200=650.0, dist_200=8.2, wsma_50=None,
                    wsma_200=None, dist_200w=None)
        if running:
            item["bar_date"] = "2026-11-24"
        overview.append(item)
    payload = dict(
        version="TICKER_WORKSPACE_SUMMARY_V1", cohort_id="c", session="2026-11-25",
        market_time=PREVIOUS_CLOSE.isoformat(), generated_at=at(15, 30, 52).isoformat(), overview=overview,
        setup=dict(interval="1d", market_time=PREVIOUS_CLOSE.isoformat(), count=2, results=[]),
        missing_producers={"dashboard": "DASHBOARD_PUBLICATION_UNAVAILABLE", "weekly_200": None},
        workspaces=[dict(ticker=item["ticker"], snapshot_id=str(uuid4()), payload_sha256="0" * 64) for item in overview],
    )
    quotes = {item["ticker"]: dict(ticker=item["ticker"], price=item["close"], as_of=stamp.isoformat(),
                                   trade_date="2026-11-25", source="5m")
              for item, stamp in zip(overview, quotes_at)}
    return payload, quotes


class _Cursor:
    def __init__(self, payload, quotes):
        self.payload, self.quotes, self.statements = payload, quotes, []

    def execute(self, sql, params=None):
        self.statements.append(sql)

    def fetchall(self):
        with_quote = "AS quote" in self.statements[-1]
        return [dict(ticker=item["ticker"], multi={}, evidence={}, reference={"security_id": str(uuid4())},
                     **({"quote": self.quotes[item["ticker"]]} if with_quote else {}))
                for item in self.payload["workspaces"]]


class _Context:
    def __init__(self, cursor):
        self.cursor = cursor

    def __enter__(self):
        return self.cursor

    def __exit__(self, *args):
        return False


def _publication(monkeypatch, payload, quotes, read_at):
    cursor = _Cursor(payload, quotes)
    repository = RealtimeTickerWorkspaceRepository(lambda: _Context(cursor), transaction_configured=True)
    row = dict(source_manifest={}, payload=payload, snapshot_class="HOT", provider_tier=ADVANCED,
               snapshot_id=uuid4(), payload_sha256="1" * 64,
               _retained_read_state=ticker_repository._retained_read_state(True, False))
    monkeypatch.setattr(repository, "_summary_snapshot", lambda cursor, **kwargs: row)
    monkeypatch.setattr(ticker_repository, "_release_setup_refs",
                        lambda cursor, item, **kwargs: {"1d": {"ticker": item["ticker"]}})
    result = repository.workspace_publication(available_by=read_at, cohort_id=uuid4(), read_mode="retained")
    return result, cursor.statements, row


MEMBERS_SQL_BEFORE = (
    "SELECT snapshot.snapshot_key AS ticker, snapshot.payload->'multi' AS multi, "
    "COALESCE(snapshot.payload->'evidence_index', snapshot.payload->'evidence') AS evidence, "
    "snapshot.source_manifest->'reference' AS reference "
    "FROM " + SNAPSHOT_RELATION + " "
    "WHERE snapshot.cohort_id=%s AND snapshot.snapshot_type=%s AND snapshot.snapshot_id=ANY(%s::uuid[])"
)


def test_the_running_close_markers():
    payload, quotes = _summary_payload(running=True)
    assert _carries_running_close(payload)
    assert not _carries_running_close(_summary_payload(running=False)[0])
    payload["overview"][1].pop("bar_date")
    assert not _carries_running_close(payload)  # a row still on yesterday's close keeps the old clock
    assert not _carries_running_close(dict(payload, overview=[]))

    payload, quotes = _summary_payload(running=True, quotes_at=(at(15, 30), at(15, 25)))
    members = [dict(ticker=ticker, quote=quote) for ticker, quote in quotes.items()]
    assert _running_close_market_time(payload, members) == at(15, 25).isoformat()  # the oldest, as stored
    assert _running_close_market_time(payload, members[:1]) is None
    for bad in (dict(trade_date="2026-11-24"), dict(as_of=at(15, 35).isoformat()),
                dict(as_of=PREVIOUS_CLOSE.isoformat()), dict(as_of=None)):
        changed = [dict(item, quote=dict(item["quote"], **bad)) if item["ticker"] == "JPM" else item for item in members]
        assert _running_close_market_time(payload, changed) is None, bad


def test_off_rows_without_bar_date_read_exactly_as_before(grace, monkeypatch):
    payload, quotes = _summary_payload(running=False)
    read_at = at(15, 31, 10)
    result, statements, row = _publication(monkeypatch, payload, quotes, read_at)
    assert statements == [MEMBERS_SQL_BEFORE]
    before = _before_nov25(payload["market_time"], read_at, "5m", ADVANCED)
    expected = dict(
        cohort_id=result["publication"]["cohort_id"], snapshot_id=str(row["snapshot_id"]), payload_sha256="1" * 64,
        status=before["status"], session="2026-11-25", market_time=PREVIOUS_CLOSE.isoformat(),
        generated_at=payload["generated_at"], read_at=read_at.isoformat(),
        expected_market_time=before["expected_market_time"],
        scope_note="Retained Ticker Workspace summary; Dashboard-only scanner fields are unavailable.",
        price_basis="ADJUSTED_DAILY_WITH_RETAINED_QUOTE", missing_producers=payload["missing_producers"],
        strategy_ticker_available=False, **row["_retained_read_state"],
    )
    expected["current_data_available"] = False
    assert json.dumps(result["publication"]) == json.dumps(expected)
    assert (result["publication"]["status"], before["staleness_sessions"]) == ("STALE", 1)
    assert json.dumps(result["setup"]) == json.dumps(dict(payload["setup"], is_fresh=False, staleness_sessions=1,
                                                          publication=expected))
    # the two endpoints: no new key, the clock and label as before
    conditions = retained_market_conditions(result)
    board = build_market_board(result, {}, {})
    assert "bar_date" not in conditions and "bar_date" not in board
    assert (conditions["status"], conditions["as_of"], conditions["stale"]) == ("STALE", PREVIOUS_CLOSE.isoformat(), True)
    assert (board["status"], board["as_of"], board["stale"]) == ("STALE", PREVIOUS_CLOSE.isoformat(), True)


def test_running_close_rows_take_the_quotes_clock_and_name_the_completed_session(grace, monkeypatch):
    payload, quotes = _summary_payload(running=True)
    read_at = at(15, 31, 10)
    off_result, _, _ = _publication(monkeypatch, *_summary_payload(running=False), read_at)
    result, statements, _ = _publication(monkeypatch, payload, quotes, read_at)
    assert statements == [MEMBERS_SQL_BEFORE.replace("AS evidence, ", "AS evidence, snapshot.payload->'quote' AS quote, ")]
    publication = result["publication"]
    assert (publication["status"], publication["market_time"]) == ("READY", at(15, 30).isoformat())
    assert (publication["bar_date"], publication["daily_market_time"]) == ("2026-11-24", PREVIOUS_CLOSE.isoformat())
    assert publication["current_data_available"] is True
    assert result["setup"]["is_fresh"] is True and result["setup"]["staleness_sessions"] == 0
    # only the clock and label fields differ from the OFF read; price_basis and the rest stay
    off = off_result["publication"]
    changed = {key for key in set(publication) | set(off)
               if key not in {"snapshot_id", "cohort_id"} and publication.get(key) != off.get(key)}
    assert changed == {"status", "market_time", "bar_date", "daily_market_time", "current_data_available"}
    conditions = retained_market_conditions(result)
    board = build_market_board(result, {}, {})
    for view in (conditions, board):
        assert (view["status"], view["stale"], view["as_of"], view["bar_date"]) == (
            "READY", False, at(15, 30).isoformat(), "2026-11-24")
        assert view["price_basis"] == "ADJUSTED_DAILY_WITH_RETAINED_QUOTE"
    assert conditions["benchmarks"]["SPY"]["market_time"] == at(15, 30).isoformat()


def test_a_member_quote_behind_makes_the_board_stale_unless_inside_the_allowance(grace, monkeypatch):
    payload, quotes = _summary_payload(running=True, quotes_at=(at(15, 30), at(15, 25)))
    read_at = at(15, 31, 10)
    result, _, _ = _publication(monkeypatch, payload, quotes, read_at)
    assert (result["publication"]["status"], result["publication"]["market_time"]) == ("STALE", at(15, 25).isoformat())
    grace("240")
    result, _, _ = _publication(monkeypatch, payload, quotes, read_at)
    assert result["publication"]["status"] == "READY"
    # the next window late beyond the allowance: STALE again, still as of the prices shown
    result, _, _ = _publication(monkeypatch, *_summary_payload(running=True), at(15, 39))
    assert (result["publication"]["status"], result["publication"]["market_time"]) == ("STALE", at(15, 30).isoformat())


def test_a_quote_that_does_not_match_its_row_keeps_the_daily_clock(grace, monkeypatch):
    payload, quotes = _summary_payload(running=True)
    quotes["JPM"] = dict(quotes["JPM"], trade_date="2026-11-24")
    result, _, _ = _publication(monkeypatch, payload, quotes, at(15, 31, 10))
    assert (result["publication"]["status"], result["publication"]["market_time"]) == ("STALE", PREVIOUS_CLOSE.isoformat())
    assert "bar_date" not in result["publication"]
