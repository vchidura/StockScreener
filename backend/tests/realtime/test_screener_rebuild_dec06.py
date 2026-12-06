"""Dec 6 2026 (user): Stocks and Options Screener rebuild - backend additions.

Options: derived bid/ask spread, IV rank / percentile per underlying (only names with IV history carry a value; a bound
leaves the others out), the Screener-only request fields and the open interest change coverage count.
Stocks: context fields joined at read time (research board, security reference, earnings calendars), the comparison
rule for them, the previous session across cohorts, and re-imported corporate actions read as unchanged history.
"""
from __future__ import annotations

from datetime import date

import pytest
from pydantic import ValidationError

from options.analytics.eligible_chain_projection import query_stored_eligible_chain
from options.discovery import (
    CONTRACT_FILTERS, SCREENER_EXTRA_FILTERS, EligibleChainQuery, OiChangeEligibleChainQuery,
    ScreenerEligibleChainQuery, contract_filter_sql, screener_contract_filters,
)
from options.screens import derive_screen_fields
from realtime.advanced_options_projection import _underlying_context_fields
from realtime.portal_compatibility_repository import RealtimeScreeningRepository
from realtime.screening_context import (
    ContextSourceCache, earnings_values, join_context, reference_values, research_values,
)
from research.screening import CONTEXT_FIELDS, FIELDS, FILTER_FIELDS, Filter, Predicate, Query, query_generation


# --- Options -----------------------------------------------------------------------------------------------------

def test_spread_is_the_quote_width_over_its_midpoint_and_needs_a_two_sided_quote():
    assert derive_screen_fields({"bid": "1.00", "ask": "1.10"})["spread_fraction"] == pytest.approx(0.095238, abs=1e-6)
    assert derive_screen_fields({"bid": "2", "ask": "2"})["spread_fraction"] == 0.0
    for quote in ({"bid": None, "ask": "1"}, {"bid": "1"}, {"bid": "1.2", "ask": "1.1"}, {"bid": "0", "ask": "0"}):
        assert derive_screen_fields(quote)["spread_fraction"] is None


def test_screener_fields_stay_out_of_the_stored_contract_filters():
    assert not set(SCREENER_EXTRA_FILTERS) & set(CONTRACT_FILTERS)
    assert list(screener_contract_filters()) == [*CONTRACT_FILTERS, *SCREENER_EXTRA_FILTERS]
    with pytest.raises(ValidationError):
        EligibleChainQuery(sort="spread_fraction")
    request = ScreenerEligibleChainQuery(sort="iv_rank", filters=({"field": "spread_fraction", "maximum": 0.1},))
    assert request.sort == "iv_rank"
    assert OiChangeEligibleChainQuery(filters=({"field": "iv_percentile", "minimum": 0.5},)).filters[0].field == "iv_percentile"
    with pytest.raises(ValidationError):
        ScreenerEligibleChainQuery(filters=({"field": "iv_rank", "minimum": 1.5},))  # rank is 0-1
    # The SQL path over stored columns never sees the Screener-only fields.
    sql, _ = contract_filter_sql(EligibleChainQuery(filters=({"field": "day_volume", "minimum": 1},)))
    assert "spread_fraction" not in sql and "iv_rank" not in sql


def test_underlying_context_gives_each_contract_its_underlyings_rank_or_a_reason():
    context = {"SPY": {"iv_rank": 0.24, "iv_percentile": 0.76, "session": "2026-12-04", "reason": None}}
    assert _underlying_context_fields({"underlying": "SPY"}, context) == {
        "iv_rank": 0.24, "iv_percentile": 0.76, "iv_rank_session": "2026-12-04", "iv_rank_reason": None}
    assert _underlying_context_fields({"underlying": "AAPL"}, context) == {
        "iv_rank": None, "iv_percentile": None, "iv_rank_session": None, "iv_rank_reason": "IV_HISTORY_NOT_AVAILABLE"}


def _chain_row(ticker, underlying, *, iv_rank=None, bid="1.00", ask="1.10"):
    row = {"snapshot_id": ticker, "contract_ticker": ticker, "contract_id": ticker, "underlying": underlying,
           "contract_type": "CALL", "expiration_date": "2026-12-18", "strike": "100", "day_volume": 10, "mark": "1.05",
           "bid": bid, "ask": ask}
    if iv_rank is not None:
        row.update(iv_rank=iv_rank, iv_percentile=iv_rank)
    return row


def _coverage(*names):
    return tuple({"underlying": name, "market_time": "2026-12-04T20:57:00+00:00",
                  "observed_time": "2026-12-04T20:57:00+00:00"} for name in names)


def test_an_iv_rank_bound_keeps_only_underlyings_with_a_rank_and_sorts_missing_last():
    rows = (_chain_row("A", "SPY", iv_rank=0.8), _chain_row("B", "QQQ", iv_rank=0.2), _chain_row("C", "AAPL"))
    filtered = query_stored_eligible_chain(
        ScreenerEligibleChainQuery(filters=({"field": "iv_rank", "minimum": 0.5},)), rows=rows,
        coverage=_coverage("SPY", "QQQ", "AAPL"), underlyers=("SPY", "QQQ", "AAPL"))
    assert [row["contract_ticker"] for row in filtered["data"]["rows"]] == ["A"]
    ordered = query_stored_eligible_chain(ScreenerEligibleChainQuery(sort="iv_rank"), rows=rows,
        coverage=_coverage("SPY", "QQQ", "AAPL"), underlyers=("SPY", "QQQ", "AAPL"))
    assert [row["contract_ticker"] for row in ordered["data"]["rows"]] == ["A", "B", "C"]
    spread = query_stored_eligible_chain(
        ScreenerEligibleChainQuery(filters=({"field": "spread_fraction", "maximum": 0.05},)),
        rows=(_chain_row("W", "SPY", bid="1.00", ask="1.20"), _chain_row("N", "SPY", bid="1.00", ask="1.02")),
        coverage=_coverage("SPY"), underlyers=("SPY",))
    assert [row["contract_ticker"] for row in spread["data"]["rows"]] == ["N"]


# --- Stocks context ----------------------------------------------------------------------------------------------

BOARD_ROW = {"ticker": "AAPL", "rsi": 46.8, "adx": 12.3, "atr_pct": 0.0217, "range_position": 0.873,
             "from_high": -0.0415, "direction": "Long bias", "active_long": 1, "active_short": 0,
             "returns": {"5": -0.0353, "20": 0.0049, "60": 0.0591}}


def test_research_values_map_the_board_and_name_what_is_missing():
    values, missing = research_values(BOARD_ROW)
    assert values == {"return_5": -0.0353, "return_20": 0.0049, "return_60": 0.0591, "rsi_14": 46.8, "adx_14": 12.3,
                      "atr_pct_14": 0.0217, "range_position_52w": 0.873, "from_high_52w": -0.0415,
                      "bias": "LONG_BIAS", "active_setup": "LONG"}
    assert missing == {}
    assert research_values({**BOARD_ROW, "active_long": 2, "active_short": 1})[0]["active_setup"] == "BOTH"
    assert research_values({**BOARD_ROW, "active_long": 0, "active_short": 0})[0]["active_setup"] == "NONE"
    values, missing = research_values({**BOARD_ROW, "rsi": None, "direction": "Unknown"})
    assert "rsi_14" not in values and missing == {"rsi_14": "RESEARCH_VALUE_UNAVAILABLE", "bias": "RESEARCH_VALUE_UNAVAILABLE"}
    assert set(research_values(None)[1].values()) == {"NOT_IN_RESEARCH_UNIVERSE"}


@pytest.mark.parametrize(("event_day", "days", "window"), [
    ("2026-12-09", 5, "NEXT_7_DAYS"), ("2026-12-11", 7, "NEXT_7_DAYS"), ("2026-12-12", 8, "DAYS_8_30"),
    ("2027-01-03", 30, "DAYS_8_30"), ("2027-01-20", 47, "NOT_IN_30_DAYS"),
])
def test_earnings_windows_count_calendar_days_from_the_session(event_day, days, window):
    values, missing = earnings_values({"state": "SCHEDULED", "coverage_end": "2027-03-01"},
                                      [{"ticker": "X", "date": event_day, "status": "SCHEDULED"}],
                                      session=date(2026, 12, 4), instrument_type="CS")
    assert values == {"earnings_in_days": days, "earnings_window": window} and missing == {}


def test_no_earnings_is_said_only_where_coverage_reaches_thirty_days():
    session = date(2026, 12, 4)
    past = [{"date": "2026-12-03", "status": "SCHEDULED"}]  # already reported: not the next one
    covered = earnings_values({"state": "NONE_IN_WINDOW", "coverage_end": "2027-01-17"}, past, session=session,
                              instrument_type="CS")
    assert covered == ({"earnings_window": "NOT_IN_30_DAYS"}, {"earnings_in_days": "NONE_IN_COVERED_WINDOW"})
    short = earnings_values({"state": "NONE_IN_WINDOW", "coverage_end": "2026-12-20"}, [], session=session,
                            instrument_type="CS")
    assert short == ({}, {"earnings_in_days": "EARNINGS_COVERAGE_SHORT", "earnings_window": "EARNINGS_COVERAGE_SHORT"})
    assert earnings_values({"state": "NO_COVERAGE"}, [], session=session, instrument_type="CS")[1]["earnings_window"] \
        == "EARNINGS_COVERAGE_UNAVAILABLE"
    assert earnings_values(None, [], session=session, instrument_type="CS")[1]["earnings_window"] == "EARNINGS_NOT_PUBLISHED"
    assert earnings_values(None, [], session=session, instrument_type="ETF") == (
        {}, {"earnings_in_days": "NOT_APPLICABLE_FUND", "earnings_window": "NOT_APPLICABLE_FUND"})


def test_reference_values_keep_catalog_sectors_and_positive_market_caps():
    assert reference_values({"sector": "Energy", "market_cap": "12345.5"}, instrument_type="CS") == (
        {"sector": "Energy", "market_cap": 12345.5}, {})
    assert reference_values({"sector": None, "market_cap": None}, instrument_type="ETF")[1] == {
        "sector": "NOT_APPLICABLE_FUND", "market_cap": "NOT_APPLICABLE_FUND"}
    assert reference_values({"sector": "Crypto", "market_cap": 0}, instrument_type="CS")[1] == {
        "sector": "SECTOR_NOT_IN_CATALOG", "market_cap": "MARKET_CAP_UNAVAILABLE"}


def _stock(ticker, security_id, kind="CS"):
    return {"ticker": ticker, "security_id": security_id, "eligible": True,
            "values": {"instrument_type": kind, "price": 100.0}, "missing": {}}


def test_join_context_adds_values_with_reasons_and_never_uses_another_sessions_board():
    rows = [_stock("AAPL", "s1"), _stock("SPY", "s2", "ETF")]
    sources = {"research": {"session": "2026-12-04", "rows": [BOARD_ROW]},
               "earnings": {"members": {"AAPL": {"state": "SCHEDULED", "coverage_end": "2027-03-01"}},
                            "events": [{"ticker": "AAPL", "date": "2026-12-10", "status": "SCHEDULED"}],
                            "as_of": "2026-12-04T21:00:00+00:00"}}
    reference = {"s1": {"sector": "IT - Semiconductors & Hardware", "market_cap": 5e12}}
    joined, context = join_context(rows, session=date(2026, 12, 4), sources=sources, reference=reference)
    assert joined[0]["values"]["rsi_14"] == 46.8 and joined[0]["values"]["earnings_window"] == "NEXT_7_DAYS"
    assert joined[0]["values"]["price"] == 100.0 and rows[0]["values"] == {"instrument_type": "CS", "price": 100.0}
    assert joined[1]["missing"]["rsi_14"] == "NOT_IN_RESEARCH_UNIVERSE"
    assert joined[1]["missing"]["earnings_window"] == "NOT_APPLICABLE_FUND"
    assert joined[1]["missing"]["sector"] == "SECURITY_REFERENCE_UNAVAILABLE"
    assert context["coverage"]["rsi_14"] == 1 and context["coverage"]["sector"] == 1 and context["research_status"] == "READY"
    stale, context = join_context(rows, session=date(2026, 12, 5), sources=sources, reference=None)
    assert stale[0]["missing"]["rsi_14"] == "RESEARCH_SESSION_MISMATCH" and context["research_status"] == "RESEARCH_SESSION_MISMATCH"
    nothing, context = join_context(rows, session=date(2026, 12, 4), sources=None, reference=None)
    assert nothing[0]["missing"]["rsi_14"] == "RESEARCH_UNAVAILABLE" and set(context["coverage"].values()) == {0}


def test_context_fields_filter_and_sort_but_turn_off_new_comparisons():
    assert set(FILTER_FIELDS) == set(FIELDS) | set(CONTEXT_FIELDS) and not set(FIELDS) & set(CONTEXT_FIELDS)
    Filter(field="sector", values=["Energy"])
    with pytest.raises(ValidationError):
        Filter(field="sector", values=["Crypto"])
    rows = [dict(_stock("AAA", "a"), values={"instrument_type": "CS", "rsi_14": 25.0}),
            dict(_stock("BBB", "b"), values={"instrument_type": "CS", "rsi_14": 75.0}),
            dict(_stock("CCC", "c"), values={"instrument_type": "CS"}, missing={"rsi_14": "RESEARCH_UNAVAILABLE"})]
    generation = {"version": "stock_screener_workspace_v1", "generation": "g", "session": "2026-12-04", "rows": rows}
    oversold = query_generation(generation, Query(predicate=Predicate(filters=[Filter(field="rsi_14", max=30.0)])))
    assert [row["ticker"] for row in oversold["rows"]] == ["AAA"] and oversold["unknown_count"] == 1
    assert oversold["comparison"]["status"] == "CONTEXT_COMPARISON_NOT_ENABLED"
    ordered = query_generation(generation, Query(sort="rsi_14", descending=True))
    assert [row["ticker"] for row in ordered["rows"]] == ["BBB", "AAA", "CCC"]
    assert ordered["comparison"]["status"] == "PRIOR_SESSION_UNAVAILABLE"  # no context rule: the usual comparison


def test_context_source_cache_is_bounded_and_expires():
    now = [0.0]
    cache = ContextSourceCache(ttl=10, size=2, monotonic=lambda: now[0])
    loads = []
    assert cache.read("a", lambda: loads.append("a") or 1) == 1
    assert cache.read("a", lambda: loads.append("a2") or 2) == 1
    now[0] = 11
    assert cache.read("a", lambda: loads.append("a3") or 3) == 3
    cache.read("b", lambda: 4); cache.read("c", lambda: 5)
    assert len(cache._items) == 2 and loads == ["a", "a3"]


# --- Stocks comparison -------------------------------------------------------------------------------------------

class _Cursor:
    def __init__(self, results=(), fail_on=None):
        self.results, self.fail_on, self.statements = list(results), fail_on, []

    def execute(self, statement, parameters=None):
        self.statements.append((statement, parameters))
        if self.fail_on and self.fail_on in statement:
            raise RuntimeError("read failed")

    def fetchall(self):
        return self.results.pop(0) if self.results else []

    def fetchone(self):
        found = self.results.pop(0) if self.results else None
        return (found[0] if found else None) if isinstance(found, list) else found


def _lineage(actions):
    return {"actions": {"count": 1, "sha256": actions}, "current_quote_bar_id": "x"}


def test_reimported_actions_with_known_content_compare_as_unchanged():
    generation = {"source_cutoff": "2026-12-04T21:00:00+00:00",
                  "lineage": {"s1": _lineage("new1"), "s2": _lineage("new2"), "s3": _lineage("same")}}
    previous = {"source_cutoff": "2026-12-03T21:00:00+00:00",
                "lineage": {"s1": _lineage("old1"), "s2": _lineage("old2"), "s3": _lineage("same")}}
    cursor = _Cursor(results=[[{"security_id": "s2"}]])  # s2 gained an action with new content
    adjusted = RealtimeScreeningRepository._with_reobserved_actions(cursor, generation, previous)
    assert adjusted["lineage"]["s1"]["actions"] == generation["lineage"]["s1"]["actions"]
    assert adjusted["lineage"]["s2"]["actions"] == previous["lineage"]["s2"]["actions"]
    assert adjusted["lineage"]["s3"] is previous["lineage"]["s3"] and previous["lineage"]["s1"]["actions"]["sha256"] == "old1"
    select = next(statement for statement, _ in cursor.statements if statement.startswith("SELECT"))
    assert "IS NOT DISTINCT FROM" in select and "observed_at>%s AND current.observed_at<=%s" in select
    failed = RealtimeScreeningRepository._with_reobserved_actions(_Cursor(fail_on="SELECT"), generation, previous)
    assert failed is previous


def test_previous_session_is_found_in_another_cohort_when_missing_from_this_one(monkeypatch):
    from realtime.portal_compatibility_repository import ScreeningPublicationUnavailable

    repository = RealtimeScreeningRepository.__new__(RealtimeScreeningRepository)
    calls = []

    def load(cursor, cohort, cutoff, *, generation=None, session=None, verify_bars=True):
        calls.append((cohort, session, verify_bars))
        if cohort == "today":
            raise ScreeningPublicationUnavailable("missing")
        return {"session": session, "cohort": cohort}

    monkeypatch.setattr(repository, "_load", load)
    cursor = _Cursor(results=[[{"cohort_id": "yesterday"}]])
    found = repository._previous(cursor, "today", "cutoff", {"previous_expected_session": "2026-12-03",
                                                              "provider_tier": "MASSIVE_ADVANCED"})
    assert found == {"session": "2026-12-03", "cohort": "yesterday"}
    assert calls == [("today", "2026-12-03", False), ("yesterday", "2026-12-03", False)]
    assert cursor.statements[0][1] == ("2026-12-03", "MASSIVE_ADVANCED", "today", "cutoff", "stock_screener_workspace_v1")
    assert repository._previous(_Cursor(results=[[]]), "today", "cutoff", {"previous_expected_session": "2026-12-03"}) is None
    assert repository._previous(_Cursor(), "today", "cutoff", {}) is None


# ---- Dec 6 (user): live price / change / volume during the session -----------------------------------------------

def _live_rows():
    return [
        {"security_id": "a", "ticker": "AAA", "session": "2026-12-03", "values": {"price": 100.0, "change": 0.01, "volume": 5e6, "vs_ema20": 0.02}, "missing": {}},
        {"security_id": "b", "ticker": "BBB", "session": "2026-12-03", "values": {"price": 50.0, "change": -0.02, "volume": 1e6}, "missing": {}},
    ]


def test_live_overlay_replaces_only_price_change_volume_and_marks_members_without_a_bar():
    from datetime import datetime, timezone
    from realtime.screening_live import overlay_live

    bars = {"a": {"close_price": 103.0, "volume": 1_234_567, "bar_end": datetime(2026, 12, 4, 17, 59, tzinfo=timezone.utc), "minute_bars": 209}}
    rows, live = overlay_live(_live_rows(), publication_session="2026-12-03", running="2026-12-04", bars=bars)
    assert rows[0]["values"]["price"] == 103.0
    assert abs(rows[0]["values"]["change"] - 0.03) < 1e-12, "change is measured from the publication's (last) close"
    assert rows[0]["values"]["volume"] == 1_234_567
    assert rows[0]["values"]["vs_ema20"] == 0.02, "daily fields stay the last completed session's"
    assert rows[0]["live"]["previous_close"] == 100.0
    assert rows[1]["values"]["price"] is None and rows[1]["missing"]["price"] == "LIVE_BAR_NOT_YET", "never zero, never yesterday's"
    assert live["status"] == "LIVE" and live["covered"] == 1 and live["total"] == 2 and live["as_of"].startswith("2026-12-04T17:59")


def test_live_overlay_states_when_nothing_is_overlaid():
    from realtime.screening_live import overlay_live

    for running, bars, status in ((None, {}, "SESSION_CLOSED"), ("2026-12-04", None, "LIVE_READ_FAILED"), ("2026-12-04", {}, "NO_LIVE_BARS")):
        rows, live = overlay_live(_live_rows(), publication_session="2026-12-03", running=running, bars=bars)
        assert live["status"] == status
        assert rows[0]["values"]["price"] == 100.0
    rows, live = overlay_live(_live_rows(), publication_session="2026-12-04", running="2026-12-04", bars={"a": {}})
    assert live["status"] == "PUBLICATION_CURRENT"


def test_data_session_is_the_rows_session_not_the_publication_date():
    from realtime.portal_compatibility_repository import _data_session

    # In session the publication is dated today while its rows hold yesterday's bars (Dec 4 copy, 14:35-20:55 UTC).
    assert _data_session({"session": "2026-12-04", "rows": _live_rows()}) == "2026-12-03"
    assert _data_session({"session": "2026-12-04", "rows": []}) == "2026-12-04"


def test_live_rules_turn_the_new_comparison_off_and_others_keep_it():
    from research import screening

    assert screening.LIVE_FIELDS == ("price", "change", "volume")
    source = open(screening.__file__, encoding="utf-8").read()
    assert 'availability = "LIVE_COMPARISON_NOT_ENABLED"' in source
    assert '(generation.get("live") or {}).get("status") == "LIVE" and any(condition.field in LIVE_FIELDS' in source


class _LiveCursor:
    def __init__(self, fail=False):
        self.statements, self.fail, self._rows = [], fail, []

    def execute(self, statement, parameters=None):
        self.statements.append((statement, parameters))
        if self.fail and "bar_head" in statement:
            raise RuntimeError("bar_head unavailable")
        if "FROM rt.instruments" in statement:
            self._rows = [{"security_id": "a", "instrument_id": 11}, {"security_id": "b", "instrument_id": 12}]
        elif "bar_head" in statement:
            self._rows = [{"position": 2, "minute_bars": 5, "open_price": 49, "high_price": 52, "low_price": 48, "close_price": 51.5,
                           "volume": 900, "first_bar_start": "2026-12-04T14:30:00+00:00", "bar_end": "2026-12-04T14:35:00+00:00"}]
        else:
            self._rows = []

    def fetchall(self):
        return self._rows


def test_live_bars_reads_one_statement_for_all_members_and_falls_back_on_failure():
    from datetime import datetime, timezone
    from realtime.portal_compatibility_repository import RealtimeScreeningRepository

    generation = {"provider_tier": "MASSIVE_ADVANCED", "session": "2026-12-04", "rows": _live_rows()}
    mid = datetime(2026, 12, 4, 18, 0, tzinfo=timezone.utc)
    cursor = _LiveCursor()
    running, bars = RealtimeScreeningRepository._live_bars(None, cursor, generation, mid, "2026-12-03")
    assert running == "2026-12-04"
    assert bars == {"b": {"close_price": 51.5, "volume": 900, "bar_end": "2026-12-04T14:35:00+00:00", "minute_bars": 5}}
    live_statements = [statement for statement, _ in cursor.statements if "bar_head" in statement]
    assert len(live_statements) == 1 and cursor.statements[-1][0] == "RELEASE SAVEPOINT screening_live"
    failing = _LiveCursor(fail=True)
    assert RealtimeScreeningRepository._live_bars(None, failing, generation, mid, "2026-12-03") == ("2026-12-04", None)
    assert failing.statements[-1][0] == "ROLLBACK TO SAVEPOINT screening_live"
    # After the close, on a weekend, or for a Developer-tier publication: no read at all.
    for cutoff, tier in ((datetime(2026, 12, 4, 21, 30, tzinfo=timezone.utc), "MASSIVE_ADVANCED"), (mid, "MASSIVE_DEVELOPER")):
        quiet = _LiveCursor()
        _, bars = RealtimeScreeningRepository._live_bars(None, quiet, {**generation, "provider_tier": tier}, cutoff, "2026-12-03")
        assert bars is None and not quiet.statements
