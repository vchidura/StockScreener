"""G86 rename part and first-trade gap (Nov 23).

META: before 2022-06-09 the provider's META is another security (the Roundhill Metaverse ETF until early 2022, then no
bars). With REALTIME_V2_TICKER_RENAME_HISTORY=ON the REFERENCE stage reads the provider's ticker events, the adjusted
periods before the change come from FB, the week / month holding 2022-06-09 is built from both tickers' daily bars, and
everything is stored under META's security with the source ticker recorded. OFF (or no rename event): unchanged.

SNDK / SPCX: a listing date before the provider's first bar (when-issued weeks, the listing day) is a first-trade gap:
preparation, the rollover, the ticker projection and screening accept it within MAXIMUM_LISTING_GAP_SESSIONS.

Recorded payloads: tests/realtime/fixtures/g86_meta_fb_rename_v1.json (META and the ETF from the legacy history; FB
synthetic, see its provenance)."""
from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlparse
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from options.calendar import OptionExchangeCalendar
from realtime import advanced_equity_rollover as rollover_module
from realtime.advanced_equity_preparation import (
    AdvancedEquityPreparationResident,
    BoundedPolygonEquityPreparationClient,
    EquityPreparationBlockedError,
    EquityPreparationClaim,
    EquityPreparationFetchRequest,
    EquityPreparationLimits,
    EquityPreparationSourceError,
    EquityPreparationStage,
    EquityPreparationUnavailableError,
    MassiveEquityPreparationSource,
    TICKER_CHANGE_BOUNDARY,
    TICKER_CHANGE_CURRENT,
    TICKER_CHANGE_PREDECESSOR,
    TICKER_EVENTS_REFERENCE_SLOTS,
    TickerChange,
    adjusted_daily_chunk_slots,
    adjusted_period_sessions,
    load_ticker_changes_cursor,
    reserve_equity_preparation_provider_requests_cursor,
    ticker_change_from_events,
    ticker_change_side,
    ticker_rename_history_enabled,
)
from realtime.advanced_realtime_desired_state import DesiredMemberKind
from realtime.equity_history import (
    MAXIMUM_LISTING_GAP_SESSIONS,
    equity_history_coordinates,
    listed_history_matches,
    listing_gap_period,
)
from realtime.ticker_projection import _listed_history_complete

UTC = timezone.utc
NY = ZoneInfo("America/New_York")
CAL = OptionExchangeCalendar("XNYS")
FIXTURE = json.loads(
    (Path(__file__).resolve().parent / "fixtures" / "g86_meta_fb_rename_v1.json").read_text(encoding="utf-8")
)
CHANGE_DATE = date(2022, 6, 9)
META_CHANGE = TickerChange("META", "FB", CHANGE_DATE, None, "BBG000MM2P62")
CHECKED = datetime(2026, 11, 23, 23, tzinfo=UTC)


def _claim(**changes):
    values = {
        "revision_id": UUID(int=1),
        "intent_id": UUID(int=6),
        "security_id": UUID(int=2),
        "member_kind": DesiredMemberKind.EQUITY,
        "ticker": "META",
        "stage": EquityPreparationStage.ADJUSTED_DAILY,
        "stage_order": 20,
        "target": {},
        "watermark": {},
        "coverage": {"available_intervals": {}},
        "attempts": 1,
        "failure_streak": 0,
        "lease_owner": UUID(int=3),
        "lease_epoch": 1,
        "lease_until": CHECKED + timedelta(minutes=5),
        "source_cohort_id": UUID(int=4),
        "instrument_id": 10,
    }
    values.update(changes)
    return EquityPreparationClaim(**values)


def _t(day):
    return int(datetime.combine(day, time.min, tzinfo=NY).timestamp() * 1000)


def _strip(row):
    return {key: value for key, value in row.items() if key != "date" and value is not None}


class _ProviderClient:
    """Provider-shaped adjusted aggregates built from the fixture's daily rows. The provider's META before the rename
    is the ETF (and nothing Feb-May 2022); FB ends on 2022-06-08."""

    def __init__(self, daily=None):
        source = FIXTURE["daily"]
        self.daily = daily or {"FB": source["FB"], "META": [*source["META_ETF"], *source["META"]]}
        self.calls = []

    def fetch_native_bars(self, ticker, interval, start, end, *, adjusted):
        self.calls.append((ticker, interval, start, end, adjusted))
        rows = [row for row in self.daily.get(ticker, ()) if start <= date.fromisoformat(row["date"]) <= end]
        if interval == "1d":
            return tuple(_strip(row) for row in rows)
        groups = {}
        for row in rows:
            day = date.fromisoformat(row["date"])
            key = day - timedelta(days=(day.weekday() + 1) % 7) if interval == "1wk" else day.replace(day=1)
            groups.setdefault(key, []).append(row)
        aggregates = []
        for key, members in sorted(groups.items()):
            volume = sum(row["v"] for row in members)
            aggregates.append({
                "t": _t(key), "o": members[0]["o"], "h": max(row["h"] for row in members),
                "l": min(row["l"] for row in members), "c": members[-1]["c"], "v": volume,
                "vw": round(sum(row["vw"] * row["v"] for row in members) / volume, 4),
                "n": sum(row["n"] for row in members),
            })
        return tuple(aggregates)


def _period_ends(interval, first, last):
    """Plan-style sessions: the last session of each complete week / month between first and last."""
    days = []
    day = CAL.session_on_or_after(first)
    while day <= last:
        days.append(day)
        day = CAL.next_session_date(day)
    ends = []
    for day in days:
        following = CAL.next_session_date(day)
        if interval == "1wk" and following.isocalendar()[:2] != day.isocalendar()[:2]:
            ends.append(day)
        elif interval == "1mo" and following.month != day.month:
            ends.append(day)
    return ends


def _run_adjusted(client, target, *, change=META_CHANGE, listing_date=None, limits=EquityPreparationLimits()):
    """Drives the ADJUSTED_DAILY stage chunk by chunk like the resident (watermark and coverage carried)."""
    source = MassiveEquityPreparationSource(client, ticker_events=False)
    claim = _claim(target=target)
    chunks = []
    while True:
        request = EquityPreparationFetchRequest(
            claim, CHECKED, limits, listing_date=listing_date, ticker_change=change,
        )
        chunk = source.fetch(request)
        chunk.validate(request)
        chunks.append(chunk)
        if chunk.complete:
            return chunks
        claim = replace(claim, watermark=chunk.watermark_after, coverage=chunk.coverage_after)


MONTHS = _period_ends("1mo", date(2022, 1, 1), date(2022, 8, 31))
WEEKS = _period_ends("1wk", date(2022, 4, 25), date(2022, 7, 29))
TARGET = {"interval_sessions": {
    "1mo": [value.isoformat() for value in MONTHS],
    "1wk": [value.isoformat() for value in WEEKS],
}}


# ---- the switch and the provider's ticker events -------------------------------------------------------------------

def test_switch_values():
    assert ticker_rename_history_enabled({}) is False
    assert ticker_rename_history_enabled({"REALTIME_V2_TICKER_RENAME_HISTORY": "off"}) is False
    assert ticker_rename_history_enabled({"REALTIME_V2_TICKER_RENAME_HISTORY": " ON "}) is True
    with pytest.raises(ValueError, match="must be OFF or ON"):
        ticker_rename_history_enabled({"REALTIME_V2_TICKER_RENAME_HISTORY": "1"})


def test_ticker_change_from_the_recorded_meta_events():
    change, events = ticker_change_from_events("META", FIXTURE["ticker_events"]["results"], source_id="BBG000MM2P62")
    assert change == META_CHANGE
    assert events == [["2012-05-18", "FB"], ["2022-06-09", "META"]]
    assert TickerChange.from_payload(json.loads(json.dumps(change.payload()))) == change


@pytest.mark.parametrize(("ticker", "events", "expected"), (
    ("AAPL", [("2003-09-10", "AAPL")], None),  # the listing only
    ("SNDK", [("2025-02-13", "SNDK")], None),  # a new security, no predecessor
    ("META", [], None),
    ("META", [("2012-05-18", "FB"), ("2022-06-09", "METB")], None),  # the newest event names another ticker
    ("C", [("2015-01-02", "A"), ("2020-03-02", "B"), ("2023-05-01", "C")], ("B", "2023-05-01", "2020-03-02")),
    ("B", [("2015-01-02", "A"), ("2020-03-02", "B"), ("2021-01-04", "B")], ("A", "2020-03-02", None)),
))
def test_ticker_change_rule(ticker, events, expected):
    results = {"events": [
        {"type": "ticker_change", "date": day, "ticker_change": {"ticker": name}} for day, name in events
    ] + [{"type": "other", "date": "2024-01-02"}]}
    change, _read = ticker_change_from_events(ticker, results)
    if expected is None:
        assert change is None
    else:
        assert (change.predecessor, change.change_date.isoformat(),
                None if change.chain_before is None else change.chain_before.isoformat()) == expected


def test_period_sides_around_the_rename():
    side = lambda interval, day: ticker_change_side(CAL, interval, day, META_CHANGE)  # noqa: E731
    assert side("1d", date(2022, 6, 8)) == TICKER_CHANGE_PREDECESSOR
    assert side("1d", date(2022, 6, 9)) == TICKER_CHANGE_BOUNDARY
    assert side("1d", date(2022, 6, 10)) == TICKER_CHANGE_CURRENT
    assert side("1wk", date(2022, 6, 3)) == TICKER_CHANGE_PREDECESSOR
    assert side("1wk", date(2022, 6, 10)) == TICKER_CHANGE_BOUNDARY
    assert side("1wk", date(2022, 6, 17)) == TICKER_CHANGE_CURRENT
    assert side("1mo", date(2022, 5, 31)) == TICKER_CHANGE_PREDECESSOR
    assert side("1mo", date(2022, 6, 30)) == TICKER_CHANGE_BOUNDARY
    assert side("1mo", date(2022, 7, 29)) == TICKER_CHANGE_CURRENT
    assert ticker_change_side(CAL, "1mo", date(2022, 5, 31), None) == TICKER_CHANGE_CURRENT
    assert adjusted_period_sessions(CAL, "1wk", date(2022, 6, 10)) == tuple(
        date(2022, 6, day) for day in (6, 7, 8, 9, 10)
    )


# ---- ADJUSTED_DAILY with the rename --------------------------------------------------------------------------------

def test_meta_weekly_and_monthly_history_comes_from_fb_before_the_rename_and_never_from_the_etf():
    client = _ProviderClient()
    chunks = _run_adjusted(client, TARGET)
    bars = [fact for chunk in chunks for fact in chunk.bars]
    # Never the provider's META before the rename (the ETF), never FB after it.
    assert not [call for call in client.calls if call[0] == "META" and call[2] < CHANGE_DATE]
    assert not [call for call in client.calls if call[0] == "FB" and call[3] >= CHANGE_DATE]
    assert all(call[4] is True for call in client.calls)
    # The boundary periods are built from both tickers' daily bars (two requests each).
    assert ("FB", "1d", date(2022, 6, 1), date(2022, 6, 8), True) in client.calls
    assert ("META", "1d", date(2022, 6, 9), date(2022, 6, 30), True) in client.calls
    assert ("FB", "1d", date(2022, 6, 6), date(2022, 6, 8), True) in client.calls
    assert ("META", "1d", date(2022, 6, 9), date(2022, 6, 10), True) in client.calls
    assert [chunk.provider_requests for chunk in chunks] == [1, 2, 1, 1, 2, 1]
    # Every bar is the member's: META's security, instrument and ticker; FB scale, never the ETF's ~$15.
    assert {(fact.revision.ticker, fact.revision.security_id, fact.instrument_id) for fact in bars} == {
        ("META", UUID(int=2), 10)
    }
    assert min(fact.revision.close_price for fact in bars) > Decimal(100)
    for fact in bars:
        assert (fact.revision.bar_start, fact.revision.bar_end) == equity_history_coordinates(
            CAL, fact.revision.interval, fact.revision.session_date,
        )[0]
    by_key = {(fact.revision.interval, fact.revision.session_date): fact.revision for fact in bars}
    assert sorted(day for interval, day in by_key if interval == "1mo") == MONTHS
    assert sorted(day for interval, day in by_key if interval == "1wk") == WEEKS
    # Provenance: source ticker on every bar built from FB.
    for (interval, day), revision in by_key.items():
        side = ticker_change_side(CAL, interval, day, META_CHANGE)
        codes = set(revision.quality_codes)
        assert "EXPLICIT_ADVANCED_REST_REPAIR_V1" in codes
        if side == TICKER_CHANGE_PREDECESSOR:
            assert "PREDECESSOR_TICKER:FB" in codes and "TICKER_CHANGE_BOUNDARY_FROM_DAILY_V1" not in codes
        elif side == TICKER_CHANGE_BOUNDARY:
            assert {"PREDECESSOR_TICKER:FB", "TICKER_CHANGE_BOUNDARY_FROM_DAILY_V1"} <= codes
        else:
            assert codes == {"EXPLICIT_ADVANCED_REST_REPAIR_V1"}
    # June 2022 = FB June 1-8 then META June 9-30, aggregated from the daily rows.
    fb = {row["date"]: row for row in FIXTURE["daily"]["FB"]}
    meta = {row["date"]: row for row in FIXTURE["daily"]["META"]}
    june = by_key[("1mo", date(2022, 6, 30))]
    june_rows = [fb[key] for key in sorted(fb) if key >= "2022-06-01"] + [
        meta[key] for key in sorted(meta) if key <= "2022-06-30"
    ]
    assert june.open_price == Decimal(str(fb["2022-06-01"]["o"]))
    assert june.close_price == Decimal(str(meta["2022-06-30"]["c"]))
    assert june.high_price == Decimal(str(max(row["h"] for row in june_rows)))
    assert june.low_price == Decimal(str(min(row["l"] for row in june_rows)))
    assert june.volume == Decimal(str(sum(row["v"] for row in june_rows)))
    week = by_key[("1wk", date(2022, 6, 10))]
    assert week.open_price == Decimal(str(fb["2022-06-06"]["o"]))
    assert week.close_price == Decimal(str(meta["2022-06-10"]["c"]))
    # Coverage and lineage record where each period came from.
    final = chunks[-1].coverage_after
    assert final["available_intervals"] == {"1mo:ADJUSTED": len(MONTHS), "1wk:ADJUSTED": len(WEEKS)}
    assert final["predecessor_periods"] == {"1mo:ADJUSTED": 5, "1wk:ADJUSTED": 6}
    assert final["ticker_change_boundary"] == {"1mo:ADJUSTED": "2022-06-30", "1wk:ADJUSTED": "2022-06-10"}
    assert final["ticker_change"] == META_CHANGE.payload()
    boundary = next(chunk for chunk in chunks if chunk.provider_requests == 2)
    assert boundary.source_lineage["derivation"] == "TICKER_CHANGE_BOUNDARY_FROM_DAILY_V1"
    assert boundary.source_lineage["continuity"]["predecessor_last_close"] == "196.64"
    assert boundary.source_lineage["continuity"]["first_open"] == "194.28"
    assert chunks[0].source_lineage["source_ticker"] == "FB"


def test_the_rename_chunks_reserve_two_requests_only_at_the_boundary():
    claim = _claim(target=TARGET)
    assert adjusted_daily_chunk_slots(claim, None, CAL) == 1
    assert adjusted_daily_chunk_slots(claim, META_CHANGE, CAL) == 1
    boundary = MONTHS.index(date(2022, 6, 30))
    assert adjusted_daily_chunk_slots(
        replace(claim, watermark={"interval_index": 0, "session_index": boundary}), META_CHANGE, CAL,
    ) == 2
    assert adjusted_daily_chunk_slots(
        replace(claim, watermark={"interval_index": 2, "session_index": 0}), META_CHANGE, CAL,
    ) == 1


@pytest.mark.parametrize(("scale", "reason"), (
    (Decimal("0.065"), "TICKER_CHANGE_BASIS_DISCONTINUOUS:FB:2022-06-08"),  # another security's prices (the ETF)
    (Decimal("2"), "TICKER_CHANGE_BASIS_DISCONTINUOUS:FB:2022-06-08"),  # a 2:1 split not applied to the predecessor
))
def test_a_discontinuous_adjusted_basis_blocks_instead_of_storing(scale, reason):
    daily = {
        "FB": [dict(row, o=float(Decimal(str(row["o"])) * scale), h=float(Decimal(str(row["h"])) * scale),
                    l=float(Decimal(str(row["l"])) * scale), c=float(Decimal(str(row["c"])) * scale),
                    vw=float(Decimal(str(row["vw"])) * scale)) for row in FIXTURE["daily"]["FB"]],
        "META": FIXTURE["daily"]["META"],
    }
    target = {"interval_sessions": {"1mo": [date(2022, 6, 30).isoformat()]}}
    with pytest.raises(EquityPreparationBlockedError, match=reason):
        _run_adjusted(_ProviderClient(daily), target)


def test_the_boundary_needs_every_daily_session_of_both_tickers():
    daily = {
        "FB": [row for row in FIXTURE["daily"]["FB"] if row["date"] != "2022-06-07"],
        "META": FIXTURE["daily"]["META"],
    }
    with pytest.raises(EquityPreparationUnavailableError, match="TICKER_CHANGE_BOUNDARY_COVERAGE_INCOMPLETE"):
        _run_adjusted(_ProviderClient(daily), {"interval_sessions": {"1wk": [date(2022, 6, 10).isoformat()]}})


def test_rollover_and_bootstrap_never_reread_the_history_before_the_rename():
    source = MassiveEquityPreparationSource(_ProviderClient(), ticker_events=False)
    target = {"interval_sessions": {"1mo": [date(2022, 5, 31).isoformat()]}}
    request = EquityPreparationFetchRequest(
        _claim(target=target), CHECKED, EquityPreparationLimits(),
        history_sessions=(date(2022, 5, 31),), ticker_change=META_CHANGE,
    )
    with pytest.raises(EquityPreparationBlockedError, match="TICKER_CHANGE_HISTORY_REQUIRES_PREPARATION:FB:2022-06-09"):
        source.fetch(request)
    assert source.client.calls == []


def test_a_rename_chain_inside_the_depth_is_blocked_with_its_reason():
    chained = replace(META_CHANGE, chain_before=date(2022, 3, 1))
    with pytest.raises(EquityPreparationBlockedError, match="TICKER_CHANGE_CHAIN_INSIDE_HISTORY:FB:2022-03-01"):
        _run_adjusted(_ProviderClient(), TARGET, change=chained)


# ---- OFF / no rename: unchanged ------------------------------------------------------------------------------------

def _renamed_daily(ticker):
    source = FIXTURE["daily"]
    rows = [*source["FB"], *source["META"]]
    return {ticker: rows}


@pytest.mark.parametrize("target", (
    TARGET,
    {"interval_sessions": {"1d": [row["date"] for row in FIXTURE["daily"]["META"]][:45]}},
))
def test_without_a_recorded_change_every_chunk_is_identical(target):
    """A member without a rename (ticker_change None, the only value OFF can produce) gets the same chunks whether the
    source runs with ticker events ON or OFF: same requests, bars, coverage and lineage."""
    off_client, on_client = _ProviderClient(_renamed_daily("AAPL")), _ProviderClient(_renamed_daily("AAPL"))
    claim = _claim(ticker="AAPL", target=target)

    def run(client, ticker_events):
        source = MassiveEquityPreparationSource(client, ticker_events=ticker_events)
        current, chunks = claim, []
        while True:
            chunk = source.fetch(EquityPreparationFetchRequest(current, CHECKED, EquityPreparationLimits()))
            chunks.append(chunk)
            if chunk.complete:
                return chunks
            current = replace(current, watermark=chunk.watermark_after, coverage=chunk.coverage_after)

    assert run(off_client, False) == run(on_client, True)
    assert off_client.calls == on_client.calls
    assert all(call[0] == "AAPL" for call in off_client.calls)


# ---- REFERENCE: the ticker events request ----------------------------------------------------------------------------

META_RECORD = {
    "ticker": "META", "name": "Meta Platforms, Inc. Class A Common Stock", "active": True, "type": "CS",
    "market": "stocks", "list_date": "2012-05-18", "composite_figi": "BBG000MM2P62", "cik": "0001326801",
    "share_class_figi": "BBG001SQCQB8", "primary_exchange": "XNAS", "sic_code": "7370",
    "sic_description": "SERVICES-COMPUTER PROGRAMMING, DATA PROCESSING, ETC.",
}


class _Response:
    def __init__(self, status, payload):
        self.status_code = status
        self.payload = payload
        self.content = json.dumps(payload).encode("utf-8")

    def json(self):
        return self.payload


class _ReferenceSession:
    def __init__(self, record=META_RECORD, events=FIXTURE["ticker_events"], events_status=200):
        self.record = record
        self.events = events
        self.events_status = events_status
        self.calls = []

    def get(self, url, *, params, headers, timeout):
        path = urlparse(url).path
        self.calls.append((path, dict(params)))
        if path.endswith("/events"):
            return _Response(self.events_status, self.events if self.events_status == 200 else {"status": "NOT_FOUND"})
        if path.startswith("/v3/reference/tickers/"):
            return _Response(200, {"results": self.record})
        return _Response(200, {"results": []})


def _reference(session, *, ticker_events, contract=None, slots=TICKER_EVENTS_REFERENCE_SLOTS):
    target = {"history_through_session": "2026-11-23", "window_start": "2025-10-06", "window_end": "2026-11-23"}
    if contract:
        target["contract"] = contract
    reservations = tuple(SimpleNamespace(request_id=UUID(int=500 + slot)) for slot in range(slots))
    source = MassiveEquityPreparationSource(
        BoundedPolygonEquityPreparationClient("test-key", session=session), ticker_events=ticker_events,
    )
    claim = _claim(ticker=session.record["ticker"], stage=EquityPreparationStage.REFERENCE, stage_order=10,
                   security_id=None, target=target)
    limits = EquityPreparationLimits(maximum_requests_per_chunk=TICKER_EVENTS_REFERENCE_SLOTS)
    request = EquityPreparationFetchRequest(claim, CHECKED, limits, provider_reservations=reservations)
    chunk = source.fetch(request)
    chunk.validate(request)
    return chunk


def test_reference_on_asks_the_events_of_the_composite_figi_and_records_the_rename():
    session = _ReferenceSession()
    chunk = _reference(session, ticker_events=True)
    assert chunk.provider_requests == 4
    assert session.calls[-1] == ("/vX/reference/tickers/BBG000MM2P62/events", {"types": "ticker_change"})
    events = chunk.coverage_after["ticker_events"]
    assert events["ticker_change"] == META_CHANGE.payload()
    assert events["id"] == "BBG000MM2P62" and events["status"] == "OK"
    assert chunk.source_lineage["endpoint_classes"] == ["TICKER_OVERVIEW", "SPLITS", "DIVIDENDS", "TICKER_EVENTS"]


def test_reference_off_is_unchanged_and_on_without_a_rename_only_adds_the_record():
    off = _reference(_ReferenceSession(), ticker_events=False, slots=3)
    assert off.provider_requests == 3 and "ticker_events" not in off.coverage_after
    assert off.source_lineage["endpoint_classes"] == ["TICKER_OVERVIEW", "SPLITS", "DIVIDENDS"]
    plain = dict(META_RECORD, ticker="AAPL", composite_figi="BBG000B9XRY4", name="Apple Inc.")
    on = _reference(
        _ReferenceSession(record=plain, events={"results": {"events": [
            {"type": "ticker_change", "date": "2003-09-10", "ticker_change": {"ticker": "AAPL"}},
        ]}}),
        ticker_events=True,
    )
    assert on.coverage_after["ticker_events"]["ticker_change"] is None
    assert {key: value for key, value in on.coverage_after.items() if key != "ticker_events"} == {
        key: value for key, value in _reference(
            _ReferenceSession(record=plain), ticker_events=False, slots=3,
        ).coverage_after.items()
    }


def test_reference_events_404_is_no_rename_and_the_rollover_refresh_never_asks():
    missing = _reference(_ReferenceSession(events_status=404), ticker_events=True)
    assert missing.coverage_after["ticker_events"]["status"] == "NOT_FOUND"
    assert missing.coverage_after["ticker_events"]["ticker_change"] is None
    assert missing.provider_requests == 4
    session = _ReferenceSession()
    rollover = _reference(session, ticker_events=True, contract="advanced-equity-rollover-v1", slots=3)
    assert rollover.provider_requests == 3 and "ticker_events" not in rollover.coverage_after
    assert not [path for path, _params in session.calls if path.endswith("/events")]


def test_the_events_request_needs_its_reserved_fourth_slot():
    with pytest.raises(EquityPreparationSourceError, match="REFERENCE_SOURCE_REQUEST_FAILED"):
        _reference(_ReferenceSession(), ticker_events=True, slots=3)


def test_resident_requires_four_requests_per_chunk_with_the_switch_on():
    with pytest.raises(ValueError, match="maximum_requests_per_chunk >= 4"):
        AdvancedEquityPreparationResident(MagicMock(), MagicMock(), owner_id=UUID(int=9), ticker_rename_history=True)
    AdvancedEquityPreparationResident(
        MagicMock(), MagicMock(), owner_id=UUID(int=9), ticker_rename_history=True,
        limits=EquityPreparationLimits(maximum_requests_per_chunk=4),
    )
    resident = AdvancedEquityPreparationResident(MagicMock(), MagicMock(), owner_id=UUID(int=9))
    assert resident.ticker_rename_history is False


def test_explicit_slots_are_bounded_by_the_chunk_limit():
    cursor = MagicMock()
    claim = _claim(stage=EquityPreparationStage.REFERENCE, target={"effective_session_date": "2026-11-24"})
    with pytest.raises(ValueError, match="slots are invalid"):
        reserve_equity_preparation_provider_requests_cursor(
            cursor, claim, checked_at=CHECKED, limits=EquityPreparationLimits(), slots=4,
        )
    with pytest.raises(ValueError, match="slots are invalid"):
        reserve_equity_preparation_provider_requests_cursor(
            cursor, replace(claim, stage=EquityPreparationStage.DERIVED_INTERVALS), checked_at=CHECKED,
            limits=EquityPreparationLimits(), slots=1,
        )
    cursor.execute.assert_not_called()


def test_load_ticker_changes_reads_the_newest_reference_record():
    cursor = MagicMock()
    cursor.fetchall.return_value = [
        (str(UUID(int=2)), META_CHANGE.payload()),
        (str(UUID(int=3)), None),
    ]
    assert load_ticker_changes_cursor(cursor, {UUID(int=2), UUID(int=3)}) == {UUID(int=2): META_CHANGE}
    sql = cursor.execute.call_args[0][0]
    assert "stage='REFERENCE'" in sql and "status='COMPLETE'" in sql and "ticker_events" in sql
    cursor = MagicMock()
    cursor.fetchall.return_value = [{"security_id": str(UUID(int=2)), "ticker_change": json.dumps(META_CHANGE.payload())}]
    assert load_ticker_changes_cursor(cursor, [UUID(int=2)]) == {UUID(int=2): META_CHANGE}
    assert load_ticker_changes_cursor(MagicMock(), ()) == {}


# ---- rollover --------------------------------------------------------------------------------------------------------

class _PlanCursor:
    def __init__(self, ticker, list_date, change):
        self.ticker, self.list_date, self.change = ticker, list_date, change
        self.sql = ""

    def execute(self, sql, _params=()):
        self.sql = sql

    def fetchone(self):
        if "realtime_desired_current" in self.sql:
            return {"revision_id": str(UUID(int=1)), "effective_session_date": date(2026, 11, 24),
                    "source_cohort_id": str(UUID(int=50))}
        if "corporate_action_coverage" in self.sql:
            return {"received_at": CHECKED}
        return {"effective_to": CHECKED + timedelta(days=7)}

    def fetchall(self):
        if "realtime_desired_member_intents" in self.sql:
            return [{"intent_id": str(UUID(int=7)), "ticker": self.ticker, "member_kind": "EQUITY",
                     "security_id": str(UUID(int=2)), "instrument_id": 10}]
        if "ref.security_revisions" in self.sql:
            return [{"security_id": str(UUID(int=2)), "active": True, "list_date": self.list_date,
                     "delisted_date": None, "ticker": self.ticker, "observed_at": CHECKED}]
        if "realtime_equity_preparation_work" in self.sql:
            return [{"security_id": str(UUID(int=2)),
                     "ticker_change": None if self.change is None else self.change.payload()}]
        raise AssertionError(f"unexpected query: {self.sql[:80]}")


def _planned_sessions(monkeypatch, *, change, ticker_rename_history):
    seen = {}

    def missing(_cursor, member, *, interval, sessions, listing_date, **_kwargs):
        seen[interval] = sessions
        return ()

    monkeypatch.setattr(rollover_module, "_missing_sessions_cursor", missing)
    rollover_module.plan_equity_rollover_cursor(
        _PlanCursor("META", date(2012, 5, 18), change), checked_at=CHECKED, calendar=CAL,
        ticker_rename_history=ticker_rename_history,
    )
    return seen


def test_rollover_plan_leaves_out_the_periods_before_and_holding_the_rename(monkeypatch):
    off = _planned_sessions(monkeypatch, change=META_CHANGE, ticker_rename_history=False)
    on = _planned_sessions(monkeypatch, change=META_CHANGE, ticker_rename_history=True)
    unchanged = _planned_sessions(monkeypatch, change=None, ticker_rename_history=True)
    assert off == unchanged  # no recorded change: the same plan as OFF
    assert on["1d"] == off["1d"]  # the daily depth starts after 2022
    for interval in ("1wk", "1mo"):
        assert on[interval] == tuple(
            session for session in off[interval]
            if ticker_change_side(CAL, interval, session, META_CHANGE) == TICKER_CHANGE_CURRENT
        )
        assert min(on[interval]) > CHANGE_DATE and min(off[interval]) < CHANGE_DATE


def test_rollover_does_not_refetch_the_first_trade_gap(monkeypatch):
    weeks = (date(2025, 2, 14), date(2025, 2, 21), date(2025, 2, 28), date(2025, 3, 7))

    def history(_cursor, **_kwargs):
        rows = []
        for session in weeks[2:]:
            start, end = equity_history_coordinates(CAL, "1wk", session)[0]
            rows.append({"session_date": session, "bar_start": start, "bar_end": end,
                         "stale_adjustment_lineage": False})
        return SimpleNamespace(rows=rows)

    monkeypatch.setattr(rollover_module, "load_equity_history_cursor", history)
    member = SimpleNamespace(security_id=UUID(int=2), ticker="SNDK")
    kwargs = dict(cohort_id=UUID(int=50), interval="1wk", sessions=weeks, checked_at=CHECKED,
                  adjustments_through=date(2026, 11, 23), calendar=CAL, maximum_facts_per_chunk=1000)
    assert rollover_module._missing_sessions_cursor(None, member, **kwargs) == weeks[:2]  # unchanged without a listing
    assert rollover_module._missing_sessions_cursor(None, member, listing_date=date(2025, 2, 13), **kwargs) == ()


# ---- first-trade gap: preparation, projection, screening -------------------------------------------------------------

def _row(start):
    return {"t": int(start.timestamp() * 1000), "o": 100, "h": 101, "l": 99, "c": 100.5, "v": 1000, "vw": 100.2, "n": 9}


class _BarsClient:
    def __init__(self, interval, sessions):
        self.interval, self.sessions = interval, sessions
        self.calls = []

    def fetch_native_bars(self, ticker, interval, start, end, *, adjusted):
        self.calls.append((ticker, interval, start, end, adjusted))
        rows = []
        for session in self.sessions:
            if interval == "1wk":
                rows.append(_row(datetime.combine(session - timedelta(days=session.weekday() + 1), time.min, tzinfo=NY)))
            else:
                rows.append(_row(datetime.combine(session, time.min, tzinfo=NY)))
        return tuple(rows)


def _gap_chunk(interval, selected, returned, listing_date):
    claim = _claim(ticker="SNDK", target={"interval_sessions": {interval: [day.isoformat() for day in selected]}})
    return MassiveEquityPreparationSource(_BarsClient(interval, returned), ticker_events=False).fetch(
        EquityPreparationFetchRequest(claim, CHECKED, EquityPreparationLimits(), listing_date=listing_date),
    )


def test_sndk_when_issued_weeks_are_recorded_as_a_first_trade_gap():
    weeks = (date(2025, 2, 14), date(2025, 2, 21), date(2025, 2, 28), date(2025, 3, 7))
    chunk = _gap_chunk("1wk", weeks, weeks[2:], date(2025, 2, 13))
    assert chunk.complete is True
    assert chunk.coverage_after["available_intervals"] == {"1wk:ADJUSTED": 2}
    assert chunk.coverage_after["listing_gap_periods"] == {"1wk:ADJUSTED": 2}
    assert chunk.source_lineage["listing_gap_sessions"] == ["2025-02-14", "2025-02-21"]
    assert [fact.revision.session_date for fact in chunk.bars] == list(weeks[2:])
    # Without the listing date, or with a hole after the first bar, the chunk stays incomplete as before.
    with pytest.raises(EquityPreparationUnavailableError, match="ADJUSTED_HISTORY_COVERAGE_INCOMPLETE"):
        _gap_chunk("1wk", weeks, weeks[2:], None)
    with pytest.raises(EquityPreparationUnavailableError, match="ADJUSTED_HISTORY_COVERAGE_INCOMPLETE"):
        _gap_chunk("1wk", weeks, (weeks[0], weeks[3]), date(2025, 2, 13))


def test_spcx_listing_day_without_a_bar_and_the_gap_bound():
    days = []
    day = date(2026, 6, 12)
    while day <= date(2026, 7, 10):
        days.append(day)
        day = CAL.next_session_date(day)
    days = tuple(days)
    chunk = _gap_chunk("1d", days, days[1:], date(2026, 6, 12))
    assert chunk.coverage_after["listing_gap_periods"] == {"1d:ADJUSTED": 1}
    assert chunk.coverage_after["available_intervals"] == {"1d:ADJUSTED": len(days) - 1}
    limit = MAXIMUM_LISTING_GAP_SESSIONS
    assert listing_gap_period(CAL, "1d", days[limit], date(2026, 6, 12)) is True
    assert listing_gap_period(CAL, "1d", days[limit + 1], date(2026, 6, 12)) is False
    with pytest.raises(EquityPreparationUnavailableError, match="ADJUSTED_HISTORY_COVERAGE_INCOMPLETE"):
        _gap_chunk("1d", days, days[limit + 2:], date(2026, 6, 12))


def _warmup(adjusted_coverage, required):
    stage_rows = [
        ("REFERENCE", "COMPLETE", {"sector_ready": True, "corporate_actions_ready": True}),
        ("ADJUSTED_DAILY", "COMPLETE", adjusted_coverage),
        ("NATIVE_INTRADAY", "COMPLETE", {"available_intervals": {}}),
        ("DERIVED_INTERVALS", "COMPLETE", {"available_intervals": {"1h:RAW_UNADJUSTED": 2}}),
    ]
    cursor = MagicMock()
    cursor.fetchall.return_value = stage_rows

    @contextmanager
    def transaction(*_args, **_kwargs):
        yield SimpleNamespace(cursor=cursor)

    resident = AdvancedEquityPreparationResident(
        SimpleNamespace(transaction=transaction), MagicMock(), owner_id=UUID(int=9), ticker_rename_history=False,
    )
    return resident._warmup(EquityPreparationFetchRequest(
        _claim(stage=EquityPreparationStage.TECHNICAL_WARMUP, stage_order=50, target={
            "required_adjusted_daily_bars": 2, "required_derived_hourly_bars": 2,
            "required_adjusted_intervals": required, "declared_products": ["EQUITY_BARS"],
        }),
        CHECKED, EquityPreparationLimits(),
    ))


def test_warmup_accepts_the_first_trade_gap_and_reports_the_rename():
    chunk = _warmup({"available_intervals": {"1d:ADJUSTED": 2, "1wk:ADJUSTED": 90}, "listing_date": "2025-02-13",
                     "not_listed_before_listing": {"1wk:ADJUSTED": 169},
                     "listing_gap_periods": {"1wk:ADJUSTED": 2}}, {"1wk:ADJUSTED": 261})
    assert chunk.coverage_after["history_shortened"]["periods_without_trades_after_listing"] == {"1wk:ADJUSTED": 2}
    with pytest.raises(EquityPreparationUnavailableError, match="1wk:ADJUSTED:PORTAL_HISTORY_INCOMPLETE"):
        _warmup({"available_intervals": {"1d:ADJUSTED": 2, "1wk:ADJUSTED": 90}, "listing_date": "2025-02-13",
                 "not_listed_before_listing": {"1wk:ADJUSTED": 169}}, {"1wk:ADJUSTED": 261})
    renamed = _warmup({"available_intervals": {"1d:ADJUSTED": 2, "1mo:ADJUSTED": 60},
                       "ticker_change": META_CHANGE.payload(), "predecessor_periods": {"1mo:ADJUSTED": 7},
                       "ticker_change_boundary": {"1mo:ADJUSTED": "2022-06-30"}}, {"1mo:ADJUSTED": 60})
    assert renamed.coverage_after["ticker_change"]["predecessor"] == "FB"
    assert renamed.coverage_after["ticker_change"]["boundary_periods"] == {"1mo:ADJUSTED": "2022-06-30"}
    assert "history_shortened" not in renamed.coverage_after


def test_listed_history_matches():
    weeks = (date(2025, 2, 7), date(2025, 2, 14), date(2025, 2, 21), date(2025, 2, 28))
    sndk = date(2025, 2, 13)
    assert listed_history_matches(CAL, "1wk", weeks, weeks, None) is True
    assert listed_history_matches(CAL, "1wk", weeks, weeks[1:], sndk) is True  # listed periods (Nov 15 rule)
    assert listed_history_matches(CAL, "1wk", weeks, weeks[3:], sndk) is True  # minus the when-issued weeks
    assert listed_history_matches(CAL, "1wk", weeks, weeks[1:], None) is False
    assert listed_history_matches(CAL, "1wk", weeks, (weeks[1], weeks[3]), sndk) is False  # a hole is not a gap
    assert listed_history_matches(CAL, "1wk", weeks, (), sndk) is False
    old = date(2012, 5, 18)  # listed long before the depth: only the plan's periods match
    assert listed_history_matches(CAL, "1wk", weeks, weeks[1:], old) is False
    facts = tuple(SimpleNamespace(revision=SimpleNamespace(session_date=day)) for day in weeks[3:])
    assert _listed_history_complete("1wk", weeks, facts, sndk) is True
    assert _listed_history_complete("1wk", weeks, facts, None) is False


# ---- screening: a member listed inside the 283 sessions (SPCX) -----------------------------------------------------

def _listed_member_inputs(*, listing_offset, gap=0, with_list_date=True):
    from tests.realtime.test_screening_vertical_slice import screening_fixture

    inputs = screening_fixture()
    member = inputs.members[0]
    ticker = member["ticker"]
    sessions = sorted({
        row["session_date"] for row in inputs.bars
        if row["ticker"] == ticker and row["interval"] == "1d" and row["adjustment_basis"] == "ADJUSTED"
    })
    listing = sessions[-listing_offset]
    first_bar = sessions[-listing_offset + gap]
    bars = tuple(
        row for row in inputs.bars
        if not (row["ticker"] == ticker and row["interval"] == "1d" and row["adjustment_basis"] == "ADJUSTED"
                and row["session_date"] < first_bar)
    )
    members = (dict(member, list_date=listing if with_list_date else None), *inputs.members[1:])
    return replace(inputs, bars=bars, members=members), ticker


@pytest.mark.parametrize("gap", (0, 1))
def test_screening_keeps_a_member_listed_inside_the_window(gap):
    from realtime.screening_projection import produce_realtime_screening

    inputs, ticker = _listed_member_inputs(listing_offset=114, gap=gap)
    generation = produce_realtime_screening(inputs)
    unavailable = {item["ticker"] for item in generation.manifest.get("source_unavailable_members") or ()}
    assert ticker not in unavailable
    row = next(row for row in generation.rows if row.ticker == ticker)
    assert row.payload["values"]["price"] is not None
    # Fields needing more history than the listing has are INSUFFICIENT_HISTORY, not a failed member.
    assert "INSUFFICIENT_HISTORY" in set(row.payload["missing"].values())


def test_screening_still_requires_the_full_window_without_a_listing_date():
    from realtime.screening_projection import produce_realtime_screening

    inputs, ticker = _listed_member_inputs(listing_offset=114, with_list_date=False)
    generation = produce_realtime_screening(inputs)
    unavailable = {item["ticker"]: item["reason"] for item in generation.manifest["source_unavailable_members"]}
    assert "requires exact 283 retained sessions" in unavailable[ticker]


def test_rename_older_than_the_calendar_is_current_nov23_live():
    """Nov 23 live: MS (MWD -> MS, 2006-01-17) crash-looped preparation with DateOutOfBounds - the XNYS calendar
    starts 20 years back. A rename years before every retained period leaves each period under the current ticker."""
    ms_change = TickerChange("MS", "MWD", date(2006, 1, 17), None, "BBG000BLZRJ2")
    for interval, day in (("1d", date(2025, 10, 8)), ("1wk", date(2021, 11, 12)), ("1mo", date(2021, 10, 29)),
                          ("1d", date(2026, 11, 20))):
        assert ticker_change_side(CAL, interval, day, ms_change) == TICKER_CHANGE_CURRENT
    # A change inside the guard keeps the original boundary logic (META's own week still a boundary).
    assert ticker_change_side(CAL, "1wk", date(2022, 6, 10), META_CHANGE) != TICKER_CHANGE_CURRENT
