"""G86 rename (Nov 23) on a disposable V2 database: the resident with REALTIME_V2_TICKER_RENAME_HISTORY ON prepares
META's REFERENCE (four ledger requests, the rename recorded in the stage coverage) and its weekly / monthly adjusted
history around 2022-06-09 (FB before, the boundary from both tickers' daily bars with two ledger requests), and every
bar is persisted under META's security with its provenance. Offline: recorded / fixture payloads only."""
from __future__ import annotations

from datetime import date
from uuid import uuid4

import pytest
from psycopg2.extras import Json

from realtime.advanced_equity_preparation import (
    AdvancedEquityPreparationResident,
    EquityPreparationLimits,
    MassiveEquityPreparationSource,
    load_ticker_changes_cursor,
)
from tests.realtime.test_advanced_equity_preparation_v2_db import (
    EFFECTIVE_SESSION,
    HISTORY_SESSION,
    WORK_AT,
    _provider,
    _setup_desired_change,
)
from tests.realtime.test_g86_ticker_rename_nov23 import FIXTURE, META_CHANGE, META_RECORD, MONTHS, WEEKS, _ProviderClient
from v2_database import disposable_v2_database, requires_v2_database

pytestmark = requires_v2_database


class _Client(_ProviderClient):
    def fetch_ticker_overview(self, ticker, *, as_of_date=None):
        self.calls.append(("OVERVIEW", ticker))
        # The shared setup adds the new member as a SECTOR_ETF intent, whose binding needs an ETF identity; the asset
        # type plays no part in the rename rule.
        return dict(META_RECORD, type="ETF")

    def fetch_splits(self, start, end, *, ticker=None):
        self.calls.append(("SPLITS", ticker))
        return ()

    def fetch_dividends(self, start, end, *, ticker=None):
        self.calls.append(("DIVIDENDS", ticker))
        return ()

    def fetch_ticker_events(self, identifier):
        self.calls.append(("EVENTS", identifier))
        return dict(FIXTURE["ticker_events"]["results"])


def _targets(cursor, revision_id):
    common = {"effective_session_date": EFFECTIVE_SESSION.isoformat(),
              "history_through_session": HISTORY_SESSION.isoformat()}
    for stage, target in {
        "REFERENCE": {**common, "window_start": "2025-10-06", "window_end": HISTORY_SESSION.isoformat()},
        "ADJUSTED_DAILY": {**common, "interval_sessions": {
            "1mo": [value.isoformat() for value in MONTHS],
            "1wk": [value.isoformat() for value in WEEKS],
        }},
    }.items():
        cursor.execute(
            "UPDATE rt.realtime_equity_preparation_work SET target=%s "
            "WHERE revision_id=%s AND ticker='META' AND stage=%s",
            (Json(target), str(revision_id), stage),
        )


def test_meta_rename_is_prepared_with_ledger_requests_and_fb_history_under_meta():
    with disposable_v2_database(f"test_realtime_v2_g86_rename_{uuid4().hex[:8]}") as pool:
        _baseline, desired = _setup_desired_change(pool, ticker="META")
        connection = pool.getconn()
        try:
            with connection.cursor() as cursor:
                _targets(cursor, desired.revision.revision_id)
            connection.commit()
        finally:
            pool.putconn(connection)
        client = _Client()
        source = MassiveEquityPreparationSource(client, ticker_events=True)
        limits = EquityPreparationLimits(maximum_requests_per_chunk=4)

        def run_once():
            return AdvancedEquityPreparationResident(
                _provider(pool), source, owner_id=uuid4(), clock=lambda: WORK_AT, limits=limits,
                ticker_rename_history=True,
            ).run_once()

        reference = run_once()
        assert (reference.ticker, reference.stage, reference.status) == ("META", "REFERENCE", "COMPLETE")
        assert reference.provider_requests == 4
        results = []
        while True:
            result = run_once()
            assert result.ticker == "META" and result.stage == "ADJUSTED_DAILY", result
            assert result.status in {"PROGRESSED", "COMPLETE"}, result
            results.append(result)
            if result.status == "COMPLETE":
                break
        assert [result.provider_requests for result in results] == [1, 2, 1, 1, 2, 1]
        assert not [call for call in client.calls if call[0] == "META" and call[2] < date(2022, 6, 9)]
        connection = pool.getconn()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT ledger.endpoint_class,ledger.state,count(*) FROM rt.provider_request_ledger AS ledger "
                    "WHERE ledger.authorization_reference LIKE 'equity-preparation:'||%s||':%%' "
                    "GROUP BY 1,2 ORDER BY 1,2",
                    (str(desired.revision.revision_id),),
                )
                by_endpoint = cursor.fetchall()
                cursor.execute(
                    "SELECT security_id FROM rt.realtime_equity_preparation_work "
                    "WHERE revision_id=%s AND ticker='META' AND stage='REFERENCE'",
                    (str(desired.revision.revision_id),),
                )
                security_id = cursor.fetchone()[0]
                changes = load_ticker_changes_cursor(cursor, (security_id,))
                cursor.execute(
                    "SELECT interval,session_date,close_price,ticker,security_id::text,quality_codes "
                    "FROM rt.bar_revisions WHERE security_id=%s AND interval IN ('1wk','1mo') "
                    "AND adjustment_basis='ADJUSTED' ORDER BY interval,session_date",
                    (security_id,),
                )
                bars = cursor.fetchall()
        finally:
            pool.putconn(connection)
        assert ("PREP_REFERENCE", "COMPLETE", 4) in by_endpoint
        assert ("PREP_ADJUSTED_DAILY", "COMPLETE", 8) in by_endpoint
        assert not [row for row in by_endpoint if row[1] not in {"COMPLETE"}]
        assert list(changes.values()) == [META_CHANGE]
        assert len(bars) == len(MONTHS) + len(WEEKS)
        assert {row[3] for row in bars} == {"META"} and {row[4] for row in bars} == {str(security_id)}
        assert min(row[2] for row in bars) > 100  # FB / META scale; the ETF's ~$15 never stored
        for interval, session, _close, _ticker, _security, codes in bars:
            if session < date(2022, 6, 6):
                assert "PREDECESSOR_TICKER:FB" in codes, (interval, session, codes)
            if session in {date(2022, 6, 10), date(2022, 6, 30)}:
                assert "TICKER_CHANGE_BOUNDARY_FROM_DAILY_V1" in codes, (interval, session, codes)
            if session > date(2022, 6, 30):
                assert codes == ["EXPLICIT_ADVANCED_REST_REPAIR_V1"], (interval, session, codes)


@pytest.mark.parametrize("switch", (False,))
def test_switch_off_keeps_three_reference_requests_on_the_database(switch):
    with disposable_v2_database(f"test_realtime_v2_g86_off_{uuid4().hex[:8]}") as pool:
        _baseline, desired = _setup_desired_change(pool, ticker="META")
        connection = pool.getconn()
        try:
            with connection.cursor() as cursor:
                _targets(cursor, desired.revision.revision_id)
            connection.commit()
        finally:
            pool.putconn(connection)
        client = _Client()
        result = AdvancedEquityPreparationResident(
            _provider(pool), MassiveEquityPreparationSource(client, ticker_events=switch), owner_id=uuid4(),
            clock=lambda: WORK_AT, ticker_rename_history=switch,
        ).run_once()
        assert (result.stage, result.status, result.provider_requests) == ("REFERENCE", "COMPLETE", 3)
        assert not [call for call in client.calls if call[0] == "EVENTS"]
        connection = pool.getconn()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT count(*) FROM rt.provider_request_ledger "
                    "WHERE authorization_reference LIKE 'equity-preparation:'||%s||':%%'",
                    (str(desired.revision.revision_id),),
                )
                assert cursor.fetchone()[0] == 3
                cursor.execute(
                    "SELECT coverage ? 'ticker_events' FROM rt.realtime_equity_preparation_work "
                    "WHERE revision_id=%s AND ticker='META' AND stage='REFERENCE'",
                    (str(desired.revision.revision_id),),
                )
                assert cursor.fetchone()[0] is False
        finally:
            pool.putconn(connection)
