"""r202 integration check (quotes x read), for the MERGED tree only (it needs the "read" builder's LIVE_1M_SQL): with
REALTIME_V2_API_LIVE_1M_QUOTES=ON in a running session, the TICKER_QUOTES_V1 read (`read_batch_compact`) answers every
member as its per-member read does, the 1m overlay included. Copy to backend/tests/realtime/ of the merged tree and run
it there; it mirrors the read builder's `test_batch_read_equals_the_per_member_reads_with_the_switch_on`."""
from datetime import UTC, datetime
from decimal import Decimal

import realtime.ticker_batch_reads as batch_reads
from realtime.ticker_repository import LIVE_1M_QUOTES_SWITCH, LIVE_1M_SQL, RealtimeTickerWorkspaceRepository
from tests.realtime import test_ticker_quotes_snapshot_dec1 as quotes_tests
from tests.realtime.test_live_1m_quotes_dec1 import _aggregate, _minutes


def test_snapshot_read_equals_the_per_member_reads_with_the_1m_layer_on(monkeypatch):
    clock = datetime(2026, 10, 5, 14, 33, 30, tzinfo=UTC)  # Monday: the fixture's next session, open

    class MinuteStore(quotes_tests.QuotesStore):
        def execute(self, sql, params=()):
            if sql == LIVE_1M_SQL:
                self.outer.append(sql)
                self.statements.append(sql)
                open_ = datetime(2026, 10, 5, 13, 30, tzinfo=UTC)
                self.result = []
                for position, instrument in enumerate(params[0], start=1):
                    if instrument % 3 == 0:
                        continue
                    row = _aggregate(_minutes(3, first=open_))
                    row.update(position=position, close_price=Decimal(100 + instrument))
                    self.result.append(row)
                return
            super().execute(sql, params)

    monkeypatch.setattr(quotes_tests, "QuotesStore", MinuteStore)
    monkeypatch.setenv(LIVE_1M_QUOTES_SWITCH, "ON")
    # Developer-tier fixture read as Advanced on both paths (the 1m layer lifts Advanced members only).
    load = RealtimeTickerWorkspaceRepository._load_snapshot

    def advanced(self, *args, **kwargs):
        payload = load(self, *args, **kwargs)
        payload["_chart_source"]["provider_tier"] = "MASSIVE_ADVANCED"
        return payload

    compact = batch_reads._compact_payloads

    def advanced_compact(member, cohort):
        quote, chart = compact(member, cohort)
        for payload in (quote, chart):
            if payload is not None:
                payload["_chart_source"] = dict(payload["_chart_source"], provider_tier="MASSIVE_ADVANCED")
        return quote, chart

    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_load_snapshot", advanced)
    monkeypatch.setattr(batch_reads, "_compact_payloads", advanced_compact)
    for read_mode in ("retained", "current"):
        off = quotes_tests._reader(quotes_tests._store())
        store = quotes_tests._store()
        on = quotes_tests._reader(store)
        expected = {}
        for ticker in quotes_tests.MEMBERS:
            try:
                expected[ticker] = off.read(ticker, "quote", available_by=clock, cohort_id=quotes_tests.COHORT_ID,
                                            read_mode=read_mode)
            except Exception as error:  # noqa: BLE001
                expected[ticker] = type(error).__name__
        report = {}
        values, failed = on.read_batch_compact(quotes_tests.MEMBERS, "quote", available_by=clock,
                                               cohort_id=quotes_tests.COHORT_ID, read_mode=read_mode, report=report)
        assert {**values, **failed} == expected
        assert report["compact_members"] == len(quotes_tests.MEMBERS) and report["payload_members"] == 0
        assert sum(1 for sql in store.outer if sql == LIVE_1M_SQL) == 1
        assert any(value["source"] == "1m_live" for value in values.values())
