from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
import json
import math
from uuid import UUID, NAMESPACE_URL, uuid5

from fastapi.testclient import TestClient
import pytest

from realtime.contracts import EQUITY_VALIDATION_UNIVERSE, canonical_json, canonical_sha256
from realtime.equity_interval_derivation import (
    derive_realtime_interval_facts,
)
from realtime.equity_portal_history import (
    build_realtime_equity_portal_history_plan, build_realtime_equity_portal_history_package,
)
from realtime.equity_history import EquityHistoryScope
from realtime.equity_validation_history import SplitAction, SplitCoverage
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from realtime.portal_compatibility_repository import BoundedCache
from realtime.portal_projection import build_portal_snapshot
from realtime.portal_projection_repository import RETENTION_HOT_AND_KEPT, persist_portal_snapshot_cursor
from realtime.preflight import ProviderTier
from realtime.screening_projection import RealtimeScreeningInput
from realtime.screening_repository import load_realtime_screening_input
from realtime.ticker_projection import (
    TICKER_WORKSPACE_VERSION, _chart_point, _fact, _intraday_expected_count,
    produce_realtime_ticker_workspace,
    project_realtime_ticker_workspace,
    produce_realtime_ticker_workspace_summary,
)
from realtime.ticker_repository import (
    RealtimeTickerWorkspaceRepository,
    materialize_realtime_ticker_workspace,
)
import realtime.ticker_repository as ticker_repository
from realtime.database_access import RealtimeDatabaseRole
from realtime.worker_database import RealtimeProcessDatabase
from tests.realtime.test_equity_validation_history import COHORT_ID, OBSERVED_AT, _bar, _security
from tests.realtime.portal_v2_support import PortalV2Statements

EVIDENCE_RESOLUTION_PREFIXES = (
    "SELECT cohort_id, evidence_id, evidence_type, market_time, payload_sha256",
    "SELECT evidence.cohort_id, evidence.evidence_id, evidence.evidence_type",
)
from unittest.mock import MagicMock
import exchange_calendars
from pathlib import Path


@lru_cache(maxsize=4)
def ticker_fixture(
    tickers=EQUITY_VALIDATION_UNIVERSE.equity_tickers,
    session=date(2026, 10, 2),
):
    plan = build_realtime_equity_portal_history_plan(session)
    calendar = exchange_calendars.get_calendar("XNYS")
    facts, members, actions, coverage = [], [], [], []
    for instrument, ticker in enumerate(tickers, 1):
        security = _security(ticker)
        members.append(dict(
            security_id=security.security_id, ticker=ticker, instrument_id=instrument,
            security_revision_id=security.security_revision_id, company_name=f"{ticker} synthetic company",
            security_type="ETF" if ticker in {"SPY", "QQQ", "IWM"} else "CS",
            exchange=security.primary_exchange, effective_from=security.effective_from,
            observed_at=security.observed_at, payload_sha256=security.payload_sha256,
            active=True, cik=f"{instrument:010d}", composite_figi=f"BBG{instrument:09d}",
            share_class_figi=f"BBG{instrument + 100:09d}", sic_code="3571",
            sic_description="Electronic Computers", sector="Information Technology",
            industry="Electronic Computers", list_date=date(1980, 12, 12), delisted_date=None,
            weighted_shares=1000000, free_float=None, free_float_percent=None,
            market_cap=1000000000,
        ))
        split_date = plan.adjusted_sessions[20]
        if ticker == "NFLX":
            actions.append(dict(
                action_id=uuid5(NAMESPACE_URL, "ticker-nflx-split"), security_id=security.security_id,
                ticker=ticker, action_type="SPLIT", effective_date=split_date, split_from="1", split_to="10",
                received_at=OBSERVED_AT, payload_sha256=canonical_sha256(("split", ticker)),
            ))
        coverage.append(dict(
            coverage_id=uuid5(NAMESPACE_URL, f"ticker-coverage:{ticker}"), security_id=security.security_id,
            action_type="SPLIT", window_start=plan.adjusted_sessions[0], window_end=plan.session_date,
            received_at=OBSERVED_AT, response_action_count=1 if ticker == "NFLX" else 0,
            response_sha256=canonical_sha256(("coverage-response", ticker)),
            payload_sha256=canonical_sha256(("coverage", ticker)),
        ))
        native = []
        for index, session in enumerate(plan.adjusted_sessions):
            start = calendar.session_open(str(session)).to_pydatetime()
            end = calendar.session_close(str(session)).to_pydatetime()
            close = Decimal(str(round(100 + instrument * 5 + index * .02 + math.sin(index / 7) * 5, 4)))

            def fact(interval, begin, finish, slot, adjusted):
                original = _bar(ticker, instrument, interval, begin, finish, adjusted=adjusted, index=slot)
                revision = replace(
                    original.revision, open_price=close - 1, high_price=close + 2,
                    low_price=close - 2, close_price=close, vwap=close,
                    system_observed_at=finish + timedelta(minutes=1), replay_available_at=OBSERVED_AT,
                )
                return replace(original, revision=revision)

            native.append(fact("1d", start, end, index, True))
            if session in plan.raw_sessions:
                cursor, slot = start, 0
                while cursor < end:
                    finish = min(cursor + timedelta(minutes=5), end)
                    native.append(fact("5m", cursor, finish, index * 100 + slot, False))
                    cursor, slot = finish, slot + 1
            if session in plan.one_minute_sessions:
                cursor, slot = start, 0
                while cursor < end:
                    finish = min(cursor + timedelta(minutes=1), end)
                    native.append(fact("1m", cursor, finish, index * 1000 + slot, False))
                    cursor, slot = finish, slot + 1
        for index, session in enumerate(plan.monthly_sessions):
            month_start = date(session.year, session.month, 1)
            sessions = calendar.sessions_in_range(str(month_start), str(session))
            start = calendar.session_open(sessions[0]).to_pydatetime()
            end = calendar.session_close(sessions[-1]).to_pydatetime()
            monthly = fact("1mo", start, end, index, True)
            native.append(replace(monthly, revision=replace(monthly.revision, session_date=session)))
        for index, session in enumerate(plan.weekly_sessions):
            iso = session.isocalendar()
            week_start = date.fromisocalendar(iso.year, iso.week, 1)
            sessions = calendar.sessions_in_range(str(week_start), str(session))
            start = calendar.session_open(sessions[0]).to_pydatetime()
            end = calendar.session_close(sessions[-1]).to_pydatetime()
            weekly = fact("1wk", start, end, index, True)
            native.append(replace(weekly, revision=replace(weekly.revision, session_date=session)))
        package = build_realtime_equity_portal_history_package(
            security, native, plan=plan, observed_at=OBSERVED_AT,
            ingestion_segment_id=uuid5(NAMESPACE_URL, f"ticker-derived:{ticker}"),
            split_coverage=SplitCoverage(ticker, plan.adjusted_sessions[0], plan.session_date, OBSERVED_AT),
            split_actions=(SplitAction(ticker, split_date, "1", "10"),) if ticker == "NFLX" else (),
        )
        facts.extend(package.facts)
    bars = []
    for fact in facts:
        b = fact.revision
        bars.append(dict(
            bar_revision_id=b.bar_revision_id, security_id=b.security_id, instrument_id=fact.instrument_id,
            ticker=b.ticker, cohort_id=fact.cohort_id, provider_tier=fact.provider_tier.value,
            interval=b.interval, session_date=b.session_date, session_scope=b.session_scope.value,
            adjustment_basis="ADJUSTED" if b.adjusted else "RAW_UNADJUSTED",
            bar_start=b.bar_start, bar_end=b.bar_end, open=float(b.open_price), high=float(b.high_price),
            low=float(b.low_price), close=float(b.close_price), volume=float(b.volume), vwap=float(b.vwap) if b.vwap else None,
            transaction_count=b.transaction_count, source_kind=b.source_kind.value,
            source_revision_ids=b.source_bar_revision_ids, observed_at=b.system_observed_at,
            replay_available_at=b.replay_available_at, provider_published_at=b.provider_published_at,
            availability_mode=b.availability_mode.value, ingestion_segment_id=b.ingestion_segment_id,
            is_final=b.is_final, payload_sha256=b.payload_sha256,
            quality_codes=b.quality_codes,
        ))
    return RealtimeScreeningInput(
        cohort_id=COHORT_ID, provider_tier=ProviderTier.MASSIVE_DEVELOPER, source_manifest_sha256="a" * 64,
        source_generation=3, session=plan.session_date, cutoff=OBSERVED_AT, members=tuple(members),
        bars=tuple(bars), actions=tuple(actions), coverage=tuple(coverage),
    )


def test_recovery_calendar_enumerates_every_completed_decision_interval():
    from realtime.ticker_projection import completed_ticker_decision_windows

    windows = completed_ticker_decision_windows(date(2026, 10, 9))
    assert len(windows) == 22
    assert {interval: sum(candidate == interval for candidate, _ in windows)
            for interval in ("30m", "1h", "1d", "1wk", "1mo")} == {
                "30m": 13, "1h": 7, "1d": 1, "1wk": 1, "1mo": 0,
            }
    assert all(end <= datetime(2026, 10, 9, 20, tzinfo=timezone.utc) for _, end in windows)
    early = completed_ticker_decision_windows(date(2026, 11, 27))
    assert sum(interval == "30m" for interval, _ in early) == 7
    assert sum(interval == "1h" for interval, _ in early) == 4


def test_ordinary_close_excludes_daily_period_decisions_until_close_run():
    from realtime.screening_repository import screening_history_window
    from realtime.ticker_projection import completed_ticker_decision_windows

    session = date(2026, 10, 9)
    close = datetime(2026, 10, 9, 20, 0, tzinfo=timezone.utc)
    ordinary = completed_ticker_decision_windows(
        session,
        include_session_close=False,
    )
    closing = completed_ticker_decision_windows(session)

    assert not {interval for interval, _ in ordinary} & {
        "1d",
        "1wk",
        "1mo",
    }
    assert {interval for interval, _ in closing} >= {"1d", "1wk"}
    assert ordinary[-1][1] == close
    ordinary_start, ordinary_params = screening_history_window(
        session,
        include_portal_history=True,
        cutoff=close,
        complete_session_history=False,
    )
    closing_start, closing_params = screening_history_window(
        session,
        include_portal_history=True,
        cutoff=close,
        complete_session_history=True,
    )
    assert ordinary_params[1] == date(2026, 10, 8)
    assert closing_params[1] == session
    assert ordinary_start < closing_start


def test_partial_session_intraday_counts_replace_the_oldest_retained_session():
    calendar = exchange_calendars.get_calendar("XNYS")
    session = date(2026, 10, 15)
    cutoff = datetime(2026, 10, 15, 19, 15, tzinfo=timezone.utc)
    plan = build_realtime_equity_portal_history_plan(session)

    assert (plan.raw_sessions[0], plan.raw_sessions[-1], len(plan.raw_sessions)) == (
        date(2026, 6, 9), session, 90,
    )
    assert (plan.one_minute_sessions[0], plan.one_minute_sessions[-1],
            len(plan.one_minute_sessions)) == (date(2026, 10, 9), session, 5)
    assert {
        interval: _intraday_expected_count(calendar, plan, session, cutoff, interval)
        for interval in ("1m", "5m", "15m", "30m", "1h")
    } == {
        "1m": 1905,
        "5m": 7011,
        "15m": 2337,
        "30m": 1168,
        "1h": 628,
    }


def _minutes_from_five(rows):
    """Minute parents for a session older than the 1m chart window; only its source closure holds them."""
    minutes = []
    for row in rows:
        for index in range(5):
            start = row["bar_start"] + timedelta(minutes=index)
            first = index == 0
            minutes.append(dict(
                row, interval="1m", bar_start=start, bar_end=start + timedelta(minutes=1),
                bar_revision_id=uuid5(NAMESPACE_URL, f"closure-minute:{row['bar_revision_id']}:{index}"),
                source_revision_ids=(),
                open=row["open"] if first else row["close"],
                high=row["high"] if first else row["close"],
                low=row["low"] if first else row["close"],
                volume=row["volume"] if first else 0.0,
                vwap=None,
            ))
    return minutes


def advanced_closing_fixture():
    return advanced_stream_fixture()


def advanced_next_session_fixture(sessions_back=1):
    """The session after a stream session: its 5m stay DERIVED, in the bound history cohort."""
    return advanced_stream_fixture(sessions_back=sessions_back, bound=True)


def _bound_stream_history(original, stream_session):
    calendar = exchange_calendars.get_calendar("XNYS")
    before = calendar.session_open(str(original.session)).to_pydatetime()
    cohort = uuid5(NAMESPACE_URL, "prior-stream-cohort")
    return replace(
        original,
        bars=tuple(
            dict(row, cohort_id=cohort) if row["session_date"] == stream_session else row
            for row in original.bars
        ),
        history_source_cohort_id=cohort,
        history_source_provider_tier=ProviderTier.MASSIVE_ADVANCED,
        history_before=before,
        history_binding_sha256="b" * 64,
        history_scopes=(EquityHistoryScope(cohort, ProviderTier.MASSIVE_ADVANCED, before, "b" * 64),),
    )


@lru_cache(maxsize=4)
def advanced_stream_fixture(sessions_back=0, bound=False):
    original = ticker_fixture(("SPY",))
    calendar = exchange_calendars.get_calendar("XNYS")
    session = calendar.session_offset(str(original.session), -sessions_back).date()
    if bound:
        original = _bound_stream_history(original, session)
    close = calendar.session_close(str(original.session)).to_pydatetime()
    inputs = replace(
        original, provider_tier=ProviderTier.MASSIVE_ADVANCED,
        cutoff=close, known_by=original.cutoff,
        members=tuple(
            dict(row, observed_at=calendar.session_open(str(original.session)).to_pydatetime())
            for row in original.members if row["ticker"] == "SPY"
        ),
        coverage=tuple(
            dict(row, received_at=close)
            for row in original.coverage if row["security_id"] == _security("SPY").security_id
        ),
        bars=tuple(
            dict(
                row, provider_tier="MASSIVE_ADVANCED",
                quality_codes=(
                    ("EXPLICIT_ADVANCED_REST_REPAIR_V1",)
                    if row["source_kind"] == "NATIVE_REST" else row.get("quality_codes", ())
                ),
            )
            for row in original.bars if row["ticker"] == "SPY"
        ),
    )
    minute_rows = tuple(
        dict(
            row, source_kind="REALTIME_STREAM", availability_mode="LIVE_OBSERVED",
            journal_generation=uuid5(NAMESPACE_URL, "closing-journal"),
            stream_session_id=uuid5(NAMESPACE_URL, "closing-stream"),
            source_offset=index, ingestion_segment_id=None,
        )
        for index, row in enumerate((
            tuple(
                row for row in inputs.bars
                if row["interval"] == "1m" and row["session_date"] == session
            )
            or _minutes_from_five(sorted(
                (
                    row for row in inputs.bars
                    if row["interval"] == "5m" and row["session_date"] == session
                ),
                key=lambda row: row["bar_start"],
            ))
        ), 1)
    )
    security = _security("SPY")
    minute_facts = tuple(_fact(row, inputs) for row in minute_rows)
    five = derive_realtime_interval_facts(
        security, minute_facts, target_interval="5m", observed_at=original.cutoff,
        ingestion_segment_id=uuid5(NAMESPACE_URL, "closing-stream-five"),
    )
    derived = {
        (fact.revision.interval, fact.revision.bar_start): fact
        for fact in (
            *five,
            *(
                fact for interval in ("15m", "30m", "1h", "1d")
                for fact in derive_realtime_interval_facts(
                    security, five, target_interval=interval, observed_at=original.cutoff,
                    ingestion_segment_id=uuid5(NAMESPACE_URL, f"closing-stream-{interval}"),
                )
            ),
        )
    }
    rows = []
    for row in inputs.bars:
        if row["session_date"] == session and row["adjustment_basis"] == "RAW_UNADJUSTED":
            if row["interval"] == "1m":
                continue
            fact = derived.get((row["interval"], row["bar_start"]))
            if fact is not None:
                bar = fact.revision
                row = dict(
                    row, bar_revision_id=bar.bar_revision_id, source_kind="DERIVED",
                    availability_mode=bar.availability_mode.value,
                    source_revision_ids=bar.source_bar_revision_ids,
                    payload_sha256=bar.payload_sha256, observed_at=bar.system_observed_at,
                    ingestion_segment_id=bar.ingestion_segment_id,
                    open=float(bar.open_price), high=float(bar.high_price),
                    low=float(bar.low_price), close=float(bar.close_price), volume=float(bar.volume),
                    vwap=None if bar.vwap is None else float(bar.vwap),
                )
        rows.append(row)
    return replace(inputs, bars=tuple((*rows, *minute_rows)))


def test_ticker_availability_uses_the_provider_tier_delay():
    calendar = exchange_calendars.get_calendar("XNYS")
    session_open = calendar.session_open("2026-10-02").to_pydatetime()
    market_time = session_open + timedelta(minutes=280)
    available_by = market_time + timedelta(seconds=30)

    state = ticker_repository._availability(
        market_time,
        available_by,
        "1m",
        ProviderTier.MASSIVE_ADVANCED.value,
    )

    assert state["status"] == "READY"
    assert state["expected_market_time"] == market_time.isoformat()
    with pytest.raises(
        ticker_repository.TickerPublicationUnavailable,
        match="ahead of the provider-qualified watermark",
    ):
        ticker_repository._availability(
            market_time,
            available_by,
            "1m",
            ProviderTier.MASSIVE_DEVELOPER.value,
        )


def test_advanced_projection_retains_a_complete_five_minute_prefix():
    inputs = advanced_stream_fixture()
    calendar = exchange_calendars.get_calendar("XNYS")
    next_session = calendar.next_session(str(inputs.session)).date()
    prior_open = calendar.session_open(
        str(inputs.session)
    ).to_pydatetime()
    session_open = calendar.session_open(
        str(next_session)
    ).to_pydatetime()
    cutoff = session_open + timedelta(minutes=280)
    shift = session_open - prior_open
    source_minutes = tuple(
        row for row in inputs.bars
        if row["session_date"] == inputs.session
        and row["interval"] == "1m"
        and row["bar_end"] + shift <= cutoff
    )
    minute_rows = tuple(
        dict(
            row,
            session_date=next_session,
            bar_start=row["bar_start"] + shift,
            bar_end=row["bar_end"] + shift,
            bar_revision_id=uuid5(
                NAMESPACE_URL,
                (
                    "partial-prefix-minute:"
                    f"{row['bar_start'] + shift}"
                ),
            ),
            payload_sha256=canonical_sha256(
                (
                    "partial-prefix-minute",
                    row["payload_sha256"],
                    row["bar_start"] + shift,
                )
            ),
            observed_at=row["bar_end"] + shift,
            journal_generation=uuid5(
                NAMESPACE_URL,
                "partial-prefix-journal",
            ),
            stream_session_id=uuid5(
                NAMESPACE_URL,
                "partial-prefix-stream",
            ),
            source_offset=index,
        )
        for index, row in enumerate(source_minutes, 1)
    )
    security = _security("SPY")
    minute_facts = tuple(_fact(row, inputs) for row in minute_rows)
    five = derive_realtime_interval_facts(
        security,
        minute_facts,
        target_interval="5m",
        observed_at=cutoff,
        ingestion_segment_id=uuid5(
            NAMESPACE_URL,
            "partial-prefix-five",
        ),
    )
    retained_five = five[:-1]
    derived = (
        *retained_five,
        *(
            fact
            for interval in ("15m", "30m", "1h")
            for fact in derive_realtime_interval_facts(
                security,
                retained_five,
                target_interval=interval,
                observed_at=cutoff,
                ingestion_segment_id=uuid5(
                    NAMESPACE_URL,
                    f"partial-prefix-{interval}",
                ),
            )
        ),
    )

    def derived_row(fact):
        bar = fact.revision
        template = next(
            row for row in inputs.bars
            if row["interval"] == bar.interval
            and row["adjustment_basis"] == "RAW_UNADJUSTED"
        )
        return dict(
            template,
            session_date=bar.session_date,
            bar_start=bar.bar_start,
            bar_end=bar.bar_end,
            bar_revision_id=bar.bar_revision_id,
            source_kind=bar.source_kind.value,
            availability_mode=bar.availability_mode.value,
            source_revision_ids=bar.source_bar_revision_ids,
            payload_sha256=bar.payload_sha256,
            observed_at=bar.system_observed_at,
            ingestion_segment_id=bar.ingestion_segment_id,
            open=float(bar.open_price),
            high=float(bar.high_price),
            low=float(bar.low_price),
            close=float(bar.close_price),
            volume=float(bar.volume),
            vwap=None if bar.vwap is None else float(bar.vwap),
        )

    projection = project_realtime_ticker_workspace(
        replace(
            inputs,
            session=next_session,
            cutoff=cutoff,
            known_by=max(inputs.recorded_by, cutoff),
            bars=(
                *inputs.bars,
                *minute_rows,
                *(derived_row(fact) for fact in derived),
            ),
            coverage=tuple(
                dict(
                    row,
                    window_end=next_session,
                    received_at=cutoff,
                    payload_sha256=canonical_sha256(
                        (
                            "partial-prefix-coverage",
                            next_session,
                        )
                    ),
                )
                for row in inputs.coverage
            ),
        )
    )
    payload = projection.snapshots[0].payload

    retained_five_end = cutoff - timedelta(minutes=5)
    assert {
        "1m",
        "5m",
        "15m",
        "30m",
        "1h",
    } <= set(payload["chart_refs"])
    assert payload["chart_market_times"]["1m"] == cutoff.isoformat()
    assert (
        payload["chart_market_times"]["5m"]
        == retained_five_end.isoformat()
    )
    assert (
        payload["missing_producers"]["raw_history"]
        == "LATEST_5M_FINALIZATION_PENDING"
    )
    assert payload["quote"]["source"] == "5m"
    assert payload["quote"]["as_of"] == retained_five_end.isoformat()


def test_advanced_closing_projection_accepts_verified_stream_derived_five_minute_bars():
    inputs = advanced_closing_fixture()
    projection = project_realtime_ticker_workspace(inputs)
    assert projection.snapshots
    assert all(snapshot.generated_at == inputs.cutoff for snapshot in projection.snapshots)


def test_ordinary_exact_close_keeps_current_five_minute_session_but_not_daily_decisions():
    from realtime.screening_projection import produce_realtime_screening

    current = advanced_closing_fixture()
    prior = ticker_fixture(("SPY",), date(2026, 10, 1))
    inputs = replace(
        current,
        members=tuple(
            dict(member, list_date=date(2006, 12, 4))
            for member in current.members
        ),
        bars=(
            *(
                dict(
                    row,
                    provider_tier="MASSIVE_ADVANCED",
                    quality_codes=(
                        ("EXPLICIT_ADVANCED_REST_REPAIR_V1",)
                        if row["source_kind"] == "NATIVE_REST"
                        else row.get("quality_codes", ())
                    ),
                )
                for row in prior.bars
            ),
            *(
                row
                for row in current.bars
                if row["session_date"] == current.session
                and row["adjustment_basis"] == "RAW_UNADJUSTED"
                and row["interval"] in {"1m", "5m", "15m", "30m", "1h"}
            ),
        ),
        coverage=tuple(
            dict(
                row,
                window_start=build_realtime_equity_portal_history_plan(
                    prior.session,
                ).adjusted_sessions[0],
                received_at=current.cutoff,
            )
            for row in current.coverage
        ),
    )
    projection = project_realtime_ticker_workspace(
        inputs,
        complete_session_history=False,
        screening_override=produce_realtime_screening(prior),
    )
    payload = projection.snapshots[0].payload

    assert payload["chart_market_times"]["5m"] == inputs.cutoff.isoformat()
    assert "raw_history" not in payload["missing_producers"]
    assert payload["chart_market_times"]["1d"] < inputs.cutoff.isoformat()


def test_advanced_closing_five_minute_lineage_does_not_require_unrelated_retained_minutes():
    inputs = advanced_closing_fixture()
    old_minute = next(
        row for row in inputs.bars
        if row["interval"] == "1m" and row["session_date"] != inputs.session
    )
    projection = project_realtime_ticker_workspace(replace(
        inputs, bars=tuple(row for row in inputs.bars if row is not old_minute),
    ))
    assert projection.snapshots


def _corrupt_stream_five(inputs, session, corruption):
    rows = [dict(row) for row in inputs.bars]
    target = next(
        row for row in rows
        if row["session_date"] == session and row["interval"] == "5m"
    )
    if corruption == "source_ids":
        target["source_revision_ids"] = tuple(
            uuid5(NAMESPACE_URL, f"invalid-minute-{index}") for index in range(5)
        )
    elif corruption == "aggregate":
        target["volume"] += 1
    else:
        rows.remove(next(
            row for row in rows
            if row["session_date"] == session and row["interval"] == "1m"
        ))
    return replace(inputs, bars=tuple(rows))


@pytest.mark.parametrize("corruption", ["source_ids", "aggregate", "missing_minutes"])
def test_advanced_closing_projection_rejects_invalid_stream_five_lineage(corruption):
    inputs = advanced_closing_fixture()
    with pytest.raises(ValueError, match="(?i)(causal|lineage|aggregate|minute|source)"):
        project_realtime_ticker_workspace(_corrupt_stream_five(inputs, inputs.session, corruption))


def test_advanced_next_session_accepts_verified_prior_session_stream_five_minute_bars():
    inputs = advanced_next_session_fixture()
    prior = exchange_calendars.get_calendar("XNYS").previous_session(str(inputs.session)).date()
    five = [row for row in inputs.bars if row["session_date"] == prior and row["interval"] == "5m"]
    assert {row["source_kind"] for row in five} == {"DERIVED"}
    assert {row["cohort_id"] for row in five} == {inputs.history_source_cohort_id}
    projection = project_realtime_ticker_workspace(inputs)
    assert projection.snapshots
    assert "raw_history" not in projection.snapshots[0].payload["missing_producers"]


def test_stream_five_older_than_the_minute_chart_window_verifies_through_its_source_closure():
    inputs = advanced_next_session_fixture(sessions_back=8)
    plan = build_realtime_equity_portal_history_plan(inputs.session)
    session = exchange_calendars.get_calendar("XNYS").session_offset(str(inputs.session), -8).date()
    assert session not in plan.one_minute_sessions
    assert project_realtime_ticker_workspace(inputs).snapshots
    with pytest.raises(ValueError, match="(?i)(causal|lineage|aggregate|minute|source)"):
        project_realtime_ticker_workspace(_corrupt_stream_five(inputs, session, "aggregate"))


@pytest.mark.parametrize("corruption", ["source_ids", "aggregate", "missing_minutes"])
def test_advanced_next_session_rejects_invalid_prior_session_stream_five_lineage(corruption):
    inputs = advanced_next_session_fixture()
    prior = exchange_calendars.get_calendar("XNYS").previous_session(str(inputs.session)).date()
    with pytest.raises(ValueError, match="(?i)(causal|lineage|aggregate|minute|source)"):
        project_realtime_ticker_workspace(_corrupt_stream_five(inputs, prior, corruption))


def test_derived_five_minute_bars_from_another_tier_stay_rejected():
    inputs = advanced_next_session_fixture()
    prior = exchange_calendars.get_calendar("XNYS").previous_session(str(inputs.session)).date()
    tier = ProviderTier.MASSIVE_DEVELOPER
    developer = replace(
        inputs,
        bars=tuple(
            dict(row, provider_tier=tier.value) if row["session_date"] == prior else row
            for row in inputs.bars
        ),
        history_source_provider_tier=tier,
        history_scopes=(EquityHistoryScope(inputs.history_source_cohort_id, tier, inputs.history_before, "b" * 64),),
    )
    with pytest.raises(ValueError, match="Developer bar must use native REST source kind"):
        project_realtime_ticker_workspace(developer)


def test_prior_session_native_five_minute_bars_remain_accepted_without_minute_parents():
    inputs = advanced_closing_fixture()
    prior = exchange_calendars.get_calendar("XNYS").previous_session(str(inputs.session)).date()
    assert {
        row["source_kind"] for row in inputs.bars
        if row["session_date"] == prior and row["interval"] == "5m"
    } == {"NATIVE_REST"}
    assert project_realtime_ticker_workspace(inputs).snapshots


def test_recovery_history_separates_market_cutoff_and_late_known_by(monkeypatch):
    import realtime.ticker_projection as producer

    inputs = ticker_fixture()
    captured = []

    def capture(**scope):
        captured.append(scope)
        return scope

    monkeypatch.setattr(producer, "materialize_realtime_equity_evidence", capture)
    results = producer.project_realtime_ticker_evidence_history(inputs)
    assert len(results) == 9 * 22
    for scope in captured:
        market_cutoff = scope["bars"][-1].revision.bar_end
        assert all(fact.revision.bar_end <= market_cutoff
                   for fact in (*scope["bars"], *scope["confirmation_bars"]))
        assert scope["observed_at"] > market_cutoff
        assert scope["observed_at"] <= inputs.cutoff
    first = next(scope for scope in captured
                 if scope["security"].ticker == "AAPL" and scope["bars"][-1].revision.interval == "30m")
    assert first["bars"][-1].revision.bar_end.hour == 14
    assert all(fact.revision.bar_end <= first["bars"][-1].revision.bar_end for fact in first["bars"])


def test_recovery_history_rejects_facts_not_yet_known():
    from realtime.ticker_projection import project_realtime_ticker_evidence_history

    inputs = ticker_fixture()
    future = {**inputs.bars[0], "created_at": inputs.cutoff + timedelta(seconds=1)}
    with pytest.raises(ValueError, match="known-by time"):
        project_realtime_ticker_evidence_history(replace(inputs, bars=(future, *inputs.bars[1:])))


def test_weekly_lineage_outside_daily_chart_window_does_not_expand_daily_chart():
    inputs = ticker_fixture()
    plan = build_realtime_equity_portal_history_plan(inputs.session)
    calendar = exchange_calendars.get_calendar("XNYS")
    previous = calendar.previous_session(str(plan.adjusted_sessions[0])).date()
    original = next(row for row in inputs.bars if row["ticker"] == "AAPL"
                    and row["interval"] == "1d" and row["adjustment_basis"] == "ADJUSTED")
    lineage = {**original, "bar_revision_id": uuid5(NAMESPACE_URL, "older-weekly-daily-lineage"),
               "session_date": previous, "bar_start": calendar.session_open(str(previous)).to_pydatetime(),
               "bar_end": calendar.session_close(str(previous)).to_pydatetime()}
    projection = project_realtime_ticker_workspace(replace(inputs, bars=(*inputs.bars, lineage)))
    aapl = next(snapshot for snapshot in projection.snapshots if snapshot.snapshot_key == "AAPL")
    assert len(projection.summary_charts["AAPL"]["1d"]) == 283
    assert aapl.source_manifest["bar_lineage"]["groups"]["1d:ADJUSTED"]["count"] == 283
    assert set(aapl.payload["multi"]["setups"]) == {"30m", "1h", "1d", "1wk", "1mo"}


@lru_cache(maxsize=1)
def ticker_projection():
    return project_realtime_ticker_workspace(ticker_fixture())


@lru_cache(maxsize=1)
def ticker_snapshots():
    return ticker_projection().snapshots


def old_embedded_charts(ticker, chart_refs):
    """The `charts` a workspace payload embedded before it was served by reference, rebuilt from the
    fixture bars with the producer's own fact arithmetic (independent of the reader's row path)."""
    inputs = ticker_fixture()
    return {
        interval: [_chart_point(_fact(row, inputs))
                   for row in stored_bars()[(ticker, interval, key.partition(":")[2])]]
        for interval, key in chart_refs.items()
    }


def _old_evidence_row(row):
    """The row expression the producer used to embed each evidence row, verbatim."""
    return {
        "evidence_id": str(row.evidence_id), "payload_sha256": row.payload_sha256,
        "payload": json.loads(row.payload_json), "source_revision_ids": [str(value) for value in row.source_revision_ids],
        "market_time": row.market_time.isoformat(), "observed_at": row.observed_at.isoformat(),
        "quality_codes": row.quality_codes, "evidence_type": row.evidence_type.value,
        "analysis_run_id": str(row.analysis_run_id), "security_revision_id": str(row.security_revision_id),
        "latest_bar_revision_id": str(row.latest_bar_revision_id), "source_name": row.source_name,
        "source_version": row.source_version, "payload_schema_version": row.payload_schema_version,
        "valid_until": row.valid_until.isoformat() if row.valid_until else None,
        "quality_state": row.quality_state.value, "evidence_role": row.evidence_role.value,
        "fundamental_report_ids": [str(value) for value in row.fundamental_report_ids],
    }


def old_embedded_evidence(snapshot, projection=None):
    """The `evidence` mapping (identity -> rows in materialization order) the payload embedded before it was
    served by reference, rebuilt from the materialized rows. Identities that were release-only (5m and 15m
    pattern views, never persisted) have no durable body and are not part of the index."""
    projection = projection or ticker_projection()
    results = {
        tuple(str(row.evidence_id) for row in result.materialization.evidence): result
        for result in (*projection.materializations, *projection.pattern_materializations)
    }
    return {
        identity: [_old_evidence_row(row) for row in
                   results[tuple(ref["evidence_id"] for ref in refs)].materialization.evidence]
        for identity, refs in snapshot.payload["evidence_index"].items()
    }


def as_stored_json(value):
    return json.loads(canonical_json(value))


def test_ticker_projection_exposes_stable_supported_materialization_closures():
    projection = ticker_projection()
    assert len(projection.materializations) == 9 * 5
    assert len(projection.pattern_materializations) == 9 * 5
    assert {result.interval for result in projection.pattern_materializations} == {"30m", "1h", "1d", "1wk", "1mo"}
    assert all(len(result.bar_revision_ids) <= 300 for result in projection.pattern_materializations)
    assert {
        result.interval for result in projection.materializations
    } == {"30m", "1h", "1d", "1wk", "1mo"}

    embedded = {
        item["evidence_id"]: item
        for snapshot in projection.snapshots
        for rows in snapshot.payload["evidence_index"].values()
        for item in rows
    }
    persisted = {
        str(row.evidence_id): row
        for result in (*projection.materializations, *projection.pattern_materializations)
        for row in result.materialization.evidence
    }
    assert embedded.keys() == persisted.keys()
    for evidence_id, row in persisted.items():
        assert embedded[evidence_id] == dict(
            evidence_id=evidence_id, evidence_type=row.evidence_type.value, payload_sha256=row.payload_sha256,
        )

    repeated = project_realtime_ticker_workspace(replace(
        ticker_fixture(), source_generation=4,
        cutoff=ticker_fixture().cutoff + timedelta(minutes=1),
    ))
    original_ids = {
        str(row.evidence_id)
        for result in projection.materializations
        for row in result.materialization.evidence
    }
    repeated_ids = {
        str(row.evidence_id)
        for result in repeated.materializations
        for row in result.materialization.evidence
    }
    assert repeated_ids == original_ids
    assert {result.input_sha256 for result in repeated.pattern_materializations} == {
        result.input_sha256 for result in projection.pattern_materializations
    }


def test_short_pattern_materializations_are_skipped_but_bars_and_cached_price_channels_remain(monkeypatch):
    import realtime.ticker_projection as producer
    inputs = ticker_fixture()
    member = next(row for row in inputs.members if row["ticker"] == "SPY")
    inputs = replace(inputs, members=(member,), bars=tuple(row for row in inputs.bars if row["ticker"] == "SPY"),
        actions=tuple(row for row in inputs.actions if row["ticker"] == "SPY"),
        coverage=tuple(row for row in inputs.coverage if row["security_id"] == member["security_id"]))
    calls = []
    materialize = producer.materialize_ticker_interval

    def record(*args, **kwargs):
        calls.append(kwargs["interval"])
        return materialize(*args, **kwargs)

    monkeypatch.setattr(producer, "materialize_ticker_interval", record)
    state = producer.TickerProjectionState()
    projection = producer.project_realtime_ticker_workspace(inputs, state=state)
    assert len(calls) == 10
    assert set(calls) == {"30m", "1h", "1d", "1wk", "1mo"}
    payload = projection.snapshots[0].payload
    assert set(payload["patterns"]) == {"30m", "1h", "1d", "1wk", "1mo"}
    assert {"1m", "5m", "15m"} <= set(payload["chart_refs"])
    assert {"5m", "15m"} <= set(payload["channels"])
    assert not {row["interval"] for row in payload["cross_patterns"]["results"]} & {"5m", "15m"}
    assert payload["pattern_policy"] == "pattern_watch_long_frames_v2"
    producer.project_realtime_ticker_workspace(replace(inputs,
        source_generation=inputs.source_generation + 1, cutoff=inputs.cutoff + timedelta(minutes=1)), state=state)
    assert state.stats["short_channel_reused"] == 2
    assert state.stats["materialization_built"] == 0


def test_ticker_evidence_storage_profile_is_bounded(record_property):
    rows = [
        row
        for result in ticker_projection().materializations
        for row in result.materialization.evidence
    ]
    by_interval = {}
    for result in ticker_projection().materializations:
        profile = by_interval.setdefault(
            result.interval, {
                "rows": 0,
                "payload_bytes": 0,
                "legacy_source_revision_references": 0,
                "source_window_revision_ids": 0,
                "dependency_edges": 0,
            }
        )
        profile["source_window_revision_ids"] += (
            len(result.bar_revision_ids)
            + len(result.confirmation_bar_revision_ids)
        )
        for row in result.materialization.evidence:
            profile["rows"] += 1
            profile["payload_bytes"] += len(row.payload_json.encode("utf-8"))
            profile["legacy_source_revision_references"] += len(row.source_revision_ids)
            profile["dependency_edges"] += sum(
                value in {
                    evidence.evidence_id
                    for evidence in result.materialization.evidence
                }
                for value in row.source_revision_ids
            )
    profile = {
        "materializations": len(ticker_projection().materializations),
        "rows": len(rows),
        "payload_bytes": sum(len(row.payload_json.encode("utf-8")) for row in rows),
        "legacy_source_revision_references": sum(
            len(row.source_revision_ids) for row in rows
        ),
        "source_window_revision_ids": sum(
            len(result.bar_revision_ids) + len(result.confirmation_bar_revision_ids)
            for result in ticker_projection().materializations
        ),
        "dependency_edges": sum(
            interval["dependency_edges"] for interval in by_interval.values()
        ),
        "feature_rows": sum(row.evidence_type.value == "FEATURE_SNAPSHOT" for row in rows),
        "setup_rows": sum(row.evidence_type.value == "TRADE_SETUP" for row in rows),
        "by_interval": by_interval,
    }
    record_property("technical_evidence_profile", json.dumps(profile, sort_keys=True))

    assert profile["materializations"] == 9 * 5
    assert profile["feature_rows"] == 9 * 5
    assert profile["setup_rows"] == 9 * 5
    assert set(by_interval) <= {"30m", "1h", "1d", "1wk", "1mo"}
    assert max(len(row.payload_json.encode("utf-8")) for row in rows) < 1024 * 1024


@lru_cache(maxsize=1)
def stored_bars():
    """(ticker, interval, basis) -> the final RTH bars `rt.bar_current` holds for them, ordered by bar start."""
    groups = {}
    for row in ticker_fixture().bars:
        if row["session_scope"] == "RTH" and row["is_final"]:
            groups.setdefault((row["ticker"], row["interval"], row["adjustment_basis"]), []).append(row)
    return {key: sorted(rows, key=lambda row: row["bar_start"]) for key, rows in groups.items()}


def _numeric(value):
    return Decimal(f"{value:.8f}")


@lru_cache(maxsize=1)
def stored_evidence():
    """evidence id -> the row the V2 evidence tables hold for it. `source_revision_ids` is empty in the
    table by design: the lineage is the window role (and the bars of its window) or the dependency rows."""
    rows = {}
    projection = ticker_projection()
    for result in (*projection.materializations, *projection.pattern_materializations):
        primary, confirmation = tuple(result.bar_revision_ids), tuple(result.confirmation_bar_revision_ids)
        for row in result.materialization.evidence:
            sources = tuple(row.source_revision_ids)
            role = "PRIMARY" if sources and sources == primary else (
                "CONFIRMATION" if sources and sources == confirmation else None)
            rows[row.evidence_id] = dict(
                evidence_id=row.evidence_id, evidence_type=row.evidence_type.value,
                evidence_role=row.evidence_role.value, market_time=row.market_time,
                observed_at=row.observed_at, valid_until=row.valid_until, source_name=row.source_name,
                source_version=row.source_version, payload_schema_version=row.payload_schema_version,
                analysis_run_id=row.analysis_run_id, latest_bar_revision_id=row.latest_bar_revision_id,
                security_revision_id=row.security_revision_id,
                fundamental_report_ids=list(row.fundamental_report_ids),
                quality_state=row.quality_state.value, quality_codes=list(row.quality_codes),
                payload_json=row.payload_json, payload_sha256=row.payload_sha256, source_window_role=role,
                primary_bar_revision_ids=list(primary), confirmation_bar_revision_ids=list(confirmation),
                security_id=row.security_id, dependencies=list(sources) if role is None else [],
            )
    return rows


class TickerStore(PortalV2Statements):
    def __init__(self):
        self.statements = []
        self.init_portal()
        self.result = []
        self.reference_drift = self.action_drift = False
        self.reference_expired = False
        self.screening_available = True
        self.missing_evidence = self.corrupt_evidence = False
        self.revised_bars = set()
        self.retired_bars = set()
        self.vanished_evidence = set()
        self.tampered_evidence = set()

    @contextmanager
    def cursor(self):
        yield self

    def _bar_rows(self, params):
        ticker, ranges = params[4], params[5:]
        rows = []
        for interval, basis, first, last in zip(*[iter(ranges)] * 4):
            group = [row for row in stored_bars()[(ticker, interval, basis)]
                     if first <= row["bar_start"] and row["bar_end"] <= last]
            if (ticker, interval) in self.retired_bars:
                group = group[:-1]
            for position, row in enumerate(group):
                revision, payload_sha256 = row["bar_revision_id"], row["payload_sha256"]
                if (ticker, interval) in self.revised_bars and position == len(group) - 1:
                    revision, payload_sha256 = uuid5(NAMESPACE_URL, f"revised:{revision}"), "e" * 64
                rows.append(dict(
                    interval=interval, adjustment_basis=basis, bar_revision_id=revision,
                    bar_start=row["bar_start"], bar_end=row["bar_end"], open_price=_numeric(row["open"]),
                    high_price=_numeric(row["high"]), low_price=_numeric(row["low"]),
                    close_price=_numeric(row["close"]), volume=_numeric(row["volume"]),
                    payload_sha256=payload_sha256,
                ))
        return rows

    def _head_rows(self, params):
        """G102 A4: what `load_bar_heads_cursor` reads from rt.bar_head for the targets (same retire and revise
        controls as `_bar_rows`)."""
        tickers = {str(member["security_id"]): member["ticker"] for member in ticker_fixture().members}
        rows = []
        for key_text, interval, basis, first, last in zip(
            params["keys"], params["intervals"], params["bases"], params["firsts"], params["lasts"],
        ):
            security_id = key_text.partition("|")[0]
            ticker = tickers[security_id]
            group = [row for row in stored_bars()[(ticker, interval, basis)]
                     if first <= row["bar_start"] and row["bar_end"] <= last]
            if (ticker, interval) in self.retired_bars:
                group = group[:-1]
            for position, row in enumerate(group):
                revision, payload_sha256 = row["bar_revision_id"], row["payload_sha256"]
                if (ticker, interval) in self.revised_bars and position == len(group) - 1:
                    revision, payload_sha256 = uuid5(NAMESPACE_URL, f"revised:{revision}"), "e" * 64
                rows.append(dict(
                    key_text=key_text, instrument_id=None, interval=interval, adjustment_basis=basis,
                    bar_revision_id=revision, bar_start=row["bar_start"], bar_end=row["bar_end"],
                    session_date=row["bar_start"].date(), observed_at=row["bar_end"], source_kind="NATIVE_REST",
                    provider_tier="MASSIVE_ADVANCED", open_price=_numeric(row["open"]),
                    high_price=_numeric(row["high"]), low_price=_numeric(row["low"]),
                    close_price=_numeric(row["close"]), volume=_numeric(row["volume"]), vwap=None,
                    transaction_count=None, payload_sha256=payload_sha256,
                ))
        return rows

    def _evidence_rows(self, security_id, evidence_ids, known_by):
        return [row for evidence_id in evidence_ids
                if (row := stored_evidence().get(UUID(str(evidence_id)))) is not None
                and row["evidence_id"] not in self.vanished_evidence
                and str(row["security_id"]) == str(security_id) and row["observed_at"] <= known_by]

    def execute(self, sql, params=()):
        self.statements.append(sql)
        self.result = []
        if not self.screening_available and "rt.screening_current" in sql:
            return
        if sql.startswith("SET"):
            return
        if self.portal_execute(sql, params):
            return
        if sql.startswith("SELECT DISTINCT ON (") and "snapshot.payload->'quote'" in sql:
            selected = {}
            for row in self.snapshots.values():
                quote = row["payload"].get("quote", {})
                if ((row["cohort_id"], row["snapshot_type"], row["snapshot_key"]) != params[:3]
                        or row["generated_at"] > params[5]
                        or datetime.fromisoformat(quote["as_of"]) not in params[6]):
                    continue
                session = date.fromisoformat(quote["trade_date"])
                if not params[3] <= session <= params[4]:
                    continue
                rank = (str(row["snapshot_id"]) == params[7], row["generated_at"], row["source_generation"], str(row["snapshot_id"]))
                if session not in selected or rank > selected[session][0]:
                    selected[session] = (rank, dict(session_date=session, snapshot_id=row["snapshot_id"], market_time=quote["as_of"]))
            self.result = [selected[session][1] for session in sorted(selected)][:21]
        elif sql.startswith("SELECT DISTINCT ON (snapshot.session_date)"):
            selected = {}
            for row in self.snapshots.values():
                if ((row["cohort_id"], row["snapshot_type"], row["snapshot_key"]) != (params[0], params[1], "PLATFORM")
                        or row["snapshot_class"] != "SESSION_CLOSE"
                        or row["generated_at"] > params[4]
                        or not params[2] <= row["session_date"] <= params[3]):
                    continue
                rank = (
                    row["source_manifest"].get("workspace_set")
                    == self.snapshots.get(params[5], {}).get("source_manifest", {}).get("workspace_set"),
                    row["generated_at"],
                    row["source_generation"],
                    str(row["snapshot_id"]),
                )
                if row["session_date"] not in selected or rank > selected[row["session_date"]][0]:
                    selected[row["session_date"]] = (
                        rank,
                        dict(
                            session_date=row["session_date"],
                            snapshot_id=row["snapshot_id"],
                            generated_at=row["generated_at"],
                        ),
                    )
            self.result = [selected[session][1] for session in sorted(selected)][:21]
        elif sql.startswith("SELECT snapshot.*"):
            key = (params[0], params[1], "PLATFORM") if "snapshot_key='PLATFORM'" in sql else params[:3]
            cutoff = params[2] if key[-1] == "PLATFORM" else params[3]
            row = self.snapshots.get(params[-1])
            if row and row["generated_at"] <= cutoff:
                if (row["cohort_id"], row["snapshot_type"], row["snapshot_key"]) == key:
                    self.result = [dict(
                        row,
                        cohort_manifest_id=None,
                        cohort_manifest_sha256="a" * 64,
                        history_binding_sha256=None,
                    )]
        elif sql.startswith("SELECT snapshot.snapshot_id, snapshot.payload_sha256"):
            row = self.snapshots.get(params[-1])
            if row and row["generated_at"] <= params[3]:
                if (row["cohort_id"], row["snapshot_type"], row["snapshot_key"]) != params[:3]:
                    return
                manifest = row["source_manifest"]
                self.result = [dict(
                    snapshot_id=row["snapshot_id"], payload_sha256=row["payload_sha256"],
                    source_manifest_sha256=row["source_manifest_sha256"], generated_at=row["generated_at"],
                    provider_tier=row["provider_tier"], source_generation=row["source_generation"],
                    cohort_manifest_id=None, cohort_manifest_sha256="a" * 64,
                    history_binding_sha256=None, reference=manifest["reference"],
                    manifest_version=manifest["version"], manifest_cohort_id=manifest["cohort_id"],
                    manifest_cohort_sha256=manifest["source_manifest_sha256"],
                    manifest_history_binding_sha256=manifest.get("history_binding_sha256"),
                    manifest_provider_tier=manifest["provider_tier"],
                    manifest_source_generation=manifest["source_generation"],
                    manifest_identity_continuity_sha256=manifest.get(
                        "identity_continuity_sha256"
                    ),
                    manifest_known_by=manifest.get("known_by"),
                    manifest_history_scope_chain=manifest.get(
                        "history_scope_chain"
                    ),
                    reconstruction=manifest.get("reconstruction"),
                    session_date=row["payload"].get("session"),
                    market_time=row["payload"]["quote"]["as_of"],
                )]
        elif sql.startswith("SELECT snapshot.snapshot_key, snapshot.generated_at"):
            for snapshot_id in params[2]:
                row = self.snapshots.get(snapshot_id)
                if row and (row["cohort_id"], row["snapshot_type"]) == (str(params[0]), params[1]) and row["generated_at"] <= params[3]:
                    self.result.append(dict(
                        snapshot_key=row["snapshot_key"],
                        generated_at=row["generated_at"],
                        provider_tier=row["provider_tier"],
                        chart_market_times=row["payload"]["chart_market_times"],
                    ))
            self.result.sort(key=lambda item: item["snapshot_key"])
        elif sql.startswith("SELECT snapshot.snapshot_key AS ticker, snapshot.payload->'multi'"):
            for snapshot_id in params[2]:
                row = self.snapshots.get(str(snapshot_id))
                if row and row["cohort_id"] == params[0]:
                    payload = row["payload"]
                    self.result.append(dict(
                        ticker=row["snapshot_key"], multi=payload["multi"],
                        evidence=payload.get("evidence_index", payload.get("evidence")),
                        reference=row["source_manifest"]["reference"]))
        elif sql.startswith("SELECT snapshot.snapshot_key AS ticker"):
            for snapshot_id in params[2]:
                row = self.snapshots.get(str(snapshot_id))
                if row and (row["cohort_id"], row["snapshot_type"]) == params[:2] and row["generated_at"] <= params[3]:
                    self.result.append(dict(ticker=row["snapshot_key"], snapshot_id=row["snapshot_id"],
                                            payload_sha256=row["payload_sha256"]))
            self.result.sort(key=lambda item: item["ticker"])
        elif sql.startswith(EVIDENCE_RESOLUTION_PREFIXES):
            if self.missing_evidence:
                return
            for row in self._evidence_rows(params[1], params[2], params[3]):
                self.result.append(dict(
                    cohort_id=params[0], evidence_id=str(row["evidence_id"]), evidence_type=row["evidence_type"],
                    market_time=row["market_time"],
                    payload_sha256="0" * 64 if self.corrupt_evidence else row["payload_sha256"]))
        elif sql.startswith("SELECT evidence.evidence_id AS evidence_id"):
            if self.missing_evidence:
                return
            for row in self._evidence_rows(params[2], params[3], params[4]):
                body = {key: value for key, value in row.items() if key not in {"payload_json", "dependencies", "security_id"}}
                payload = json.loads(row["payload_json"])
                if row["evidence_id"] in self.tampered_evidence:
                    payload["tampered"] = True
                self.result.append(dict(
                    body, payload=payload,
                    payload_sha256="0" * 64 if self.corrupt_evidence else row["payload_sha256"]))
        elif sql.startswith("SELECT dependency.evidence_id AS evidence_id"):
            for evidence_id in params[1]:
                for order, dependency in enumerate(stored_evidence()[UUID(evidence_id)]["dependencies"]):
                    self.result.append(dict(evidence_id=UUID(evidence_id), dependency_order=order,
                                            dependency_evidence_id=dependency))
        elif sql.startswith("SELECT DISTINCT ON (cur.interval,cur.adjustment_basis,cur.bar_start) cur.interval AS interval"):
            self.result = self._bar_rows(params)
        elif sql.startswith("WITH candidate AS (SELECT target.key_text,head.* FROM"):
            self.result = self._head_rows(params)
        elif sql.startswith("SELECT security_id, ticker, revision_id"):
            if self.reference_expired and params[1] > OBSERVED_AT:
                return
            for reference in sorted(ticker_fixture().members, key=lambda row: row["ticker"]):
                if str(reference["security_id"]) in params[0]:
                    self.result.append(dict(
                        security_id=reference["security_id"], ticker=reference["ticker"],
                        revision_id="wrong" if self.reference_drift else reference["security_revision_id"],
                        payload_sha256=reference["payload_sha256"],
                    ))
        elif sql.startswith("SELECT revision_id"):
            if self.reference_expired and params[2] > OBSERVED_AT:
                return
            reference = next(row for row in ticker_fixture().members if str(row["security_id"]) == params[0])
            self.result = [dict(revision_id="wrong" if self.reference_drift else reference["security_revision_id"],
                                payload_sha256=reference["payload_sha256"])]
        elif sql.startswith("SELECT EXISTS"):
            self.result = [dict(action_drift=self.action_drift)]
        elif sql.startswith("SELECT alert_id::text AS alert_id,projection FROM rt.alert_current"):
            self.result = []
        elif sql.startswith("SELECT snapshot_id FROM rt.snapshot_catalog WHERE snapshot_id=ANY"):
            # r205: the page split is permanent; its writer asks which slow parts the catalog already holds.
            self.result = [dict(snapshot_id=value) for value in params[0] if value in self.snapshots]
        else:
            raise AssertionError(f"Unexpected SQL: {sql}")

    def fetchone(self):
        return self.result[0] if self.result else None

    def fetchall(self):
        return self.result

    def publish(self, snapshot, **kwargs):
        kept = persist_portal_snapshot_cursor(self, snapshot, **kwargs)
        self.advance(snapshot)
        return kept


def ticker_app(*, clock=lambda: OBSERVED_AT, snapshots=None):
    store = TickerStore()
    snapshots = tuple(snapshots or ticker_snapshots())
    for snapshot in snapshots:
        store.publish(snapshot)
    store.publish(produce_realtime_ticker_workspace_summary(
        ticker_fixture(), snapshots, ticker_projection().summary_charts))
    store.publish(ticker_repository.produce_realtime_pattern_watch_publication(ticker_fixture(), snapshots))
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    app = create_realtime_portal_app(RealtimePortalRepositories(None, None, None, ticker_workspace=reader), clock=clock)
    return app, store


def test_retained_ticker_browse_does_not_require_current_screening():
    app, store = ticker_app()
    store.screening_available = False
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "TSLA")
    params = {"cohort_id": str(COHORT_ID)}
    with TestClient(app) as client:
        assert client.get("/api/stock/TSLA/workspace-publication", params=params).status_code == 503
        for pin in (None, str(snapshot.snapshot_id)):
            retained = {**params, "read_mode": "retained"}
            if pin is not None:
                retained["snapshot_id"] = pin
            publication = client.get("/api/stock/TSLA/workspace-publication", params=retained)
            assert publication.status_code == 200, publication.text
            assert publication.json()["snapshot_id"] == str(snapshot.snapshot_id)
            assert publication.json()["payload_sha256"] == snapshot.payload_sha256
            assert client.get("/api/stock/TSLA/chart", params=retained).status_code == 200
        assert client.get("/api/stock/TSLA/quote", params=params).status_code == 503


def test_ticker_payload_is_bound_before_current_pointer_rotation(monkeypatch):
    app, store = ticker_app()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    original = next(snapshot for snapshot in ticker_snapshots() if snapshot.snapshot_key == "AAPL")
    current_key = (str(COHORT_ID), TICKER_WORKSPACE_VERSION, "AAPL")
    # r203 (Dec 1 review): `_snapshot` resolves through `_snapshot_identity_ex`; patching the old wrapper left the
    # rotation un-injected, so the race is injected there and the injection is asserted.
    identity = reader._snapshot_identity_ex
    rotations = []

    def rotate(*args, **kwargs):
        selected = identity(*args, **kwargs)
        store.current[current_key] = "missing-new-release"
        rotations.append(args[0] if args else kwargs.get("symbol"))
        return selected

    monkeypatch.setattr(reader, "_snapshot_identity_ex", rotate)
    result = reader.read("AAPL", "quote", cohort_id=COHORT_ID, available_by=OBSERVED_AT)
    assert rotations == ["AAPL"]
    assert result == original.payload["quote"]
    assert any("snapshot.snapshot_id=%s" in sql for sql in store.statements)


def test_ticker_explicit_pin_does_not_substitute_another_ticker():
    app, store = ticker_app()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    snapshot = next(snapshot for snapshot in ticker_snapshots() if snapshot.snapshot_key == "AAPL")
    assert reader.read("AAPL", "quote", cohort_id=COHORT_ID, snapshot_id=snapshot.snapshot_id,
                       available_by=OBSERVED_AT) == snapshot.payload["quote"]
    with pytest.raises(LookupError):
        reader.read("MSFT", "quote", cohort_id=COHORT_ID, snapshot_id=snapshot.snapshot_id, available_by=OBSERVED_AT)
    with pytest.raises(ValueError, match="explicit cohort"):
        reader.read("AAPL", "quote", snapshot_id=snapshot.snapshot_id, available_by=OBSERVED_AT)


def test_pin_older_than_the_hot_window_returns_the_current_view_with_a_notice():
    app, store = ticker_app()
    current = next(snapshot for snapshot in ticker_snapshots() if snapshot.snapshot_key == "AAPL")
    expired = uuid5(NAMESPACE_URL, "workspace-left-the-hot-window")
    with TestClient(app) as client:
        params = dict(cohort_id=str(COHORT_ID))
        pinned = client.get("/api/stock/AAPL/workspace-publication",
                            params=dict(params, snapshot_id=str(expired)))
        assert pinned.status_code == 200, pinned.text
        body = pinned.json()
        assert body["snapshot_id"] == str(current.snapshot_id)
        assert body["notice_code"] == "PINNED_WORKSPACE_EXPIRED"
        assert body["requested_snapshot_id"] == str(expired)
        assert "hot window" in body["notice"]
        unpinned = client.get("/api/stock/AAPL/workspace-publication", params=params).json()
        assert "notice" not in unpinned
        assert body["payload_sha256"] == unpinned["payload_sha256"]
        in_window = client.get("/api/stock/AAPL/workspace-publication",
                               params=dict(params, snapshot_id=str(current.snapshot_id))).json()
        assert "notice" not in in_window and in_window["snapshot_id"] == str(current.snapshot_id)
        # The catalog row and body vanish together when the hot partition is dropped.
        store.expire(current.snapshot_id)
        assert client.get("/api/stock/AAPL/workspace-publication", params=dict(
            params, snapshot_id=str(current.snapshot_id))).status_code == 503


def test_ticker_closing_picker_lists_only_existing_dates_and_all_slices_use_one_exact_snapshot(monkeypatch):
    app, store = ticker_app()
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "AAPL")
    session = snapshot.payload["quote"]["trade_date"]
    prohibited = MagicMock(side_effect=AssertionError("Historical browsing must not run producers"))
    monkeypatch.setattr(ticker_repository, "project_realtime_ticker_workspace", prohibited)
    before = len(store.statements)
    with TestClient(app) as client:
        params = dict(cohort_id=str(COHORT_ID))
        listed = client.get("/api/stock/AAPL/sessions", params=params)
        assert listed.status_code == 200, listed.text
        assert listed.json()["sessions"] == [session]
        assert listed.json()["snapshots"] == {session: str(snapshot.snapshot_id)}
        assert listed.json()["provider_fetch_performed"] is False
        assert listed.json()["data_as_of"] == snapshot.payload["quote"]["as_of"]
        assert listed.json()["data_interval"] == "1d"
        publication = client.get("/api/stock/AAPL/workspace-publication", params=dict(params, session_date=session))
        assert publication.status_code == 200, publication.text
        assert publication.json()["session"] == session
        assert publication.json()["read_mode"] == "SESSION_CLOSE"
        assert publication.json()["snapshot_id"] == str(snapshot.snapshot_id)
        selected = dict(params, snapshot_id=str(snapshot.snapshot_id), read_mode="session_close")
        for route in ("quote", "chart", "chart-patterns", "price-channel", "trade-setup/multi"):
            response = client.get(f"/api/stock/AAPL/{route}", params=selected)
            assert response.status_code == 200, response.text
        for route in ("/api/equity/security/AAPL", "/api/options/calendar/AAPL", "/api/chart-patterns/ticker/AAPL"):
            response = client.get(route, params=selected)
            assert response.status_code == 200, response.text
        context = client.get("/api/stocks/context", params=dict(selected, ticker="AAPL"))
        assert context.status_code == 200, context.text
        assert context.json()["cohort"]["snapshot_id"] == str(snapshot.snapshot_id)
        assert client.get("/api/stock/AAPL/workspace-publication", params=dict(params, session_date="2026-09-30")).status_code == 503
        for invalid in ("", "not-a-date", "2026-10-03"):
            assert client.get("/api/stock/AAPL/workspace-publication", params=dict(params, session_date=invalid)).status_code == 422
    assert all(statement.startswith((
        "SELECT",
        "SET",
        "WITH",
        "SAVEPOINT",
        "ROLLBACK TO SAVEPOINT",
        "RELEASE SAVEPOINT",
    )) for statement in store.statements[before:])
    assert any("LIMIT 21" in statement for statement in store.statements[before:])
    prohibited.assert_not_called()


@pytest.mark.parametrize("route", ["workspace-publication", "quote", "chart", "trade-setup/multi"])
def test_expired_ticker_closing_pin_never_substitutes_current_data(route):
    app, store = ticker_app()
    expired = str(uuid5(NAMESPACE_URL, "expired-session-close-workspace"))
    with TestClient(app) as client:
        response = client.get(f"/api/stock/AAPL/{route}", params=dict(
            cohort_id=str(COHORT_ID), snapshot_id=expired, read_mode="session_close"))
        assert response.status_code == 503, response.text
        assert "no current view was substituted" in response.json()["detail"]
        unpinned = client.get(f"/api/stock/AAPL/{route}", params=dict(
            cohort_id=str(COHORT_ID), read_mode="session_close"))
        if route == "workspace-publication":
            assert unpinned.status_code == 200, unpinned.text
            assert unpinned.json()["read_mode"] == "SESSION_CLOSE"
            assert unpinned.json()["session"] == "2026-10-02"
        else:
            assert unpinned.status_code == 422


def test_session_close_summary_is_self_contained_after_its_workspaces_expire():
    app, store = ticker_app()
    snapshots = ticker_snapshots()
    summary = produce_realtime_ticker_workspace_summary(
        ticker_fixture(), snapshots, ticker_projection().summary_charts)
    kept = store.publish(summary, retention=RETENTION_HOT_AND_KEPT,
                         kept_snapshot=ticker_repository._session_close_summary(summary, snapshots))
    assert kept.snapshot_id != summary.snapshot_id
    assert store.snapshots[str(kept.snapshot_id)]["snapshot_class"] == "SESSION_CLOSE"
    assert store.current[(str(COHORT_ID), "TICKER_WORKSPACE_SUMMARY_V1", "PLATFORM")] == str(summary.snapshot_id)
    params = dict(cohort_id=str(COHORT_ID), read_mode="retained")
    with TestClient(app) as client:
        hot = client.get("/api/tickers/workspace-publication", params=params).json()
        for workspace in snapshots:
            store.expire(workspace.snapshot_id)
        start = len(store.statements)
        response = client.get("/api/tickers/workspace-publication",
                              params=dict(params, snapshot_id=str(kept.snapshot_id)))
        assert response.status_code == 200, response.text
        frozen = response.json()
        assert frozen["publication"]["snapshot_id"] == str(kept.snapshot_id)
        assert len(frozen["workspaces"]) == 9
        assert frozen["setup_evidence_refs"] == hot["setup_evidence_refs"]
        assert frozen["overview"] == hot["overview"]
        assert not any("evidence" in statement or "TICKER_WORKSPACE" in statement
                       for statement in store.statements[start:])
        assert client.get("/api/tickers/workspace-publication", params=dict(
            params, snapshot_id=str(summary.snapshot_id))).status_code == 503


def test_ticker_snapshot_cache_is_bounded_and_keyed_by_snapshot_identity():
    app, store = ticker_app()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    reader._snapshot_cache = BoundedCache(2)
    for ticker in ("AAPL", "MSFT", "SPY"):
        reader.read(ticker, "quote", cohort_id=COHORT_ID, available_by=OBSERVED_AT)
    assert len(reader._snapshot_cache) == 2
    loads = sum(sql.startswith("SELECT snapshot.*") for sql in store.statements)
    reader.read("SPY", "quote", cohort_id=COHORT_ID, available_by=OBSERVED_AT)
    assert sum(sql.startswith("SELECT snapshot.*") for sql in store.statements) == loads


def test_pinned_api_slices_and_summary_survive_pointer_rotation():
    app, store = ticker_app()
    snapshot = next(snapshot for snapshot in ticker_snapshots() if snapshot.snapshot_key == "AAPL")
    summary = produce_realtime_ticker_workspace_summary(
        ticker_fixture(), ticker_snapshots(), ticker_projection().summary_charts)
    store.current[(str(COHORT_ID), TICKER_WORKSPACE_VERSION, "AAPL")] = "rotated"
    store.current[(str(COHORT_ID), "TICKER_WORKSPACE_SUMMARY_V1", "PLATFORM")] = "rotated"
    with TestClient(app) as client:
        params = dict(cohort_id=str(COHORT_ID), snapshot_id=str(snapshot.snapshot_id))
        for route in ("quote", "trade-setup/multi", "workspace-publication"):
            response = client.get(f"/api/stock/AAPL/{route}", params=params)
            assert response.status_code == 200, response.text
        publication = client.get("/api/stock/AAPL/workspace-publication", params=params).json()
        assert publication["snapshot_id"] == str(snapshot.snapshot_id)
        context = client.get("/api/stocks/context", params={**params, "ticker": "AAPL"})
        assert context.status_code == 200, context.text
        assert context.json()["cohort"]["snapshot_id"] == str(snapshot.snapshot_id)
        response = client.get("/api/tickers/workspace-publication", params={**params, "snapshot_id": str(summary.snapshot_id)})
        assert response.status_code == 200, response.text
        assert len(response.json()["workspaces"]) == 9
        assert response.json()["publication"]["snapshot_id"] == str(summary.snapshot_id)
        rejected = client.get("/api/tickers/workspace-publication", params=params)
        assert rejected.status_code != 200


@pytest.mark.parametrize("read_mode", ["current", "retained"])
@pytest.mark.parametrize("defect", ["missing_evidence", "corrupt_evidence"])
def test_release_provenance_fails_closed_on_missing_or_corrupt_persisted_evidence(defect, read_mode):
    app, store = ticker_app()
    setattr(store, defect, True)
    with TestClient(app) as client:
        response = client.get("/api/stock/AAPL/workspace-publication", params=dict(cohort_id=str(COHORT_ID), read_mode=read_mode))
        assert response.status_code == 422
        assert "immutable identity/hash" in response.json()["detail"]


def test_release_provenance_contains_exact_durable_refs_without_current_resolution():
    app, store = ticker_app()
    start = len(store.statements)
    with TestClient(app) as client:
        assert client.get("/api/stock/AAPL/workspace-publication").status_code == 422
        result = client.get("/api/stock/AAPL/workspace-publication", params=dict(cohort_id=str(COHORT_ID)))
        assert result.status_code == 200, result.text
        refs = result.json()["evidence_refs"]
        assert set(refs) == {"30m", "1h", "1d", "1wk", "1mo"}
        assert all(ref["evidence_type"] == "TRADE_SETUP" and len(ref["payload_sha256"]) == 64 for ref in refs.values())
        assert all(ref["cohort_id"] == str(COHORT_ID) for ref in refs.values())
    assert not any("equity_evidence_current" in statement for statement in store.statements[start:])


def test_nine_ticker_real_domain_writer_and_original_api_contract_parity():
    app, store = ticker_app()
    assert len(store.snapshots) == 11
    read_start = len(store.statements)
    with TestClient(app) as client:
        for snapshot in ticker_snapshots():
            ticker, stored = snapshot.snapshot_key, as_stored_json(snapshot.payload)
            assert "charts" not in stored and "evidence" not in stored
            payload = dict(
                stored, charts=as_stored_json(old_embedded_charts(ticker, stored["chart_refs"])),
                evidence=as_stored_json(old_embedded_evidence(snapshot)),
            )
            params = {"cohort_id": str(COHORT_ID)}
            for route, expected in (
                (f"/api/stock/{ticker}/quote", payload["quote"]),
                (f"/api/stock/{ticker}/trade-setup/multi", payload["multi"]),
                (f"/api/equity/security/{ticker}", payload["profile"]),
                (f"/api/chart-patterns/ticker/{ticker}", payload["cross_patterns"]),
            ):
                response = client.get(route, params=params)
                assert response.status_code == 200, response.text
                result = response.json()
                if "setup_read_metrics" in result:
                    for interval, metrics in result["setup_read_metrics"].items():
                        assert metrics["status"] == "READY"
                        expected["setup_read_metrics"][interval] = metrics
                if route.startswith("/api/chart-patterns/ticker/"):
                    assert {
                        key: value
                        for key, value in result.items()
                        if key != "results"
                    } == {
                        key: value
                        for key, value in expected.items()
                        if key != "results"
                    }
                    live_keys = {
                        "last_price",
                        "last_price_time",
                        "last_price_source",
                        "analyzed_through",
                        "analyzed_session",
                        "live",
                    }
                    assert len(result["results"]) == len(expected["results"])
                    for actual, stored_row in zip(result["results"], expected["results"], strict=True):
                        assert {
                            key: actual[key]
                            for key in stored_row
                        } == stored_row
                        assert live_keys <= set(actual)
                else:
                    assert result == expected
            assert set(payload["multi"]["setups"]) == {"30m", "1h", "1d", "1wk", "1mo"}
            assert payload["profile"]["security"]["sector"] == "Information Technology"
            assert payload["profile"]["security"]["market_cap"] == 1000000000
            assert "1mo" not in payload["multi"]["errors"]
            assert len(payload["charts"]["1d"]) == 283
            assert payload["charts"]["1d"][-1]["close"] == payload["quote"]["price"]
            for interval in ("1m", "5m", "15m", "30m", "1h", "1d", "1wk", "1mo"):
                response = client.get(f"/api/stock/{ticker}/chart", params=dict(params, interval=interval, period="5y"))
                assert response.status_code == 200, response.text
                result = response.json()
                assert result == payload["charts"][interval][-len(result):]
            for interval in ("5m", "15m", "30m", "1h", "1d", "1wk", "1mo"):
                for suffix, key in (("chart-patterns", "patterns"), ("price-channel", "channels")):
                    response = client.get(f"/api/stock/{ticker}/{suffix}", params=dict(params, interval=interval, refresh=True))
                    if key == "patterns" and interval in {"5m", "15m"}:
                        assert response.status_code == 422, response.text
                        continue
                    assert response.status_code == 200, response.text
                    result = response.json()
                    if key == "patterns":
                        stored_result = payload[key][interval]
                        assert {
                            name: result[name]
                            for name in stored_result
                        } == stored_result
                        assert {
                            "last_price",
                            "last_price_time",
                            "last_price_source",
                            "analyzed_through",
                            "analyzed_session",
                        } <= set(result)
                    else:
                        assert result == payload[key][interval]
            response = client.get("/api/stocks/context", params=dict(params, ticker=ticker))
            assert response.status_code == 200
            payload["context"]["cohort"].update(
                snapshot_id=str(snapshot.snapshot_id), payload_sha256=snapshot.payload_sha256,
            )
            assert response.json() == payload["context"]
            assert payload["evidence"]
            assert any(item["evidence_type"] == "TRADE_SETUP" for rows in payload["evidence"].values() for item in rows)
    read_end = len(store.statements)
    for snapshot in ticker_snapshots():
        store.publish(snapshot)
    assert len(store.snapshots) == 11
    assert all(sql.startswith((
        "SELECT",
        "SET",
        "WITH",
        "SAVEPOINT",
        "ROLLBACK TO SAVEPOINT",
        "RELEASE SAVEPOINT",
    )) for sql in store.statements[read_start:read_end])
    assert not any("public." in sql or "canonical" in sql for sql in store.statements)


def test_all_tickers_falls_back_to_strict_ticker_workspace_summary():
    app, _ = ticker_app()
    with TestClient(app) as client:
        response = client.get(
            "/api/tickers/workspace-publication", params={"cohort_id": str(COHORT_ID)},
        )
    assert response.status_code == 200, response.text
    payload = response.json()
    assert len(payload["overview"]) == payload["setup"]["count"] == 9
    assert {row["ticker"] for row in payload["overview"]} == set(EQUITY_VALIDATION_UNIVERSE.equity_tickers)
    assert payload["publication"]["strategy_ticker_available"] is False
    assert payload["publication"]["missing_producers"]["dashboard"] == "DASHBOARD_PUBLICATION_UNAVAILABLE"
    assert payload["setup"]["publication"] == payload["publication"]
    assert all(row["wsma_50"] is not None for row in payload["overview"])
    assert all(row["wsma_200"] is not None for row in payload["overview"])
    assert all(row["dist_200w"] is not None for row in payload["overview"])


def test_ticker_reader_validates_reader_visible_provider_tier_binding():
    source = Path(__file__).parents[2].joinpath(
        "realtime", "ticker_repository.py",
    ).read_text(encoding="utf-8")

    assert "rt.screening_current AS screening_current" in source
    assert "rt.screening_generations AS screening" in source
    assert "snapshot.provider_tier=screening.provider_tier" in source
    assert "rt.capability_profiles" not in source
    assert "cohort.profile_id" not in source


def test_ticker_producer_retains_derived_weekly_fallback_for_ma50_only():
    source = Path(__file__).parents[2].joinpath(
        "realtime", "ticker_projection.py",
    ).read_text(encoding="utf-8")

    assert 'interval == "1wk" and len(stored) == expected_windows' in source
    assert 'missing["weekly_200"] = "NATIVE_ADJUSTED_WEEKLY_HISTORY_UNAVAILABLE"' in source


def test_ticker_get_reader_only_validates_and_projects_stored_payloads():
    source = Path(__file__).parents[2].joinpath(
        "realtime", "ticker_repository.py",
    ).read_text(encoding="utf-8").split("class RealtimeTickerWorkspaceRepository", 1)[1]

    assert "payload = self._snapshot(ticker, cutoff, cohort_id, snapshot_id," in source
    assert '"retained" if closing_view else read_mode, strict_snapshot=closing_view)' in source
    assert "sort_pattern_watch_rows" not in source
    for prohibited in (
        "materialize_realtime_equity_evidence",
        "produce_realtime_ticker_workspace(",
        "produce_realtime_ticker_workspace_summary(",
        "setup_summary_row(",
        "numpy",
        "pandas",
    ):
        assert prohibited not in source


def test_ticker_reader_reuses_validated_snapshot_but_rechecks_reference_drift():
    app, store = ticker_app()
    params = {"cohort_id": str(COHORT_ID)}
    with TestClient(app) as client:
        assert client.get("/api/stock/TSLA/chart", params=params).status_code == 200
        assert client.get("/api/stock/TSLA/quote", params=params).status_code == 200
        assert client.get("/api/equity/security/TSLA", params=params).status_code == 200
        assert sum(sql.startswith("SELECT snapshot.*") for sql in store.statements) == 1
        store.reference_drift = True
        assert client.get("/api/stock/TSLA/quote", params=params).status_code == 503


def test_ticker_identity_resolver_receives_stored_history_scope_chain(monkeypatch):
    app, store = ticker_app()
    key = (str(COHORT_ID), TICKER_WORKSPACE_VERSION, "TSLA")
    row = store.snapshots[store.current[key]]
    chain = [{
        "cohort_id": str(COHORT_ID),
        "provider_tier": "MASSIVE_DEVELOPER",
        "history_before": OBSERVED_AT.isoformat(),
        "binding_sha256": "b" * 64,
    }]
    row["source_manifest"] = dict(row["source_manifest"], history_scope_chain=chain)
    row["source_manifest_sha256"] = canonical_sha256(row["source_manifest"])
    calls = []

    def resolve(_cursor, manifest, **_kwargs):
        calls.append(manifest)
        assert manifest["history_scope_chain"] == chain
        assert manifest["cohort_id"] == str(COHORT_ID)
        return row["source_manifest"]["source_manifest_sha256"], None

    monkeypatch.setattr(ticker_repository, "source_manifest_identity_cursor", resolve)
    with TestClient(app) as client:
        response = client.get(
            "/api/stock/TSLA/quote",
            params={"cohort_id": str(COHORT_ID), "read_mode": "retained"},
        )
    assert response.status_code == 200, response.text
    assert len(calls) >= 2


@pytest.mark.parametrize("age", [timedelta(days=1), timedelta(days=45)])
def test_retained_ticker_browse_survives_reference_and_market_expiry(age):
    app, store = ticker_app(clock=lambda: OBSERVED_AT + age)
    store.reference_expired = True
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "TSLA")
    params = {"cohort_id": str(COHORT_ID), "snapshot_id": str(snapshot.snapshot_id)}
    with TestClient(app) as client:
        assert client.get("/api/stock/TSLA/workspace-publication", params=params).status_code == 503
        retained = {**params, "read_mode": "retained"}
        response = client.get("/api/stock/TSLA/workspace-publication", params=retained)
        assert response.status_code == 200, response.text
        publication = response.json()
        assert publication["snapshot_id"] == str(snapshot.snapshot_id)
        assert publication["payload_sha256"] == snapshot.payload_sha256
        assert publication["market_time"] == snapshot.payload["quote"]["as_of"]
        assert publication["generated_at"] == snapshot.payload["multi"]["as_of"]
        assert publication["read_mode"] == "RETAINED"
        assert publication["execution_permission"] is False
        assert publication["provider_fetch_performed"] is False
        assert publication["current_data_available"] is False
        assert publication["reference_status"] == "UNAVAILABLE"
        for route in ("chart", "quote", "trade-setup/multi"):
            response = client.get(f"/api/stock/TSLA/{route}", params=retained)
            assert response.status_code == 200, response.text


def test_retained_summary_and_pattern_browse_keep_original_members_after_expiry():
    app, store = ticker_app(clock=lambda: OBSERVED_AT + timedelta(days=45))
    store.reference_expired = True
    store.current[(str(COHORT_ID), TICKER_WORKSPACE_VERSION, "AAPL")] = "rotated"
    params = {"cohort_id": str(COHORT_ID), "read_mode": "retained"}
    with TestClient(app) as client:
        for route in ("/api/tickers/workspace-publication", "/api/chart-patterns/scan"):
            response = client.get(route, params=params)
            assert response.status_code == 200, response.text
            publication = response.json()["publication"]
            assert publication["read_mode"] == "RETAINED"
            assert publication["current_data_available"] is False
            assert publication["execution_permission"] is False
            assert len(publication.get("workspaces", response.json().get("workspaces", []))) == 9
        assert client.get("/api/chart-patterns/scan", params={"cohort_id": str(COHORT_ID)}).status_code == 503


def test_retained_cross_ticker_market_routes_serve_data_while_stale():
    app, _store = ticker_app(clock=lambda: OBSERVED_AT + timedelta(days=45))
    params = {"cohort_id": str(COHORT_ID)}
    with TestClient(app) as client:
        conditions = client.get("/api/stocks/market-conditions", params=params)
        sectors = client.get("/api/sector-intelligence", params=params)
        regime = client.get("/api/market-regime", params=params)

    assert conditions.status_code == sectors.status_code == regime.status_code == 200
    market = conditions.json()
    assert market["stale"] is True
    assert market["benchmarks"]["SPY"]["value"]["close"] > 0
    assert market["stocks"]
    assert market["provider_fetch_performed"] is False
    intelligence = sectors.json()
    assert intelligence["results"]
    assert intelligence["status"] in {"STALE", "EXPIRED"}
    assert intelligence["provider_fetch_performed"] is False
    assert regime.json()["regime"] == "Unknown"


def test_retained_reads_still_reject_invalid_original_reference_and_payload():
    for defect in ("reference_drift", "payload"):
        app, store = ticker_app()
        if defect == "reference_drift":
            store.reference_drift = True
        else:
            key = (str(COHORT_ID), TICKER_WORKSPACE_VERSION, "TSLA")
            store.snapshots[store.current[key]]["payload"]["quote"]["price"] = -1
        with TestClient(app) as client:
            response = client.get("/api/stock/TSLA/workspace-publication",
                                  params={"cohort_id": str(COHORT_ID), "read_mode": "retained"})
            assert response.status_code == (503 if defect == "reference_drift" else 422)


def test_ticker_materialization_requires_separate_publication_role():
    compute = object.__new__(RealtimeProcessDatabase)
    compute._process_plan = MagicMock(role=RealtimeDatabaseRole.COMPUTE)
    not_publication = object.__new__(RealtimeProcessDatabase)
    not_publication._process_plan = MagicMock(role=RealtimeDatabaseRole.COMPUTE)

    with pytest.raises(ValueError, match="PUBLICATION"):
        materialize_realtime_ticker_workspace(compute, not_publication)


def _full_page_writes(monkeypatch):
    """r205: the page split is permanent (its writer is pinned by test_ticker_page_split_dec1). The tests below are
    about the order of evidence, screening and portal writes and about the session-close kept rows, on fake cursors
    that cannot hold page parts, so here the pages are written whole."""
    monkeypatch.setattr(ticker_repository, "_split_cycle_pages", lambda *args, **kwargs: None)

    def full(cursor, cycle):
        for snapshot in cycle.projection.snapshots:
            ticker_repository.persist_portal_snapshot_cursor(cursor, snapshot)
        return tuple(cycle.projection.snapshots)

    monkeypatch.setattr(ticker_repository, "_persist_page_parts_cursor", full)


def test_ticker_materialization_persists_evidence_before_portal(monkeypatch):
    _full_page_writes(monkeypatch)
    compute = object.__new__(RealtimeProcessDatabase)
    compute._process_plan = MagicMock(role=RealtimeDatabaseRole.COMPUTE)
    publication = object.__new__(RealtimeProcessDatabase)
    publication._process_plan = MagicMock(role=RealtimeDatabaseRole.PUBLICATION)
    projection = ticker_projection()
    summary = MagicMock(snapshot_id=uuid5(NAMESPACE_URL, "ticker-summary"))
    events = []

    @contextmanager
    def transaction(database, **options):
        owner = "compute" if database is compute else "publication"
        events.append(("transaction", owner, options))
        yield f"{owner}-cursor"

    monkeypatch.setattr(RealtimeProcessDatabase, "transaction", transaction)
    monkeypatch.setattr(
        ticker_repository, "load_realtime_screening_input",
        lambda cursor, **scope: ticker_fixture(),
    )
    monkeypatch.setattr(
        ticker_repository, "_load_ticker_calendar_inputs",
        lambda cursor, members, cutoff: ((), ()),
    )
    monkeypatch.setattr(
        ticker_repository, "_load_ticker_fundamental_inputs",
        lambda cursor, members, cutoff: ((), ()),
    )
    monkeypatch.setattr(
        ticker_repository, "project_realtime_ticker_workspace",
        lambda inputs, **context: projection,
    )
    monkeypatch.setattr(
        ticker_repository, "produce_realtime_ticker_workspace_summary",
        lambda inputs, snapshots, charts, **options: summary,
    )
    monkeypatch.setattr(
        ticker_repository, "persist_realtime_equity_materialization_batch_cursor",
        lambda cursor, writes: events.append((
            "evidence_batch", cursor, len(writes),
        )),
    )
    monkeypatch.setattr(
        ticker_repository, "persist_screening_generation_cursor",
        lambda cursor, generation: events.append(("screening", cursor, generation.generation_id)),
    )
    monkeypatch.setattr(
        ticker_repository, "persist_portal_snapshot_cursor",
        lambda cursor, snapshot: events.append(("portal", cursor, snapshot.snapshot_id)),
    )

    snapshots = materialize_realtime_ticker_workspace(
        compute, publication, cohort_id=COHORT_ID,
    )

    assert snapshots == projection.snapshots
    assert [event[1] for event in events if event[0] == "transaction"] == [
        "compute", "compute", "compute", "compute", "publication",
    ]
    evidence_positions = [
        index for index, event in enumerate(events)
        if event[0] == "evidence_batch"
    ]
    portal_positions = [index for index, event in enumerate(events) if event[0] == "portal"]
    assert [events[index][2] for index in evidence_positions] == [9 * 5, 9 * 5]
    assert len(portal_positions) == 11
    assert max(evidence_positions) < min(portal_positions)
    # The screening generation the workspaces name is persisted once, by the compute role, after the evidence.
    screening_positions = [index for index, event in enumerate(events) if event[0] == "screening"]
    assert len(screening_positions) == 1
    assert events[screening_positions[0]][1:] == ("compute-cursor", projection.screening_generation.generation_id)
    assert max(evidence_positions) < screening_positions[0] < min(portal_positions)


@pytest.mark.parametrize("advanced", (False, True), ids=("developer", "advanced"))
def test_session_close_materialization_keeps_summary_and_pattern_only_and_publishes_both_releases(
    monkeypatch, advanced,
):
    from realtime.portal_projection_repository import PortalReleaseReceipt, session_close_snapshot
    from realtime.ticker_projection import PATTERN_WATCH_PUBLICATION_VERSION
    _full_page_writes(monkeypatch)
    compute = object.__new__(RealtimeProcessDatabase)
    compute._process_plan = MagicMock(role=RealtimeDatabaseRole.COMPUTE)
    publication = object.__new__(RealtimeProcessDatabase)
    publication._process_plan = MagicMock(role=RealtimeDatabaseRole.PUBLICATION)
    inputs = advanced_closing_fixture() if advanced else ticker_fixture()
    projection = project_realtime_ticker_workspace(inputs) if advanced else ticker_projection()
    receipt = PortalReleaseReceipt(
        uuid5(NAMESPACE_URL, "receipt"), COHORT_ID, inputs.provider_tier, inputs.cutoff, "9" * 64,
    )
    persisted, releases = [], []

    @contextmanager
    def transaction(database, **options):
        yield "compute-cursor" if database is compute else "publication-cursor"

    def persist(cursor, snapshot, **options):
        persisted.append((snapshot.snapshot_type, options.get("retention")))
        if options.get("retention") == RETENTION_HOT_AND_KEPT:
            return options.get("kept_snapshot") or session_close_snapshot(snapshot)

    monkeypatch.setattr(RealtimeProcessDatabase, "transaction", transaction)
    monkeypatch.setattr(ticker_repository, "load_realtime_screening_input", lambda cursor, **scope: inputs)
    monkeypatch.setattr(ticker_repository, "_load_ticker_calendar_inputs", lambda cursor, members, cutoff: ((), ()))
    monkeypatch.setattr(ticker_repository, "_load_ticker_fundamental_inputs", lambda cursor, members, cutoff: ((), ()))
    monkeypatch.setattr(ticker_repository, "project_realtime_ticker_workspace", lambda inputs, **context: projection)
    monkeypatch.setattr(ticker_repository, "persist_realtime_equity_materialization_batch_cursor",
                        lambda cursor, writes: None)
    monkeypatch.setattr(ticker_repository, "persist_screening_generation_cursor", lambda cursor, generation: None)
    monkeypatch.setattr(ticker_repository, "persist_portal_snapshot_cursor", persist)
    monkeypatch.setattr(ticker_repository, "publish_portal_release_cursor",
                        lambda cursor, active, snapshots, **options: releases.append((snapshots, options)))

    materialize_realtime_ticker_workspace(compute, publication, receipt=receipt, session_close=True,
                                          cohort_id=COHORT_ID)

    # r205: the window's TICKER_QUOTES_V1 is permanent (hot only, in the intraday release).
    assert [row for row in persisted if row[1] is None] == [
        (TICKER_WORKSPACE_VERSION, None)
    ] * len(inputs.members) + [("TICKER_QUOTES_V1", None)]
    assert sorted(row for row in persisted if row[1]) == [
        (PATTERN_WATCH_PUBLICATION_VERSION, RETENTION_HOT_AND_KEPT),
        ("TICKER_WORKSPACE_SUMMARY_V1", RETENTION_HOT_AND_KEPT),
    ]
    assert len(releases) == 2
    assert len(releases[0][0]) == len(inputs.members) + 3 and releases[0][1] == {}
    assert releases[0][0][-1].snapshot_type == "TICKER_QUOTES_V1"
    kept = releases[1][0]
    assert sorted(row.snapshot_type for row in kept) == [PATTERN_WATCH_PUBLICATION_VERSION, "TICKER_WORKSPACE_SUMMARY_V1"]
    assert releases[1][1]["release_class"] == "SESSION_CLOSE"
    summary = next(row for row in kept if row.snapshot_type == "TICKER_WORKSPACE_SUMMARY_V1")
    assert set(summary.payload["setup_evidence_refs"]) == {row["ticker"] for row in inputs.members}
    assert len(summary.payload["workspaces"]) == len(inputs.members)
    assert summary.source_manifest["setup_evidence_set"]["count"] == len(inputs.members)
    assert "references" not in summary.source_manifest and "workspaces" not in summary.source_manifest


def test_pattern_bundle_has_distinct_window_policy_without_changing_setup_policy():
    projection = ticker_projection()
    result = projection.pattern_materializations[0]
    policy = "a" * 64
    pattern = ticker_repository._ticker_feature_definition(result, policy, pattern_watch=True)
    setup = ticker_repository._ticker_feature_definition(result, policy)
    assert pattern.bundle_sha256 != setup.bundle_sha256
    assert pattern.dependency_spec["primary_window"] == 300
    assert setup.dependency_spec["primary_window"] == 500
    assert pattern.dependency_spec["version"] == "realtime-pattern-watch-input-v1"


def test_pattern_publication_presorts_views_and_retains_empty_analysis_receipts():
    from realtime.ticker_projection import produce_realtime_pattern_watch_publication
    inputs = ticker_fixture()
    snapshots = ticker_snapshots()
    publication = produce_realtime_pattern_watch_publication(inputs, snapshots)
    daily = publication.payload["views"]["1d"]
    assert daily["status"] == "COMPLETE"
    assert daily["scanned"] == 9
    assert len(daily["analysis_refs"]) == 9
    assert all(sum(ref["evidence_type"] == "FEATURE_SNAPSHOT" for ref in refs) == 1
               for refs in daily["analysis_refs"].values())
    assert set(publication.payload["views"]) == {"30m", "1h", "1d", "1wk", "1mo"}
    assert publication.payload["pattern_policy"] == "pattern_watch_long_frames_v2"
    assert publication.source_manifest["primary_window"] == 300
    empty = []
    for snapshot in snapshots:
        payload = deepcopy(snapshot.payload)
        payload["patterns"]["1d"]["patterns"] = []
        empty.append(replace(snapshot, payload=payload))
    empty_publication = produce_realtime_pattern_watch_publication(inputs, empty)
    empty_daily = empty_publication.payload["views"]["1d"]
    assert empty_daily["status"] == "COMPLETE"
    assert empty_daily["results"] == [] and empty_daily["matched_tickers"] == 0
    assert len(empty_daily["analysis_refs"]) == 9
    missing_payload = deepcopy(empty[0].payload)
    del missing_payload["patterns"]["1d"]
    missing = [replace(empty[0], payload=missing_payload), *empty[1:]]
    unavailable = produce_realtime_pattern_watch_publication(inputs, missing).payload["views"]["1d"]
    assert unavailable["status"] == "UNAVAILABLE" and unavailable["unavailable_tickers"] == [empty[0].snapshot_key]
    # G102 A2, found Nov 9: a member the projection dropped does not fail the publication for the others.
    dropped = produce_realtime_pattern_watch_publication(inputs, empty[1:])
    daily = dropped.payload["views"]["1d"]
    assert daily["status"] == "COMPLETE" and daily["unavailable_tickers"] == [empty[0].snapshot_key]
    assert daily["scanned"] == len(empty) - 1 and len(dropped.payload["workspaces"]) == len(empty) - 1
    with pytest.raises(ValueError, match="Pattern Watch publication requires"):
        produce_realtime_pattern_watch_publication(inputs, [])
    with pytest.raises(ValueError, match="Pattern Watch publication requires"):
        produce_realtime_pattern_watch_publication(inputs, [empty[1], *empty[1:]])


def test_pattern_publication_reader_is_stored_only_and_pinned(monkeypatch):
    app, store = ticker_app()
    publication = ticker_repository.produce_realtime_pattern_watch_publication(ticker_fixture(), ticker_snapshots())
    monkeypatch.setattr(ticker_repository, "sort_pattern_watch_rows", lambda *args: pytest.fail("GET must not sort patterns"), raising=False)
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    start = len(store.statements)
    actual = reader.scan_patterns(interval="1d", limit=1, available_by=OBSERVED_AT, cohort_id=COHORT_ID)
    assert actual["results"] == publication.payload["views"]["1d"]["results"][:1]
    assert actual["scanned"] == 9 and actual["read_source"] == "PATTERN_WATCH_V1"
    assert actual["publication"]["snapshot_id"] == str(publication.snapshot_id)
    assert all(statement.startswith(("SELECT", "SET")) for statement in store.statements[start:])
    assert not any("SELECT snapshot.snapshot_id, snapshot.payload_sha256" in statement for statement in store.statements[start:])
    key = (str(COHORT_ID), "PATTERN_WATCH_V1", "PLATFORM")
    store.current[key] = "missing"
    pinned = reader.scan_patterns(interval="1d", limit=1, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                                  snapshot_id=publication.snapshot_id)
    assert pinned["results"] == actual["results"]
    with pytest.raises(LookupError):
        reader.scan_patterns(interval="1d", limit=1, available_by=OBSERVED_AT, cohort_id=COHORT_ID)


def test_pattern_scan_without_new_publication_never_rebuilds_from_ticker_snapshots(monkeypatch):
    app, store = ticker_app()
    store.current.pop((str(COHORT_ID), "PATTERN_WATCH_V1", "PLATFORM"))
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    monkeypatch.setattr(reader, "_snapshot", lambda *args: pytest.fail("Missing release must not aggregate ticker payloads"))
    with pytest.raises(LookupError, match="no stored publication"):
        reader.scan_patterns(interval="1d", limit=100, available_by=OBSERVED_AT, cohort_id=COHORT_ID)


@pytest.mark.parametrize("defect", ["missing_evidence", "corrupt_evidence", "payload", "reference", "action", "wrong_pin"])
def test_pattern_publication_reader_rejects_integrity_drift(defect):
    app, store = ticker_app()
    if defect in {"missing_evidence", "corrupt_evidence"}:
        setattr(store, defect, True)
    elif defect == "payload":
        row = next(row for row in store.snapshots.values() if row["snapshot_type"] == "PATTERN_WATCH_V1")
        row["payload"]["views"]["1d"]["scanned"] = 99
    elif defect == "reference":
        store.reference_drift = True
    elif defect == "action":
        store.action_drift = True
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    with pytest.raises((ValueError, LookupError)):
        reader.scan_patterns(interval="1d", limit=100, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                             snapshot_id=ticker_snapshots()[0].snapshot_id if defect == "wrong_pin" else None)


def test_pattern_publication_reader_keeps_complete_empty_distinct_from_missing():
    from realtime.ticker_projection import produce_realtime_pattern_watch_publication
    app, store = ticker_app()
    snapshots = []
    for snapshot in ticker_snapshots():
        payload = deepcopy(snapshot.payload)
        payload["patterns"]["1d"]["patterns"] = []
        snapshots.append(replace(snapshot, payload=payload))
    publication = produce_realtime_pattern_watch_publication(ticker_fixture(), snapshots)
    store.publish(publication)
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    result = reader.scan_patterns(interval="1d", limit=100, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                                  snapshot_id=publication.snapshot_id)
    assert result["results"] == [] and result["scanned"] == 9
    row = store.snapshots[str(publication.snapshot_id)]
    row["payload"]["views"]["1d"]["status"] = "UNAVAILABLE"
    row["payload_sha256"] = canonical_sha256(row["payload"])
    with pytest.raises(LookupError, match="complete stored interval"):
        reader.scan_patterns(interval="1d", limit=100, available_by=OBSERVED_AT, cohort_id=COHORT_ID,
                             snapshot_id=publication.snapshot_id)


@pytest.mark.parametrize("failure", ["wrong_cohort", "payload", "manifest", "reference", "action"])
def test_stored_contract_fails_closed(failure):
    app, store = ticker_app()
    row = next(row for row in store.snapshots.values() if row["snapshot_key"] == "SPY")
    if failure in {"payload", "manifest"}:
        row["payload" if failure == "payload" else "source_manifest"]["ticker"] = "DRIFT"
    elif failure == "reference":
        store.reference_drift = True
    elif failure == "action":
        store.action_drift = True
    cohort = str(uuid5(NAMESPACE_URL, "wrong-cohort")) if failure == "wrong_cohort" else str(COHORT_ID)
    with TestClient(app) as client:
        response = client.get("/api/stock/SPY/quote", params={"cohort_id": cohort})
        assert response.status_code in {422, 503}


def test_missing_intervals_calendar_expiry_and_periods_never_fallback():
    app, _ = ticker_app()
    params = {"cohort_id": str(COHORT_ID)}
    with TestClient(app) as client:
        assert client.get("/api/stock/SPY/chart", params=dict(params, interval="1m")).status_code == 200
        calendar = client.get("/api/options/calendar/SPY", params=params)
        assert calendar.status_code == 200
        assert calendar.json()["available"] is False
        assert calendar.json()["reason"] == "EVENT_CALENDAR_COVERAGE_INCOMPLETE"
        assert client.get("/api/stock/SPY/chart", params=dict(params, period="bogus")).status_code == 422
        full = client.get("/api/stock/SPY/chart", params=dict(params, interval="5m", period="5y")).json()
        short = client.get("/api/stock/SPY/chart", params=dict(params, interval="5m", period="1d")).json()
        assert 0 < len(short) < len(full)
        assert short == full[-len(short):]
    expired, expired_store = ticker_app(clock=lambda: OBSERVED_AT + timedelta(days=12))
    for row in expired_store.snapshots.values():
        row["valid_until"] = OBSERVED_AT
    with TestClient(expired) as client:
        assert client.get("/api/stock/SPY/quote", params=params).status_code == 200
        assert client.get("/api/stock/SPY/chart", params=params).status_code == 200
        multi = client.get("/api/stock/SPY/trade-setup/multi", params=params)
        assert multi.status_code == 200
        payload = multi.json()
        assert set(payload["setups"]) == {"30m", "1h", "1d", "1wk", "1mo"}
        assert any(
            metrics["status"] == "EXPIRED" and metrics["is_serveable"] is False
            for metrics in payload["setup_read_metrics"].values()
        )
        freshness = client.get("/api/equity/materialization-status", params=params)
        assert freshness.status_code == 200
        assert freshness.json()["status"] == "EXPIRED"
        assert freshness.json()["source"] == "TICKER_WORKSPACE_V1"
        assert freshness.json()["ticker_count"] == 9
        assert freshness.json()["serving_latest_available"] is True


def test_serveable_stale_setups_retain_stored_confluence_zones():
    app, _ = ticker_app(clock=lambda: OBSERVED_AT + timedelta(days=1))
    with TestClient(app) as client:
        response = client.get(
            "/api/stock/AAPL/trade-setup/multi",
            params={"cohort_id": str(COHORT_ID)},
        )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert any(
        metrics["status"] == "STALE" and metrics["is_serveable"]
        for metrics in payload["setup_read_metrics"].values()
    )
    assert payload["confluence_zones"]


def test_ticker_profile_projects_exact_retained_calendar_and_fundamentals():
    inputs = ticker_fixture()
    security_id = next(row["security_id"] for row in inputs.members if row["ticker"] == "AAPL")
    event_time = datetime(2026, 10, 4, 20, 0, tzinfo=timezone.utc)
    market_events = (
        dict(
            revision_id=uuid5(NAMESPACE_URL, "ticker-calendar-aapl"), security_id=security_id,
            event_key="aapl-q3", event_type="EARNINGS", event_date=event_time.date(),
            announced_at=None, event_timezone="America/New_York", time_precision="DATE_ONLY",
            status="SCHEDULED", source="finnhub", observed_at=OBSERVED_AT,
            received_at=OBSERVED_AT, valid_until=OBSERVED_AT + timedelta(days=30),
            payload_sha256="b" * 64,
        ),
        dict(
            revision_id=uuid5(NAMESPACE_URL, "ticker-calendar-fed"), security_id=None,
            event_key="fomc-oct", event_type="FED_RATE_DECISION", event_date=event_time.date(),
            announced_at=None, event_timezone="America/New_York", time_precision="DATE_ONLY",
            status="SCHEDULED", source="federal_reserve", observed_at=OBSERVED_AT,
            received_at=OBSERVED_AT, valid_until=OBSERVED_AT + timedelta(days=30),
            payload_sha256="c" * 64,
        ),
    )
    event_coverage = (
        dict(
            coverage_id=uuid5(NAMESPACE_URL, "ticker-calendar-aapl-coverage"), security_id=security_id,
            event_type="EARNINGS", window_start=inputs.session - timedelta(days=1),
            window_end=inputs.session + timedelta(days=30), source="finnhub", verdict="COVERED",
            checked_at=OBSERVED_AT, valid_until=OBSERVED_AT + timedelta(days=30), evidence_sha256="d" * 64,
        ),
        dict(
            coverage_id=uuid5(NAMESPACE_URL, "ticker-calendar-fed-coverage"), security_id=None,
            event_type="FED_RATE_DECISION", window_start=inputs.session - timedelta(days=1),
            window_end=inputs.session + timedelta(days=30), source="federal_reserve", verdict="COVERED",
            checked_at=OBSERVED_AT, valid_until=OBSERVED_AT + timedelta(days=30), evidence_sha256="e" * 64,
        ),
    )
    fundamental_reports = (
        dict(
            report_id=uuid5(NAMESPACE_URL, "ticker-fundamental-aapl"), security_id=security_id,
            security_revision_id=next(
                row["security_revision_id"] for row in inputs.members if row["ticker"] == "AAPL"
            ),
            cik="0000000001", accession_number="0000000001-26-000001", form_type="10-Q",
            timeframe="quarterly", fiscal_year=2026, fiscal_quarter=3,
            period_end=date(2026, 9, 30), filing_date=date(2026, 10, 1),
            availability_time=OBSERVED_AT - timedelta(days=1), observed_at=OBSERVED_AT,
            source="POLYGON_FINANCIALS_V1", source_key="aapl-2026-q3",
            metrics={
                "revenue": "100000000", "gross_profit": "40000000",
                "operating_income": "25000000", "net_income": "20000000",
                "diluted_eps": "2.50", "free_cash_flow": "18000000",
                "total_equity": "75000000",
            },
            payload_sha256="f" * 64, quality_codes=("FILING_AVAILABILITY_DATE_ONLY",),
        ),
    )
    fundamental_coverage = (
        dict(
            coverage_id=uuid5(NAMESPACE_URL, "ticker-fundamental-aapl-coverage"),
            security_id=security_id, window_start=date(2021, 10, 1), window_end=inputs.session,
            source="massive", report_count=1, response_sha256="1" * 64,
            checked_at=OBSERVED_AT, valid_until=OBSERVED_AT + timedelta(days=30),
        ),
    )
    snapshots = produce_realtime_ticker_workspace(
        inputs, market_events=market_events, market_event_coverage=event_coverage,
        fundamental_reports=fundamental_reports, fundamental_coverage=fundamental_coverage,
    )
    app, _ = ticker_app(snapshots=snapshots)
    with TestClient(app) as client:
        response = client.get(
            "/api/options/calendar/AAPL",
            params={"cohort_id": str(COHORT_ID), "days_forward": 30},
        )
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["available"] is True
    assert payload["reason"] is None
    assert payload["provider_fetch_performed"] is False
    assert payload["data"]["earnings_state"] == "BLOCKED"
    assert payload["data"]["fed_state"] == "BLOCKED"
    assert [row["event_type"] for row in payload["data"]["events"]] == [
        "EARNINGS", "FED_RATE_DECISION",
    ]
    with TestClient(app) as client:
        profile = client.get(
            "/api/equity/security/AAPL",
            params={"cohort_id": str(COHORT_ID), "report_limit": 12},
        )
    assert profile.status_code == 200, profile.text
    reports = profile.json()["fundamental_reports"]
    assert len(reports) == 1
    assert reports[0]["fiscal_year"] == 2026
    assert reports[0]["revenue"] == "100000000"
    assert "fundamentals" not in profile.json()["missing_producers"]


@pytest.mark.parametrize("failure", ["basis", "lineage", "identity", "future", "split", "coverage", "reference"])
def test_producer_rejects_evidence_drift(failure):
    inputs = ticker_fixture()
    ticker = "NFLX" if failure == "split" else "AAPL"
    member = next(row for row in inputs.members if row["ticker"] == ticker)
    inputs = replace(
        inputs, members=(member,), bars=tuple(row for row in inputs.bars if row["ticker"] == ticker),
        actions=tuple(row for row in inputs.actions if row["ticker"] == ticker),
        coverage=tuple(row for row in inputs.coverage if row["security_id"] == member["security_id"]),
    )
    if failure == "coverage":
        inputs = replace(inputs, coverage=())
    elif failure == "reference":
        members = deepcopy(inputs.members)
        members[0]["security_type"] = None
        inputs = replace(inputs, members=members)
    elif failure == "split":
        actions = deepcopy(inputs.actions)
        actions[0]["effective_date"] = inputs.session
        inputs = replace(inputs, actions=actions)
    else:
        rows = deepcopy(inputs.bars)
        row = next(row for row in rows if row["interval"] == "1wk")
        if failure == "basis":
            row["adjustment_basis"] = "RAW_UNADJUSTED"
        elif failure == "lineage":
            row["source_kind"] = "DERIVED"
        elif failure == "identity":
            row["instrument_id"] += 1
        elif failure == "future":
            row["observed_at"] = OBSERVED_AT + timedelta(minutes=1)
        inputs = replace(inputs, bars=rows)
    if failure == "split":
        (snapshot,) = produce_realtime_ticker_workspace(inputs)
        payload = snapshot.payload
        assert payload["missing_producers"]["raw_history"] == "RAW_SPLIT_WINDOW_REVIEW"
        assert payload["multi"]["errors"]["30m"] == "RAW_SPLIT_WINDOW_REVIEW"
        assert payload["multi"]["errors"]["1h"] == "RAW_SPLIT_WINDOW_REVIEW"
    else:
        with pytest.raises(ValueError):
            produce_realtime_ticker_workspace(inputs)


def test_portal_loader_reads_exact_retained_intervals_and_causal_clocks():
    inputs = ticker_fixture()
    cursor = MagicMock()
    cursor.fetchone.return_value = dict(manifest_id=UUID(int=1), manifest_sha256="a" * 64,
                                       stock_count=9, provider_tier=inputs.provider_tier.value)
    cursor.fetchall.side_effect = [inputs.members, inputs.bars, inputs.actions, inputs.coverage]
    loaded = load_realtime_screening_input(
        cursor, cohort_id=COHORT_ID, session=inputs.session, cutoff=OBSERVED_AT,
        source_generation=3, include_portal_history=True,
    )
    assert loaded == inputs
    bar_sql = cursor.execute.call_args_list[2].args[0]
    assert "interval IN ('1m','5m','15m','30m','1h')" in bar_sql
    assert "adjustment_basis='RAW_UNADJUSTED' AND interval='1d'" in bar_sql
    assert "interval='1wk' AND session_date BETWEEN %s AND %s" in bar_sql
    assert "interval='1mo' AND session_date BETWEEN %s AND %s" in bar_sql
    assert "interval IN ('15m','30m','1h','1d') AND source_kind='DERIVED' THEN 5" in bar_sql
    assert "interval='1d' AND source_kind='NATIVE_REST' THEN 5" in bar_sql
    assert "interval IN ('1wk','1mo') AND source_kind='DERIVED' THEN 5" in bar_sql
    assert "quality_codes" in bar_sql
    assert "provider_published_at<=%s" in bar_sql and "created_at<=%s" in bar_sql
    action_sql = cursor.execute.call_args_list[-2].args[0]
    assert "newer.source_key=action.source_key" in action_sql
    assert "newer.action_type=action.action_type" in action_sql
    assert "newer.received_at<=%s AND newer.observed_at<=%s" in action_sql
    assert "observation_ties" in action_sql


def test_portal_loader_rejects_conflicting_action_observation_ties():
    inputs = ticker_fixture()
    cursor = MagicMock()
    cursor.fetchone.return_value = dict(manifest_id=UUID(int=1), manifest_sha256="a" * 64,
                                       stock_count=9, provider_tier=inputs.provider_tier.value)
    actions = tuple({**row, "observation_ties": 2} for row in inputs.actions)
    cursor.fetchall.side_effect = [inputs.members, inputs.bars, actions]
    with pytest.raises(ValueError, match="corporate-action observations conflict"):
        load_realtime_screening_input(
            cursor, cohort_id=COHORT_ID, session=inputs.session, cutoff=OBSERVED_AT,
            source_generation=3, include_portal_history=True,
        )


def test_native_5m_window_drift_fails_closed_even_when_long_derived_intervals_are_absent():
    inputs = ticker_fixture()
    member = next(row for row in inputs.members if row["ticker"] == "AAPL")
    plan = build_realtime_equity_portal_history_plan(inputs.session)
    rows = [deepcopy(row) for row in inputs.bars if row["ticker"] == "AAPL"
            and (row["adjustment_basis"] == "ADJUSTED" or row["interval"] == "5m"
                 or row["session_date"] >= plan.raw_sessions[-20])]
    first = next(row for row in rows if row["interval"] == "5m" and row["session_date"] == plan.raw_start)
    first["bar_start"] += timedelta(minutes=1)
    first["bar_end"] += timedelta(minutes=1)
    focused = replace(inputs, members=(member,), bars=tuple(rows), actions=(),
                      coverage=tuple(row for row in inputs.coverage if row["security_id"] == member["security_id"]))
    with pytest.raises(ValueError, match="native 5m session windows"):
        produce_realtime_ticker_workspace(focused)


def test_mixed_native_and_derived_monthly_history_is_available():
    inputs = ticker_fixture()
    member = next(
        row for row in inputs.members if row["ticker"] == "AAPL"
    )
    own_rows = [
        deepcopy(row)
        for row in inputs.bars
        if row["ticker"] == "AAPL"
    ]
    adjusted_daily = tuple(
        _fact(row, inputs)
        for row in own_rows
        if row["interval"] == "1d"
        and row["adjustment_basis"] == "ADJUSTED"
    )
    derived = derive_realtime_interval_facts(
        _security("AAPL"),
        adjusted_daily,
        target_interval="1mo",
        observed_at=inputs.cutoff,
        ingestion_segment_id=UUID(int=900),
    )[-1]
    revision = derived.revision
    target = next(
        row
        for row in own_rows
        if row["interval"] == "1mo"
        and row["session_date"] == revision.session_date
    )
    target.update({
        "bar_revision_id": revision.bar_revision_id,
        "bar_start": revision.bar_start,
        "bar_end": revision.bar_end,
        "open": float(revision.open_price),
        "high": float(revision.high_price),
        "low": float(revision.low_price),
        "close": float(revision.close_price),
        "volume": float(revision.volume),
        "vwap": (
            float(revision.vwap)
            if revision.vwap is not None
            else None
        ),
        "transaction_count": revision.transaction_count,
        "source_kind": revision.source_kind.value,
        "source_revision_ids": revision.source_bar_revision_ids,
        "observed_at": revision.system_observed_at,
        "replay_available_at": revision.replay_available_at,
        "provider_published_at": revision.provider_published_at,
        "availability_mode": revision.availability_mode.value,
        "ingestion_segment_id": revision.ingestion_segment_id,
        "payload_sha256": revision.payload_sha256,
        "quality_codes": revision.quality_codes,
    })
    focused = replace(
        inputs,
        members=(member,),
        bars=tuple(own_rows),
        actions=tuple(
            row for row in inputs.actions if row["ticker"] == "AAPL"
        ),
        coverage=tuple(
            row
            for row in inputs.coverage
            if row["security_id"] == member["security_id"]
        ),
    )

    projection = project_realtime_ticker_workspace(focused)

    assert projection.snapshots[0].payload["chart_refs"]["1mo"] == (
        "1mo:ADJUSTED"
    )


def test_stored_workspace_carries_references_not_bodies():
    from realtime.lineage_head import BOUNDED_WORKSPACE_PAYLOAD_BYTES, require_bounded_payload

    for snapshot in ticker_snapshots():
        payload, groups = snapshot.payload, snapshot.source_manifest["bar_lineage"]["groups"]
        assert "charts" not in payload and "evidence" not in payload
        assert canonical_sha256(payload) == snapshot.payload_sha256
        assert len(canonical_json(payload)) < 80_000
        assert set(payload["chart_refs"]) == set(payload["chart_market_times"]) == {
            "1m", "5m", "15m", "30m", "1h", "1d", "1wk", "1mo"}
        for interval, key in payload["chart_refs"].items():
            assert groups[key]["last_bar_end"] == payload["chart_market_times"][interval]
        assert all(set(ref) == {"evidence_id", "evidence_type", "payload_sha256"}
                   for rows in payload["evidence_index"].values() for ref in rows)
        embedded = dict(payload, charts=old_embedded_charts(snapshot.snapshot_key, payload["chart_refs"]))
        with pytest.raises(ValueError, match="by-reference payload"):
            require_bounded_payload(embedded, name="embedded")
        assert len(canonical_json(embedded)) > BOUNDED_WORKSPACE_PAYLOAD_BYTES


def test_summary_is_fed_by_the_in_process_charts_the_stored_payload_only_references():
    projection = ticker_projection()
    summary = produce_realtime_ticker_workspace_summary(
        ticker_fixture(), projection.snapshots, projection.summary_charts)
    aapl = next(row for row in summary.payload["overview"] if row["ticker"] == "AAPL")
    daily = old_embedded_charts("AAPL", {"1d": "1d:ADJUSTED"})["1d"]
    assert (aapl["close"], aapl["open"], aapl["volume"]) == (
        daily[-1]["close"], daily[-1]["open"], daily[-1]["volume"])
    assert set(projection.summary_charts["AAPL"]) == {"1d", "1wk"}
    with pytest.raises(KeyError):
        produce_realtime_ticker_workspace_summary(ticker_fixture(), projection.snapshots, {})
    # jsonb stores no negative zero, so a stored -0.0 would read back as 0.0 and fail its checksum.
    assert not [value for row in summary.payload["overview"] for value in row.values()
                if isinstance(value, float) and value == 0 and math.copysign(1, value) < 0]


def test_reader_composes_the_charts_and_evidence_the_payload_used_to_embed():
    from realtime.ticker_references import compose_evidence

    app, store = ticker_app()
    start = len(store.statements)
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    for snapshot in ticker_snapshots():
        ticker = snapshot.snapshot_key
        stored, manifest = as_stored_json(snapshot.payload), as_stored_json(snapshot.source_manifest)
        loaded = reader._snapshot(ticker, OBSERVED_AT, COHORT_ID)
        # The workspace is read back compact; the bodies are composed on demand, never kept in its entry.
        assert "charts" not in loaded and "evidence" not in loaded
        assert {key: value for key, value in loaded.items() if key not in {"_chart_source", "evidence_refs"}
                } == {**stored, "context": loaded["context"]}
        old_charts = old_embedded_charts(ticker, stored["chart_refs"])
        for interval, expected in old_charts.items():
            chart = reader.read(ticker, "chart", interval=interval, period="5y", available_by=OBSERVED_AT,
                                cohort_id=COHORT_ID)
            assert as_stored_json(chart) == as_stored_json(expected)
        with store.cursor() as cursor:
            bodies = ticker_repository._verified_evidence_bodies(
                cursor, manifest, stored, cohort_id=COHORT_ID, cutoff=OBSERVED_AT)
        assert as_stored_json(compose_evidence(stored["evidence_index"], bodies)) == as_stored_json(
            old_embedded_evidence(snapshot))
    # Reads only (the G102 A4 head read is a read-only WITH ... SELECT; r205: a page named in full is first looked up
    # by its parts inside a savepoint, the split being permanent).
    assert all(sql.startswith(("SELECT", "SET", "WITH candidate AS (SELECT", "SAVEPOINT ticker_page_split",
                               "ROLLBACK TO SAVEPOINT ticker_page_split", "RELEASE SAVEPOINT ticker_page_split"))
               for sql in store.statements[start:])
    assert not any("canonical" in sql or "public." in sql for sql in store.statements)


def test_a_chart_is_composed_when_it_is_read_and_cached_per_snapshot_and_interval():
    app, store = ticker_app()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    reader._chart_cache = BoundedCache(2)
    start = len(store.statements)

    def bar_reads():
        return [sql for sql in store.statements[start:] if sql.startswith("WITH candidate AS (")]

    read = lambda interval: reader.read(  # noqa: E731
        "AAPL", "chart", interval=interval, period="5y", available_by=OBSERVED_AT, cohort_id=COHORT_ID)
    reader.read("AAPL", "quote", available_by=OBSERVED_AT, cohort_id=COHORT_ID)
    assert bar_reads() == []
    first = read("1d")
    assert len(bar_reads()) == 1 and read("1d") == first and len(bar_reads()) == 1
    read("5m"), read("1mo")
    assert len(bar_reads()) == 3 and len(reader._chart_cache) == 2
    read("1d")
    assert len(bar_reads()) == 4
    assert all(sql.count("head.bar_start>=target.first_bar_start") == 1 for sql in bar_reads())


@pytest.mark.parametrize("interval", ["1m", "5m", "1d", "1wk", "1mo"])
@pytest.mark.parametrize("defect", ["revised", "retired"])
def test_a_chart_whose_bar_changed_after_publication_draws_the_current_bars(defect, interval, caplog):
    """G102 A2 (design 6.1, G36): a bar revised or retired after publication no longer refuses the chart; the
    chart draws the bars current now over the published range, and the other reads are untouched."""
    def read(store, ticker, frame, contract="chart"):
        options = dict(interval=frame, period="5y") if contract == "chart" else {}
        return RealtimeTickerWorkspaceRepository(store.cursor).read(
            ticker, contract, available_by=OBSERVED_AT, cohort_id=COHORT_ID, **options)

    _app, clean = ticker_app()
    _app, store = ticker_app()
    getattr(store, f"{defect}_bars").add(("AAPL", interval))
    with caplog.at_level("WARNING", logger="realtime.ticker_repository"):
        drawn = read(store, "AAPL", interval)
    assert "chart drawn from current bars" in caplog.text
    published = read(clean, "AAPL", interval)
    # The fake revises only the revision id and payload hash, so the points match; a retired bar is not drawn.
    assert drawn == (published[:-1] if defect == "retired" else published)
    other = "15m" if interval != "15m" else "30m"
    assert read(store, "AAPL", other) == read(clean, "AAPL", other)
    assert read(store, "MSFT", interval) == read(clean, "MSFT", interval)
    assert read(store, "AAPL", None, "quote") == read(clean, "AAPL", None, "quote")


def test_a_chart_with_no_current_bar_in_its_published_range_is_unavailable():
    _app, store = ticker_app()
    store._bar_rows = store._head_rows = lambda params: []
    with pytest.raises(ticker_repository.TickerPublicationUnavailable, match="no current bars in its published range"):
        RealtimeTickerWorkspaceRepository(store.cursor).read(
            "AAPL", "chart", interval="1d", period="5y", available_by=OBSERVED_AT, cohort_id=COHORT_ID)


@pytest.mark.parametrize("read_mode", ["current", "retained"])
@pytest.mark.parametrize("defect", ["vanished", "tampered"])
def test_reader_verifies_every_referenced_evidence_row_not_only_the_setups(defect, read_mode):
    app, store = ticker_app()
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "AAPL")
    other = next(UUID(ref["evidence_id"]) for rows in snapshot.payload["evidence_index"].values()
                 for ref in rows if ref["evidence_type"] != "TRADE_SETUP")
    getattr(store, f"{defect}_evidence").add(other)
    with TestClient(app) as client:
        response = client.get("/api/stock/AAPL/quote", params={"cohort_id": str(COHORT_ID), "read_mode": read_mode})
        assert response.status_code == 422
        assert "immutable identity/hash" in response.json()["detail"]


def test_reader_still_serves_a_workspace_published_with_embedded_bodies():
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "AAPL")
    legacy_payload = {key: value for key, value in snapshot.payload.items()
                      if key not in {"chart_refs", "evidence_index"}}
    legacy_payload.update(
        charts=old_embedded_charts("AAPL", snapshot.payload["chart_refs"]), evidence=old_embedded_evidence(snapshot))
    legacy = build_portal_snapshot(
        cohort_id=snapshot.cohort_id, provider_tier=snapshot.provider_tier, snapshot_type=snapshot.snapshot_type,
        snapshot_key=snapshot.snapshot_key, source_generation=snapshot.source_generation,
        source_manifest=snapshot.source_manifest, payload=legacy_payload, generated_at=snapshot.generated_at)
    app, store = ticker_app(snapshots=[legacy if row.snapshot_key == "AAPL" else row for row in ticker_snapshots()])
    params = {"cohort_id": str(COHORT_ID)}
    with TestClient(app) as client:
        chart = client.get("/api/stock/AAPL/chart", params=dict(params, interval="1d", period="5y"))
        assert chart.status_code == 200, chart.text
        assert chart.json() == as_stored_json(legacy_payload["charts"]["1d"])
        publication = client.get("/api/stock/AAPL/workspace-publication", params=params)
        assert publication.status_code == 200, publication.text
        assert set(publication.json()["evidence_refs"]) == {"30m", "1h", "1d", "1wk", "1mo"}
    assert not any("rt.bar_current" in sql for sql in store.statements)


def test_compact_and_embedded_payloads_resolve_the_same_setup_references():
    snapshot = next(row for row in ticker_snapshots() if row.snapshot_key == "AAPL")
    legacy = dict(snapshot.payload, evidence=old_embedded_evidence(snapshot))
    legacy.pop("evidence_index")
    compact = ticker_repository._embedded_setup_refs(snapshot.payload, cohort_id=COHORT_ID)
    assert compact == ticker_repository._embedded_setup_refs(legacy, cohort_id=COHORT_ID)
