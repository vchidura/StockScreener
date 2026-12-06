"""r207 iso2 (O16) on a disposable database: the real C8 preparation executor (provider-free) with three configured
underlyings, one of which (SPY, not the allocation name) has no final daily history, so its HISTORY row keeps retrying
"required Options history is incomplete for SPY" after the allocation (GOOGL's CAPACITY_SHARDS) was computed with it.

r206 (REALTIME_V3_REFERENCE_SET_ASIDE=OFF): the session never activates. Unset (ON) with REALTIME_V3_OPEN_SET_ASIDE=ON:
past open + N min SPY is set aside for the day (its HISTORY row BLOCKED `MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:...`), the
allocation is recomputed without it, and GOOGL + QQQ activate."""
from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest

from realtime.advanced_options_automatic_preparation import PostgresAutomaticOptionsPreparationExecutor
from realtime.advanced_options_lifecycle import (
    reconcile_advanced_options_lifecycle_cursor,
    run_advanced_options_preparation_cycle,
)
from realtime.advanced_options_member_set_aside import OPEN_SET_ASIDE_SETTING, REALLOCATION_REASON
from realtime.advanced_options_session_state import PostgresContinuousSessionStateRepository
from realtime.advanced_options_v3_deployment import validate_advanced_options_v3_runtime_identity

from tests.realtime.test_advanced_options_session_state_v2_db import (
    _ProviderFreeSelectionSource,
    _add_desired_option_underlying,
    _provider,
    _provider_free_selection_capture,
    _seed_c8_equity_history,
    _seed_complete_c8_reference,
    _seed_session,
)
from tests.realtime.test_option_session_manifest import SESSION_DATE
from tests.realtime.test_option_slot_sets_v2_db import cursor
from tests.realtime.v2_database import disposable_v2_database, requires_v2_database


pytestmark = requires_v2_database
ALL = ("GOOGL", "QQQ", "SPY")
EXTRA = "GOOGL"   # sorts first: the allocation name
STUCK = "SPY"     # no final daily history: HISTORY retries after the allocation was computed with it
REFERENCE = "REALTIME_V3_REFERENCE_SET_ASIDE"


def _seed(pool):
    with cursor(pool) as database_cursor:
        seed = _seed_session(
            database_cursor, options_ready=False, canonical_equity=True, extra_equity_tickers=(EXTRA,),
        )
        _add_desired_option_underlying(database_cursor, EXTRA)
        _seed_c8_equity_history(database_cursor, seed, underlyings=tuple(name for name in ALL if name != STUCK))
        database_cursor.connection.commit()
    return seed


def _run(pool, seed, *, cycles, on_after_allocation=False):
    """`on_after_allocation`: the switch starts OFF and is unset (ON) once the allocation was computed with the stuck
    name (the live timing: HISTORY is seen stuck at open + N after the first name's CAPACITY_SHARDS ran)."""
    import os
    with cursor(pool) as database_cursor:
        checked_at = seed["authority_bundle"].session.prepared_at
        reconcile_advanced_options_lifecycle_cursor(
            database_cursor, target_session_date=SESSION_DATE, checked_at=checked_at,
        )
        database_cursor.connection.commit()
    provider = _provider(pool)
    source_state = {"interrupted": True, "reserved_before_io": False}
    captures = {ticker: _provider_free_selection_capture(seed, ticker) for ticker in ALL}
    executor = PostgresAutomaticOptionsPreparationExecutor(
        provider,
        api_key="provider-free",
        backend_image_id="sha256:" + "e" * 64,
        maximum_provider_requests_per_underlying=1,
        maximum_decoded_bytes_per_underlying=4096,
        clock=lambda: checked_at,
        selection_source_factory=lambda claim: _ProviderFreeSelectionSource(
            provider, captures[claim.ticker], source_state),
    )
    owner_id = uuid4()
    reference_seeded = False
    lifecycle = None
    allocations = []
    for attempt in range(cycles):
        cycle_at = checked_at + timedelta(minutes=attempt * 2)
        run_advanced_options_preparation_cycle(
            provider, executor, owner_id=owner_id, checked_at=cycle_at, clock=lambda: checked_at,
        )
        with cursor(pool) as database_cursor:
            if not reference_seeded:
                database_cursor.execute(
                    "SELECT count(*) FROM rt.advanced_options_preparation_work "
                    "WHERE stage='CATALOG_QUOTE' AND status='COMPLETE'"
                )
                if int(database_cursor.fetchone()[0]) == len(ALL):
                    snapshots = {
                        ticker: raw
                        for capture in captures.values()
                        for ticker, raw in capture.selected_snapshots.items()
                    }
                    # the stored opening reference of the names that activate (as P1-1's DB test seeds it)
                    kept = tuple(name for name in ALL if name != STUCK)
                    snapshots = {
                        ticker: raw for ticker, raw in snapshots.items() if raw["underlying_asset"]["ticker"] in kept
                    }
                    _seed_complete_c8_reference(database_cursor, seed, underlyings=kept, snapshots=snapshots)
                    reference_seeded = True
            database_cursor.execute(
                "SELECT evidence->'capture'->'configured_underlyings' FROM rt.advanced_options_preparation_work "
                "WHERE stage='CAPACITY_SHARDS' AND status='COMPLETE' AND evidence ? 'capture'"
            )
            allocations.extend(tuple(row[0]) for row in database_cursor.fetchall())
            if on_after_allocation and any(STUCK in row for row in allocations):
                os.environ.pop(REFERENCE, None)
            lifecycle = reconcile_advanced_options_lifecycle_cursor(
                database_cursor, target_session_date=SESSION_DATE, checked_at=cycle_at,
            )
            database_cursor.connection.commit()
        if lifecycle is not None and lifecycle.status == "ACTIVE":
            break
    return lifecycle, provider, allocations


def _rows(pool, ticker):
    with cursor(pool) as database_cursor:
        database_cursor.execute(
            "SELECT stage,status,coalesce(retry_reason,blocked_reason,terminal_reason,'') "
            "FROM rt.advanced_options_preparation_work WHERE ticker=%s ORDER BY stage_order",
            (ticker,),
        )
        return tuple(database_cursor.fetchall())


def test_off_waits_on_the_stuck_name_as_r206(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    monkeypatch.setenv(REFERENCE, "OFF")
    with disposable_v2_database(f"test_realtime_v2_iso2_o16_off_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        lifecycle, _provider_value, _allocations = _run(pool, seed, cycles=30)
        assert lifecycle.status != "ACTIVE" and STUCK in lifecycle.option_underlyings
        history = dict((stage, (status, reason)) for stage, status, reason in _rows(pool, STUCK))["HISTORY"]
        assert history[0] == "RETRY" and history[1] == f"required Options history is incomplete for {STUCK}"


def test_on_before_the_allocation_sets_the_stuck_name_aside_and_the_rest_activates(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    monkeypatch.delenv(REFERENCE, raising=False)
    with disposable_v2_database(f"test_realtime_v2_iso2_o16_pre_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        lifecycle, _provider_value, allocations = _run(pool, seed, cycles=60)
        assert lifecycle.status == "ACTIVE" and lifecycle.option_underlyings == ("GOOGL", "QQQ")
        assert allocations and all(list(row) == ["GOOGL", "QQQ"] for row in allocations)
        history = dict((stage, (status, reason)) for stage, status, reason in _rows(pool, STUCK))["HISTORY"]
        assert history[0] == "BLOCKED" and history[1].startswith("MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:RETRY:")


def test_on_after_the_allocation_sets_the_stuck_name_aside_reallocates_and_the_rest_activates(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    monkeypatch.setenv(REFERENCE, "OFF")  # unset by `_run` once the allocation holds the stuck name
    with disposable_v2_database(f"test_realtime_v2_iso2_o16_post_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        lifecycle, provider, allocations = _run(pool, seed, cycles=60, on_after_allocation=True)
        assert lifecycle.status == "ACTIVE" and lifecycle.option_underlyings == ("GOOGL", "QQQ")
        assert f"UNDERLYING_SET_ASIDE:{STUCK}" in lifecycle.reason_codes
        history = dict((stage, (status, reason)) for stage, status, reason in _rows(pool, STUCK))["HISTORY"]
        assert history[0] == "BLOCKED"
        assert history[1].startswith(
            f"MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:RETRY:required Options history is incomplete for {STUCK}")
        # the first allocation held the stuck name; the activation used one computed without it
        assert list(ALL) in [list(row) for row in allocations]
        assert ["GOOGL", "QQQ"] in [list(row) for row in allocations]
        state = PostgresContinuousSessionStateRepository(provider, session_date=SESSION_DATE)
        package = state.load_package()
        assert package["cohort"]["underlyings"] == ["GOOGL", "QQQ"]
        validate_advanced_options_v3_runtime_identity(package, state.load_bundle_document())
        with cursor(pool) as database_cursor:
            database_cursor.execute(
                "SELECT evidence->'capture'->'configured_underlyings' FROM rt.advanced_options_preparation_work "
                "WHERE stage='CAPACITY_SHARDS' AND ticker='GOOGL'"
            )
            assert list(database_cursor.fetchone()[0]) == ["GOOGL", "QQQ"]
            database_cursor.execute(
                "SELECT count(*) FROM rt.advanced_options_preparation_evidence_history "
                "WHERE stage='CAPACITY_SHARDS' AND intent_id=("
                "SELECT intent_id FROM rt.advanced_options_preparation_work "
                "WHERE stage='CAPACITY_SHARDS' AND ticker='GOOGL')"
            )
            assert int(database_cursor.fetchone()[0]) == 2  # computed twice: with and without the stuck name
        # a later pass keeps it aside (durable)
        with cursor(pool) as database_cursor:
            again = reconcile_advanced_options_lifecycle_cursor(
                database_cursor, target_session_date=SESSION_DATE,
                checked_at=seed["authority_bundle"].session.prepared_at + timedelta(hours=2),
            )
            database_cursor.connection.commit()
        assert again.status == "ACTIVE" and again.option_underlyings == ("GOOGL", "QQQ")
        assert REALLOCATION_REASON  # the reason the reset rows carried (checked in the unit test)
