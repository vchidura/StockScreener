"""P1-1 (a) on a disposable database: the real C8 preparation executor (provider-free) with one configured underlying
whose catalog answer has no usable contract (Nov 27 DELL: `NO_USABLE_CONTRACTS:DELL:rows=400:NON_POSITIVE_ASK=400`).

OFF: the name retries for ever and the session never activates (today). ON: past open + N min it is set aside for the
day (its CATALOG_QUOTE row BLOCKED `MEMBER_SET_ASIDE:...`), the session's list and package leave it out, the rest
activates; the activation row created on the set-aside name (the first name) still orders the work."""
from __future__ import annotations

from datetime import timedelta
from uuid import uuid4

import pytest

from realtime.advanced_options_automatic_preparation import PostgresAutomaticOptionsPreparationExecutor
from realtime.advanced_options_lifecycle import (
    reconcile_advanced_options_lifecycle_cursor,
    run_advanced_options_preparation_cycle,
)
from realtime.advanced_options_member_set_aside import OPEN_SET_ASIDE_SETTING
from realtime.advanced_options_p8_selection_source import P8SelectionNoUsableContracts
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
QUIET = "GOOGL"  # sorts first: the allocation name and the activation row's ticker move to the next name


class _NoUsableSource:
    def capture(self, **_scope):
        raise P8SelectionNoUsableContracts(QUIET, row_count=400, page_count=1, rejections={"NON_POSITIVE_ASK": 400})


def _run(pool, seed, *, cycles=12):
    with cursor(pool) as database_cursor:
        checked_at = seed["authority_bundle"].session.prepared_at
        reconcile_advanced_options_lifecycle_cursor(
            database_cursor, target_session_date=SESSION_DATE, checked_at=checked_at,
        )
        database_cursor.connection.commit()
    provider = _provider(pool)
    source_state = {"interrupted": True, "reserved_before_io": False}
    prepared = tuple(name for name in ALL if name != QUIET)
    captures = {ticker: _provider_free_selection_capture(seed, ticker) for ticker in prepared}
    executor = PostgresAutomaticOptionsPreparationExecutor(
        provider,
        api_key="provider-free",
        backend_image_id="sha256:" + "e" * 64,
        maximum_provider_requests_per_underlying=1,
        maximum_decoded_bytes_per_underlying=4096,
        clock=lambda: checked_at,
        selection_source_factory=lambda claim: (
            _NoUsableSource() if claim.ticker == QUIET
            else _ProviderFreeSelectionSource(provider, captures[claim.ticker], source_state)
        ),
    )
    owner_id = uuid4()
    reference_seeded = False
    lifecycle = None
    for attempt in range(cycles):
        cycle_at = checked_at + timedelta(minutes=attempt * 10)
        run_advanced_options_preparation_cycle(
            provider, executor, owner_id=owner_id, checked_at=cycle_at, clock=lambda: checked_at,
        )
        with cursor(pool) as database_cursor:
            if not reference_seeded:
                database_cursor.execute(
                    "SELECT count(*) FROM rt.advanced_options_preparation_work "
                    "WHERE stage='CATALOG_QUOTE' AND status='COMPLETE'"
                )
                if int(database_cursor.fetchone()[0]) == len(prepared):
                    snapshots = {
                        ticker: raw
                        for capture in captures.values()
                        for ticker, raw in capture.selected_snapshots.items()
                    }
                    _seed_complete_c8_reference(
                        database_cursor, seed, underlyings=prepared, snapshots=snapshots,
                    )
                    reference_seeded = True
            lifecycle = reconcile_advanced_options_lifecycle_cursor(
                database_cursor, target_session_date=SESSION_DATE, checked_at=cycle_at,
            )
            database_cursor.connection.commit()
        if lifecycle is not None and lifecycle.status == "ACTIVE":
            break
    return lifecycle, provider


def _seed(pool):
    with cursor(pool) as database_cursor:
        seed = _seed_session(
            database_cursor, options_ready=False, canonical_equity=True, extra_equity_tickers=(QUIET,),
        )
        _add_desired_option_underlying(database_cursor, QUIET)
        _seed_c8_equity_history(database_cursor, seed, underlyings=ALL)
        database_cursor.connection.commit()
    return seed


def _quiet_rows(pool):
    with cursor(pool) as database_cursor:
        database_cursor.execute(
            "SELECT stage,status,coalesce(retry_reason,blocked_reason,'') FROM rt.advanced_options_preparation_work "
            "WHERE ticker=%s ORDER BY stage_order",
            (QUIET,),
        )
        return tuple(database_cursor.fetchall())


@pytest.mark.parametrize("mode", (None, "RECORD"))
def test_off_and_record_wait_on_the_quiet_name_as_today(monkeypatch, mode):
    if mode is None:
        monkeypatch.delenv(OPEN_SET_ASIDE_SETTING, raising=False)
    else:
        monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, mode)
    with disposable_v2_database(f"test_realtime_v2_p11_off_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        lifecycle, _provider_value = _run(pool, seed, cycles=8)
        assert lifecycle.status != "ACTIVE"
        assert QUIET in lifecycle.option_underlyings
        catalog = _quiet_rows(pool)[0]
        # it keeps retrying (here until the fixture's 3-request share is used, then it waits on the budget: live the
        # share is 96 requests per name); nothing is set aside
        assert catalog[0] == "CATALOG_QUOTE" and catalog[1] == "RETRY"
        assert not catalog[2].startswith("MEMBER_SET_ASIDE")
        assert "UNDERLYING_SET_ASIDE:GOOGL" not in lifecycle.reason_codes


def test_on_sets_the_quiet_name_aside_and_the_rest_activates(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    with disposable_v2_database(f"test_realtime_v2_p11_on_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        lifecycle, provider = _run(pool, seed)
        assert lifecycle.status == "ACTIVE" and lifecycle.option_underlyings == ("QQQ", "SPY")
        assert f"UNDERLYING_SET_ASIDE:{QUIET}" in lifecycle.reason_codes
        rows = _quiet_rows(pool)
        assert rows[0][:2] == ("CATALOG_QUOTE", "BLOCKED")
        assert rows[0][2].startswith(f"MEMBER_SET_ASIDE:NO_USABLE_CONTRACTS:{QUIET}:")
        state = PostgresContinuousSessionStateRepository(provider, session_date=SESSION_DATE)
        package = state.load_package()
        assert package["cohort"]["underlyings"] == ["QQQ", "SPY"]
        validate_advanced_options_v3_runtime_identity(package, state.load_bundle_document())
        with cursor(pool) as database_cursor:
            database_cursor.execute("SELECT option_underlyings,status FROM rt.advanced_options_preparation_sessions")
            names, status = database_cursor.fetchone()
            assert list(names) == ["QQQ", "SPY"] and status == "ACTIVE"
            database_cursor.execute(
                "SELECT count(*) FROM rt.advanced_options_preparation_work WHERE status='RETRY'"
            )
            assert int(database_cursor.fetchone()[0]) == 0
        # a later pass keeps the name aside (durable; it never comes back into the session's list today)
        with cursor(pool) as database_cursor:
            again = reconcile_advanced_options_lifecycle_cursor(
                database_cursor, target_session_date=SESSION_DATE,
                checked_at=seed["authority_bundle"].session.prepared_at + timedelta(hours=2),
            )
            database_cursor.connection.commit()
        assert again.status == "ACTIVE" and again.option_underlyings == ("QQQ", "SPY")


def test_on_wakes_rows_waiting_on_a_completed_stage(monkeypatch):
    from realtime.advanced_options_member_set_aside import wake_dependents_cursor

    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    with disposable_v2_database(f"test_realtime_v2_p11_wake_{uuid4().hex[:8]}") as pool:
        seed = _seed(pool)
        checked_at = seed["authority_bundle"].session.prepared_at
        with cursor(pool) as database_cursor:
            reconcile_advanced_options_lifecycle_cursor(
                database_cursor, target_session_date=SESSION_DATE, checked_at=checked_at,
            )
            database_cursor.execute(
                "UPDATE rt.advanced_options_preparation_work SET status='RETRY',"
                "retry_reason='CATALOG_QUOTE evidence is unavailable',next_retry_at=%s "
                "WHERE stage='CAPACITY_SHARDS' AND ticker='QQQ' RETURNING revision_id::text",
                (checked_at + timedelta(seconds=256),),
            )
            revision_id = database_cursor.fetchone()[0]
            woken = wake_dependents_cursor(
                database_cursor, revision_id=revision_id, stage="CATALOG_QUOTE", completed_at=checked_at,
            )
            database_cursor.execute(
                "SELECT next_retry_at FROM rt.advanced_options_preparation_work "
                "WHERE stage='CAPACITY_SHARDS' AND ticker='QQQ'"
            )
            assert woken == 1 and database_cursor.fetchone()[0] == checked_at
            database_cursor.connection.rollback()
