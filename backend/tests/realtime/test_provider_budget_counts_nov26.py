"""Nov 26 2026: provider budget running counts (REALTIME_V2_PROVIDER_BUDGET_COUNT_MODE) and the REST trade pass's
first-page cap setting (REALTIME_V3_OPTIONS_REST_TRADES_FIRST_PAGE_CAP).

Nov 25: every reservation counted the whole session ledger twice under the account-wide advisory lock (~185 ms per
count on 43,000 rows by the close); the REST trade pass's six workers queued on it and its passes grew from ~7 s to
~31 s. CACHED counts once per process and re-counts every 250 reservations, every 30 s, and near a ceiling.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pytest

from realtime import options_rest_trades as rest
from realtime import provider_budget as budget
from realtime.acquisition_ledger import ProviderRequestLane, ProviderRequestReservation
from realtime.provider_budget import (
    PROVIDER_BUDGET_COUNT_MODE_SETTING,
    ProviderBudgetExceeded,
    provider_budget_count_mode,
    reserve_coordinated_provider_request_cursor,
)

UTC = timezone.utc
SESSION = date(2026, 11, 30)
NOW = datetime(2026, 11, 30, 16, tzinfo=UTC)


class _Ledger:
    """Answers the reservation's statements for a ledger holding `scope` / `account` reservations of the session."""

    def __init__(self, scope_requests=0, account_requests=0):
        self.counts = {"scope": scope_requests, "account": account_requests}
        self.count_queries = 0
        self.row = None

    def execute(self, sql, params=None):
        if "pg_advisory_xact_lock" in sql or sql.startswith("SELECT state"):
            self.row = None
            return
        key = "scope" if "budget_scope_sha256=%s" in sql else "account"
        self.count_queries += 1
        n = self.counts[key]
        self.row = (n, n * rest.ACCOUNTED_RESPONSE_BYTE_CEILING, 0, n, 0, 0,
                    budget.MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, budget.MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
                    budget.MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
                    budget.MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING)

    def fetchone(self):
        return self.row


@pytest.fixture
def inserted(monkeypatch):
    """The ledger INSERT itself is not under test: record it, and keep the fake ledger's counts in step."""
    calls = []
    monkeypatch.setattr(budget, "reserve_provider_request_cursor", lambda cursor, reservation: calls.append(reservation))
    return calls


def _scope(environ=None):
    return rest.rest_trades_budget(session_date=SESSION, authorization_reference="AUTH",
                                   authorized_until=NOW + timedelta(hours=6), environ=environ or {})


def _reserve(ledger, scope):
    reservation = ProviderRequestReservation(
        request_id=uuid4(), account_alias="MASSIVE_ADVANCED", lane=ProviderRequestLane.OPTIONS_ALIGNMENT,
        endpoint_class=rest.ENDPOINT_CLASS, request_sha256="0" * 64, reserved_at=NOW, cohort_id=uuid4(),
    )
    admission = reserve_coordinated_provider_request_cursor(
        ledger, scope, reservation, reserved_response_bytes=rest.ACCOUNTED_RESPONSE_BYTE_CEILING, account_wide=True)
    ledger.counts["scope"] += 1
    ledger.counts["account"] += 1
    return admission


@pytest.mark.parametrize(("raw", "mode"), ((None, "CACHED"), ("", "CACHED"), (" exact ", "EXACT"), ("Cached", "CACHED")))
def test_mode_values(raw, mode):
    assert provider_budget_count_mode({} if raw is None else {PROVIDER_BUDGET_COUNT_MODE_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("ON", "OFF", "1", "FAST"))
def test_mode_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=PROVIDER_BUDGET_COUNT_MODE_SETTING):
        provider_budget_count_mode({PROVIDER_BUDGET_COUNT_MODE_SETTING: raw})


def test_exact_counts_every_reservation(monkeypatch, inserted):
    monkeypatch.setenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, "EXACT")
    ledger, scope = _Ledger(40_000, 43_000), _scope()
    for _ in range(10):
        _reserve(ledger, scope)
    assert ledger.count_queries == 20 and len(inserted) == 10


def test_cached_counts_once_then_every_250_reservations(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    ledger, scope = _Ledger(10_000, 20_000), _scope()
    for _ in range(250):
        _reserve(ledger, scope)
    assert ledger.count_queries == 2                    # scope + account, once
    admission = _reserve(ledger, scope)                 # the 251st re-counts exactly
    assert ledger.count_queries == 4
    assert admission.status.requests_reserved == 20_000 + 250 + 1   # the account's own count, exact again
    assert len(inserted) == 251


def test_cached_status_follows_its_own_reservations(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    ledger, scope = _Ledger(100, 200), _scope()
    statuses = [_reserve(ledger, scope).status.requests_reserved for _ in range(5)]
    assert statuses == [201, 202, 203, 204, 205] and ledger.count_queries == 2


def test_cached_recounts_after_30_seconds(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    clock = [1_000.0]
    monkeypatch.setattr(budget.time, "monotonic", lambda: clock[0])
    ledger, scope = _Ledger(0, 0), _scope()
    _reserve(ledger, scope)
    _reserve(ledger, scope)
    assert ledger.count_queries == 2
    clock[0] += 30.0
    _reserve(ledger, scope)
    assert ledger.count_queries == 4


def test_near_a_ceiling_every_reservation_is_exact_and_exhaustion_still_refuses(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    scope = _scope({rest.SESSION_REQUEST_CEILING_ENV: "1000"})          # lane ceiling 1,000: margin 500
    ledger = _Ledger(600, 600)
    _reserve(ledger, scope)
    _reserve(ledger, scope)
    # the lane (601 + 1 + 500 >= 1,000) is counted exactly each time; the account (margin 20,000) stays cached
    assert ledger.count_queries == 3
    ledger.counts["scope"] = 1_000
    with pytest.raises(ProviderBudgetExceeded, match="scope request ceiling"):
        _reserve(ledger, scope)


def test_other_processes_reservations_are_seen_at_the_next_recount(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    clock = [5_000.0]
    monkeypatch.setattr(budget.time, "monotonic", lambda: clock[0])
    ledger, scope = _Ledger(0, 0), _scope()
    _reserve(ledger, scope)
    ledger.counts["account"] += 7_000                                  # another role reserved 7,000 meanwhile
    assert _reserve(ledger, scope).status.requests_reserved == 2       # not seen yet (cached)
    clock[0] += 31
    assert _reserve(ledger, scope).status.requests_reserved == 7_003   # seen at the 30 s re-count


def test_reset_forgets_the_running_counts(monkeypatch, inserted):
    monkeypatch.delenv(PROVIDER_BUDGET_COUNT_MODE_SETTING, raising=False)
    ledger, scope = _Ledger(0, 0), _scope()
    _reserve(ledger, scope)
    budget.reset_provider_budget_counts()
    _reserve(ledger, scope)
    assert ledger.count_queries == 4


# --- the REST trade pass's first-page cap setting ---------------------------------------------------------------------


def test_first_page_cap_unset_is_the_policy_byte_for_byte():
    policy, sha = rest.pass_policy({})
    assert policy is rest.POLICY and sha == rest.POLICY_SHA256
    assert rest.first_page_cap({rest.FIRST_PAGE_CAP_ENV: " "}) is None


def test_first_page_cap_set_changes_both_caps_and_the_policy_identity():
    policy, sha = rest.pass_policy({rest.FIRST_PAGE_CAP_ENV: "600"})
    assert policy["max_first_page_requests"] == 600 and policy["max_requests_per_window"] == 660   # reserve 60 kept
    assert policy["fetch_seconds"] == 40 and policy["pass_seconds"] == 60                         # time limits unchanged
    assert sha != rest.POLICY_SHA256 and rest.POLICY["max_first_page_requests"] == 340            # pinned policy intact


@pytest.mark.parametrize("raw", ("49", "2001", "600.0", "6e2", "-1", "abc"))
def test_first_page_cap_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=rest.FIRST_PAGE_CAP_ENV):
        rest.first_page_cap({rest.FIRST_PAGE_CAP_ENV: raw})


def test_the_scheduler_refuses_an_invalid_cap_at_start(monkeypatch):
    import importlib

    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(rest.FIRST_PAGE_CAP_ENV, "9999")
    with pytest.raises(ValueError, match=rest.FIRST_PAGE_CAP_ENV):
        script.parse_args(argv)
    monkeypatch.setenv(rest.FIRST_PAGE_CAP_ENV, "600")
    assert script.parse_args(argv).continuous


def test_the_recorder_uses_the_effective_policy(monkeypatch):
    monkeypatch.setenv(rest.FIRST_PAGE_CAP_ENV, "600")
    lines = []
    recorder = rest.RestTradesRecorder("RECORD", emit=lambda event, doc: lines.append((event, doc)))
    recorder.start()
    ((event, doc),) = lines
    assert event == rest.REST_TRADES_SETTING_EVENT
    assert doc["policy"]["max_first_page_requests"] == 600 and doc["policy_sha256"] == rest.pass_policy()[1]
