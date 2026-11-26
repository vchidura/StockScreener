"""Nov 23 (user: Options underlyings 16 -> 25 from Nov 24): REALTIME_V3_BREADTH_SESSION_REQUEST_CEILING on the Options
scheduler. The G75 breadth scope's per-session request ceiling (12,000, ~7,650 used with 16 names) binds first at 25
names; the switch lets the live session raise it without a build. Unset = the scope exactly as before; the provider
account ceilings never change."""
from __future__ import annotations

import importlib
import json
from datetime import date, datetime, timezone
from uuid import uuid4

import pytest

from realtime import advanced_options_breadth as breadth
from realtime.acquisition_ledger import ProviderRequestLane, ProviderRequestReservation
from realtime.provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, ProviderBudgetExceeded,
    ProviderBudgetScope, reserve_coordinated_provider_request_cursor,
)

SWITCH = breadth.SESSION_REQUEST_CEILING_ENV
UTC = timezone.utc
SESSION = date(2026, 11, 24)
UNTIL = datetime(2026, 11, 24, 21, 15, tzinfo=UTC)


def _budget(environ):
    return breadth.breadth_budget(
        session_date=SESSION, authorization_reference="advanced-realtime-v3:test", authorized_until=UNTIL,
        environ=environ,
    )


def _scope_before():
    """`breadth_budget` as it was built before the switch (main 0612321), field for field."""
    return ProviderBudgetScope(
        account_alias="MASSIVE_ADVANCED",
        session_date=SESSION,
        authorization_reference="advanced-realtime-v3:test:BREADTH",
        provider_authorization_reference="advanced-realtime-v3:test",
        expected_cost="G75 option chain breadth snapshots at each Options window",
        request_ceiling=12_000,
        decoded_byte_ceiling=12_000 * (4_000_000 + 1),
        account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
        account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        lanes=frozenset({ProviderRequestLane.OPTIONS_CHAIN}),
        authorized_until=UNTIL,
    )


@pytest.mark.parametrize("environ", [{}, {SWITCH: ""}, {SWITCH: "   "}])
def test_unset_is_the_scope_as_before(environ, monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    assert breadth.session_request_ceiling(environ) == breadth.SESSION_REQUEST_CEILING == 12_000
    assert _budget(environ) == _scope_before()
    assert _budget(environ).sha256 == _scope_before().sha256
    # The default reads the process environment.
    assert breadth.breadth_budget(
        session_date=SESSION, authorization_reference="advanced-realtime-v3:test", authorized_until=UNTIL,
    ).sha256 == _scope_before().sha256


@pytest.mark.parametrize(("raw", "ceiling"), [("18000", 18_000), (" 18000 ", 18_000), ("1000", 1_000),
                                              ("32000", 32_000), ("500000", 500_000), ("12000", 12_000)])
def test_a_whole_number_in_range_sets_the_scope_only(raw, ceiling):
    scope = _budget({SWITCH: raw})
    assert scope.request_ceiling == ceiling
    assert scope.decoded_byte_ceiling == ceiling * breadth.ACCOUNTED_RESPONSE_BYTE_CEILING
    # The account ceilings never change.
    assert scope.account_request_ceiling == MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING == 1_000_000  # Nov 26: was 64,000
    assert scope.account_decoded_byte_ceiling == MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING
    before = _scope_before()
    for name in ("account_alias", "session_date", "authorization_reference", "provider_authorization_reference",
                 "expected_cost", "lanes", "authorized_until", "policy_version"):
        assert getattr(scope, name) == getattr(before, name)
    # The scope's identity includes its ceiling: another value is another scope count (set it before the first window).
    assert (scope.sha256 == before.sha256) == (ceiling == 12_000)


@pytest.mark.parametrize("raw", ["999", "0", "500001", "1000000", "-1", "18,000", "18_000", "18000.0", "1.8e4", "abc",
                                 "ON", "١٨٠٠٠"])
def test_anything_else_refuses(raw):
    with pytest.raises(ValueError, match=SWITCH):
        breadth.session_request_ceiling({SWITCH: raw})
    with pytest.raises(ValueError, match=SWITCH):
        breadth.announce_session_request_ceiling({SWITCH: raw})


def test_setting_line_only_when_the_key_is_set(capsys):
    assert breadth.announce_session_request_ceiling({}) == 12_000
    assert breadth.announce_session_request_ceiling({SWITCH: " "}) == 12_000
    assert capsys.readouterr().err == ""
    assert breadth.announce_session_request_ceiling({SWITCH: "18000"}) == 18_000
    lines = capsys.readouterr().err.strip().splitlines()
    assert len(lines) == 1 and lines[0].startswith(breadth.SESSION_REQUEST_CEILING_SETTING_EVENT + " ")
    assert json.loads(lines[0].split(" ", 1)[1]) == {
        "setting": SWITCH, "request_ceiling": 18_000, "default": 12_000,
        "decoded_byte_ceiling": 18_000 * 4_000_001, "account_request_ceiling": 1_000_000,
    }


class _Inserted(Exception):
    pass


class _LedgerCursor:
    """The reservation's statements against a ledger holding `scope_requests` of this scope and `account_requests` of
    the account for the session; the INSERT (both ceilings passed) raises `_Inserted`."""

    def __init__(self, scope, scope_requests, account_requests):
        self.scope = scope
        self.counts = {"scope": scope_requests, "account": account_requests}
        self.row = None

    def execute(self, sql, params=None):
        bytes_each = breadth.ACCOUNTED_RESPONSE_BYTE_CEILING
        if sql.startswith("INSERT INTO rt.provider_request_ledger"):
            raise _Inserted
        if "pg_advisory_xact_lock" in sql or sql.startswith("SELECT state"):
            self.row = None
            return
        key = "scope" if "budget_scope_sha256=%s" in sql else "account"
        count = self.counts[key]
        self.row = (
            count, count * bytes_each, 0, count, 0, 0,
            MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING, MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
            MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING, MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
        )

    def fetchone(self):
        return self.row


def _reserve(scope, scope_requests, account_requests):
    # Each call models a separate ledger state: forget the per-process running count (Nov 26) so it is read.
    from realtime.provider_budget import reset_provider_budget_counts

    reset_provider_budget_counts()
    reservation = ProviderRequestReservation(
        request_id=uuid4(), account_alias="MASSIVE_ADVANCED", lane=ProviderRequestLane.OPTIONS_CHAIN,
        endpoint_class=breadth.ENDPOINT_CLASS, request_sha256="0" * 64, reserved_at=UNTIL, cohort_id=uuid4(),
    )
    return reserve_coordinated_provider_request_cursor(
        _LedgerCursor(scope, scope_requests, account_requests), scope, reservation,
        reserved_response_bytes=breadth.ACCOUNTED_RESPONSE_BYTE_CEILING, account_wide=True,
    )


def test_the_raised_ceiling_admits_past_12000_and_the_account_ceiling_still_binds():
    default, raised = _budget({}), _budget({SWITCH: "18000"})
    with pytest.raises(ProviderBudgetExceeded, match="scope request ceiling"):
        _reserve(default, 12_000, 13_000)
    with pytest.raises(_Inserted):
        _reserve(raised, 12_000, 13_000)
    with pytest.raises(ProviderBudgetExceeded, match="scope request ceiling"):
        _reserve(raised, 18_000, 19_000)
    with pytest.raises(ProviderBudgetExceeded, match="account request ceiling"):
        _reserve(raised, 12_000, 1_000_000)


def test_the_scheduler_refuses_to_start_on_an_invalid_value_and_logs_a_set_value(monkeypatch, capsys):
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(SWITCH, "500001")
    with pytest.raises(ValueError, match=SWITCH):
        script.parse_args(argv)
    for good in ("", "18000"):
        monkeypatch.setenv(SWITCH, good)
        assert script.parse_args(argv).continuous

    from tests.realtime import test_crash_to_wait as harness

    monkeypatch.delenv(SWITCH, raising=False)
    run_argv, _pool = harness._scheduler_harness(monkeypatch, [{"status": "BOUND"}])
    assert script.main(run_argv) == 0
    assert breadth.SESSION_REQUEST_CEILING_SETTING_EVENT not in capsys.readouterr().err
    monkeypatch.setenv(SWITCH, "18000")
    run_argv, _pool = harness._scheduler_harness(monkeypatch, [{"status": "BOUND"}])
    assert script.main(run_argv) == 0
    err = [line for line in capsys.readouterr().err.splitlines()
           if line.startswith(breadth.SESSION_REQUEST_CEILING_SETTING_EVENT)]
    assert len(err) == 1 and json.loads(err[0].split(" ", 1)[1])["request_ceiling"] == 18_000
