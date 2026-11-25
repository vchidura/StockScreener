"""Nov 24 incident: the Options ingress and an extended attempt ceiling.

The operator extended the acquisition's attempts (R100c) and it connected as attempt 13 under a binding ceiling of 12.
The ingress wrote its stream row with the binding's ceiling, and the row's CHECK (connection_attempt <=
connection_ceiling) is evaluated on the proposed INSERT tuple even when the row exists, so the ingress crash-looped.
The ceiling written is now never below the attempt reached; while attempts stay within the binding's ceiling the
statement's parameters are what they were."""
import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles
from realtime.advanced_options_resident_barrier import ResidentCompletionDivergence
from realtime.advanced_options_service import AdvancedOptionsProcessKind
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5

NOW = datetime(2026, 11, 24, 15, 0, tzinfo=timezone.utc)


class _Cursor:
    def __init__(self):
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, params))


def _acquisition(ceiling=12):
    return SimpleNamespace(
        stream_session_id=UUID(int=1), owner_id=UUID(int=2), connection_attempt_ceiling=ceiling,
        decoded_byte_ceiling=8_589_934_592,
        authority=SimpleNamespace(journal_generation=UUID(int=3), authorization_reference="auth-ref",
                                  provider_budget_sha256="b" * 64))


def _record(attempts, ceiling=12):
    cursor = _Cursor()
    roles._record_v3_stream_session_cursor(
        cursor, _acquisition(ceiling), manifest_id=UUID(int=4), owner_epoch=7, started_at=NOW, subscribed_at=NOW,
        observed_at=NOW, ended_at=None, connection_attempts=attempts, decoded_messages=100, decoded_bytes=2000,
        raw_offset=90, event_offset=180, event_time_watermark=NOW)
    (sql, params), = cursor.calls
    return sql, params


# in the INSERT's column order: ...,connection_attempt (12),connection_ceiling (13),decoded_byte_ceiling (14),...
ATTEMPT, CEILING = 12, 13


def test_todays_case_attempt_13_under_a_binding_ceiling_of_12_satisfies_the_row_check():
    sql, params = _record(13)
    assert (params[ATTEMPT], params[CEILING]) == (13, 13)          # attempt <= ceiling on the proposed tuple
    assert _record(24)[1][CEILING] == 24 and _record(13, ceiling=24)[1][CEILING] == 24
    # and a stored ceiling is raised, never lowered, when the row already exists
    assert "connection_ceiling=GREATEST(rt.stream_sessions.connection_ceiling,EXCLUDED.connection_ceiling)" in sql


@pytest.mark.parametrize("attempts", [0, 1, 5, 11, 12])
def test_within_the_binding_ceiling_the_parameters_are_what_they_were(attempts):
    _sql, params = _record(attempts)
    acquisition = _acquisition()
    assert params == (                                   # the tuple the r158h / r170 code built
        str(acquisition.stream_session_id), str(UUID(int=4)), str(acquisition.owner_id), 7, NOW, NOW, None, "LIVE",
        str(acquisition.authority.journal_generation), roles.NORMALIZER_VERSION, "auth-ref", "b" * 64,
        max(1, attempts), 12, acquisition.decoded_byte_ceiling, 100, 2000, 90, 90, 180, NOW, NOW,
    )


def test_the_statement_differs_from_before_only_by_the_ceiling_clause():
    sql, _params = _record(1)
    clause = "connection_ceiling=GREATEST(rt.stream_sessions.connection_ceiling,EXCLUDED.connection_ceiling),"
    assert sql.count(clause) == 1
    before = sql.replace(clause, "")
    assert "connection_attempt=EXCLUDED.connection_attempt,received_frame_count=EXCLUDED.received_frame_count" in before
    assert before.count("connection_ceiling") == 1                 # only the INSERT column list


# ---- a failure that cannot be recorded must not hide the role's real error

def _failure(monkeypatch, raise_divergence):
    recorded = []

    class Provider:
        @contextmanager
        def transaction(self, *_args, **_kwargs):
            yield SimpleNamespace(cursor=object())

    def record(_cursor, completion):
        recorded.append(completion)
        if raise_divergence:
            raise ResidentCompletionDivergence("INGRESS resident completion replay diverged")

    monkeypatch.setattr(roles, "_lease", lambda *_a, **_k: (UUID(int=9), 3))
    monkeypatch.setattr(roles, "record_resident_completion_cursor", record)
    binding = SimpleNamespace(window_id=UUID(int=5), enrollment=SimpleNamespace(control_plane=SimpleNamespace(
        cohort_id=UUID(int=6), source_flow=SimpleNamespace(journal_generation=UUID(int=3)))))
    roles._record_v3_resident_failure(
        Provider(), binding, bundle={"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}},
        kind=AdvancedOptionsProcessKind.INGRESS, error=RuntimeError("the real cause"))
    return recorded


def test_a_failure_is_recorded_as_before(monkeypatch, caplog):
    (completion,) = _failure(monkeypatch, raise_divergence=False)
    assert completion.reason_codes == ("ROLE_EXCEPTION:RuntimeError",) and "not_recorded" not in caplog.text


def test_a_window_that_already_has_a_completion_no_longer_replaces_the_role_error(monkeypatch, caplog):
    caplog.set_level(logging.ERROR)
    assert len(_failure(monkeypatch, raise_divergence=True)) == 1            # no exception out of the recorder
    assert "advanced_options_resident_failure_not_recorded kind=INGRESS" in caplog.text
    assert "role_error=RuntimeError: the real cause" in caplog.text
