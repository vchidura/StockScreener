"""r204 B (Dec 2): REALTIME_V2_MANIFEST_CHAIN_DIGEST - a chained manifest carries its history scope chain as a digest
(depth, head scope, sha256) instead of the list of every scope; readers accept both forms and resolve the chain from the
database; the identity input (canonical_sha256 of the list) is the same value.

Replay (Dec 1 copy, read-only, app role): all 815 distinct identity inputs of the 32,066 stored chained manifests of
rt.portal_snapshot_hot / _kept (workspaces, fast parts, summaries, Pattern Watch, Stock Alerts, Dashboard, strategies)
validate to the same identity in both forms; a workspace manifest is 10,722 -> 6,139 bytes as stored."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

from realtime.contracts import canonical_sha256
from realtime.equity_bar_adapter import MAXIMUM_HISTORY_BINDING_DEPTH
from realtime.equity_history import (
    HISTORY_SCOPE_CHAIN_DIGEST_VERSION,
    EquityHistoryIdentityError,
    EquityHistoryScope,
    history_scope_chain_digest,
    validate_equity_history_scope_chain_cursor,
    validate_equity_history_scope_digest_cursor,
)
from realtime.preflight import ProviderTier
from realtime.reference_continuity import (
    MANIFEST_CHAIN_DIGEST_SWITCH,
    manifest_chain_digest,
    source_manifest_continuity_fields,
    source_manifest_identity,
    source_manifest_identity_cursor,
)

UTC = timezone.utc
CUTOFF = datetime(2026, 12, 1, 21, 0, tzinfo=UTC)
TARGET = UUID(int=89)
ON = {MANIFEST_CHAIN_DIGEST_SWITCH: "ON"}
SCOPES = tuple(
    EquityHistoryScope(UUID(int=90 + index), ProviderTier.MASSIVE_ADVANCED if index else ProviderTier.MASSIVE_DEVELOPER,
                       CUTOFF - timedelta(days=1 + index), canonical_sha256(("binding", index)))
    for index in range(4)
)
CHAIN = [scope.payload() for scope in SCOPES]


class HistoryCursor:
    """rt.cohort_history_bindings as `_history_binding_scope_cursor` reads it: one row per walked cohort."""

    def __init__(self, scopes=SCOPES, *, extra=None, created_at=CUTOFF - timedelta(days=1), source_manifest_drift=False):
        rows = [dict(source_cohort_id=scope.cohort_id, source_provider_tier=scope.provider_tier.value,
                     history_before=scope.history_before, source_manifest_sha256="1" * 64, binding_sha256=scope.binding_sha256,
                     binding_created_at=created_at,
                     actual_source_manifest_sha256="2" * 64 if source_manifest_drift else "1" * 64) for scope in scopes]
        rows.append(extra or dict(source_cohort_id=None, binding_created_at=None))
        self.rows, self.statements = rows, []

    def execute(self, statement, parameters=()):
        self.statements.append((statement, parameters))

    def fetchone(self):
        return self.rows.pop(0)


def chained_inputs(scopes=SCOPES):
    return SimpleNamespace(identity_continuity_sha256=None, recorded_by=CUTOFF, history_scopes=scopes)


@pytest.mark.parametrize("raw,expected", [(None, False), ("", False), ("off", False), (" ON ", True)])
def test_the_switch_reads_off_and_on(raw, expected):
    assert manifest_chain_digest({} if raw is None else {MANIFEST_CHAIN_DIGEST_SWITCH: raw}) is expected


def test_any_other_switch_value_raises():
    with pytest.raises(ValueError, match="must be OFF or ON"):
        manifest_chain_digest({MANIFEST_CHAIN_DIGEST_SWITCH: "RECORD"})


def test_off_writes_the_list_exactly_as_before():
    fields = source_manifest_continuity_fields(chained_inputs(), environ={})
    assert fields == {"identity_continuity_sha256": None, "known_by": None, "history_scope_chain": CHAIN} or \
        fields == {"history_scope_chain": CHAIN}


def test_on_writes_depth_head_and_the_list_digest():
    digest = source_manifest_continuity_fields(chained_inputs(), environ=ON)["history_scope_chain"]
    assert digest == {"version": HISTORY_SCOPE_CHAIN_DIGEST_VERSION, "depth": 4, "head": CHAIN[0],
                      "sha256": canonical_sha256(CHAIN)}
    assert digest == history_scope_chain_digest(CHAIN)


def test_a_single_binding_carries_no_chain_in_either_form():
    for environ in ({}, ON):
        assert "history_scope_chain" not in source_manifest_continuity_fields(chained_inputs(SCOPES[:1]), environ=environ)


def test_a_chain_the_digest_cannot_carry_exactly_keeps_the_list():
    eastern = timezone(timedelta(hours=-5))
    scopes = (SCOPES[0], replace(SCOPES[1], history_before=SCOPES[1].history_before.astimezone(eastern)))
    fields = source_manifest_continuity_fields(chained_inputs(scopes), environ=ON)
    assert fields["history_scope_chain"] == [scope.payload() for scope in scopes]
    with pytest.raises(ValueError):
        history_scope_chain_digest([scope.payload() for scope in scopes])
    with pytest.raises(ValueError):
        history_scope_chain_digest(CHAIN[:1])
    with pytest.raises(ValueError):
        history_scope_chain_digest([CHAIN[0]] * (MAXIMUM_HISTORY_BINDING_DEPTH + 1))


def test_the_digest_reader_walks_the_same_statements_as_the_list_reader():
    listed, digested = HistoryCursor(), HistoryCursor()
    assert validate_equity_history_scope_chain_cursor(listed, cohort_id=TARGET, checked_at=CUTOFF,
                                                      expected_chain=CHAIN) == SCOPES
    assert validate_equity_history_scope_digest_cursor(digested, cohort_id=TARGET, checked_at=CUTOFF,
                                                       expected_digest=history_scope_chain_digest(CHAIN)) == SCOPES
    assert digested.statements == listed.statements
    assert all("capability_profiles" not in statement for statement, _ in digested.statements)


def test_a_reader_session_in_another_time_zone_hashes_the_same_text():
    eastern = timezone(timedelta(hours=-5))
    shifted = tuple(replace(scope, history_before=scope.history_before.astimezone(eastern)) for scope in SCOPES)
    assert validate_equity_history_scope_digest_cursor(HistoryCursor(shifted), cohort_id=TARGET, checked_at=CUTOFF,
                                                       expected_digest=history_scope_chain_digest(CHAIN)) == SCOPES


@pytest.mark.parametrize("change,message", [
    (dict(sha256="0" * 64), "scope chain changed"),
    (dict(head=SCOPES[1].payload()), "scope chain changed"),
    (dict(depth=5), "scope chain is incomplete"),
    (dict(depth=3), "scope chain is truncated"),
])
def test_the_digest_reader_rejects_a_chain_that_differs(change, message):
    expected = dict(history_scope_chain_digest(CHAIN), **change)
    with pytest.raises(EquityHistoryIdentityError, match=message):
        validate_equity_history_scope_digest_cursor(HistoryCursor(), cohort_id=TARGET, checked_at=CUTOFF,
                                                    expected_digest=expected)


def test_the_digest_reader_rejects_source_drift_and_late_bindings():
    with pytest.raises(EquityHistoryIdentityError, match="source identity diverged"):
        validate_equity_history_scope_digest_cursor(HistoryCursor(source_manifest_drift=True), cohort_id=TARGET,
                                                    checked_at=CUTOFF, expected_digest=history_scope_chain_digest(CHAIN))
    with pytest.raises(EquityHistoryIdentityError, match="incomplete"):
        validate_equity_history_scope_digest_cursor(HistoryCursor(created_at=CUTOFF + timedelta(seconds=1)),
                                                    cohort_id=TARGET, checked_at=CUTOFF,
                                                    expected_digest=history_scope_chain_digest(CHAIN))


@pytest.mark.parametrize("change", [
    dict(version="history_scope_chain_digest_v0"), dict(depth=1), dict(depth=MAXIMUM_HISTORY_BINDING_DEPTH + 1),
    dict(depth="4"), dict(sha256="A" * 64), dict(sha256="0" * 63), dict(head="x"), dict(extra=1),
])
def test_a_malformed_digest_is_refused_before_any_read(change):
    cursor = HistoryCursor()
    with pytest.raises(ValueError):
        validate_equity_history_scope_digest_cursor(cursor, cohort_id=TARGET, checked_at=CUTOFF,
                                                    expected_digest=dict(history_scope_chain_digest(CHAIN), **change))
    assert cursor.statements == []


def identity(manifest_chain, cursor=None, *, binding=SCOPES[0].binding_sha256):
    return source_manifest_identity_cursor(
        cursor or HistoryCursor(),
        {"cohort_id": str(TARGET), "known_by": None, "identity_continuity_sha256": None,
         "history_scope_chain": manifest_chain},
        manifest_id=None, cohort_manifest_sha256="d" * 64, history_binding_sha256=binding, cutoff=CUTOFF,
    )


def test_both_forms_give_the_identity_the_writer_bound():
    expected = source_manifest_identity(cohort_manifest_sha256="d" * 64, history_binding_sha256=canonical_sha256(CHAIN))
    assert identity(CHAIN) == identity(history_scope_chain_digest(CHAIN)) == (expected, None)


def test_the_digest_form_still_requires_the_cohort_binding():
    with pytest.raises(ValueError, match="publication history scope chain changed"):
        identity(history_scope_chain_digest(CHAIN), binding="f" * 64)


def test_the_digest_is_checked_at_known_by_or_the_cutoff(monkeypatch):
    seen = []

    def validate(_cursor, *, cohort_id, checked_at, expected_digest):
        seen.append(checked_at)
        return SCOPES

    monkeypatch.setattr("realtime.equity_history.validate_equity_history_scope_digest_cursor", validate)
    identity(history_scope_chain_digest(CHAIN))
    assert seen == [CUTOFF]


def test_the_batch_identity_memo_keys_the_digest_form(monkeypatch):
    from realtime import ticker_batch_reads

    calls = []

    def resolve(_cursor, manifest, **kwargs):
        calls.append(manifest["history_scope_chain"])
        return "x", None

    monkeypatch.setattr(ticker_batch_reads, "source_manifest_identity_cursor", resolve)
    memo = ticker_batch_reads._ManifestIdentity()
    digest = history_scope_chain_digest(CHAIN)
    arguments = dict(manifest_id=None, cohort_manifest_sha256="d" * 64, history_binding_sha256="e" * 64, cutoff=CUTOFF)

    class Cursor:
        def execute(self, *args):
            pass

    for chain in (digest, dict(digest), CHAIN, dict(digest, depth=5)):
        memo(Cursor(), {"cohort_id": str(TARGET), "history_scope_chain": chain, "identity_continuity_sha256": None,
                        "known_by": None}, **arguments)
    assert calls == [digest, CHAIN, dict(digest, depth=5)]


def test_producers_write_the_digest_and_keep_the_identity(monkeypatch):
    """Every chained producer (screening generation, workspace, summary, Pattern Watch, Dashboard, Stock Alerts) writes the
    digest form ON and binds the same identity (`source_manifest_sha256`). A workspace, Dashboard or Stock Alerts
    manifest differs from OFF only in that key (and the id of the screening generation it names); the screening
    generation's digest (`generation`, which hashes its manifest) and the ids derived from the workspaces (summary /
    Pattern Watch workspace sets) follow the new form."""
    from realtime.dashboard_projection import produce_realtime_dashboard
    from realtime.stock_alert_projection import produce_realtime_stock_alerts
    from realtime.ticker_projection import (
        produce_realtime_pattern_watch_publication,
        produce_realtime_ticker_workspace_summary,
        project_realtime_ticker_workspace,
    )
    from tests.realtime.test_dashboard_vertical_slice import dashboard_fixture
    from tests.realtime.test_reference_continuity import _with_chained_history
    from tests.realtime.test_stock_alert_vertical_slice import timely_fixture
    from tests.realtime.test_ticker_vertical_slice import ticker_fixture

    def produce():
        inputs, chain = _with_chained_history(ticker_fixture(("AAPL", "MSFT")))
        ticker = project_realtime_ticker_workspace(inputs)
        return chain, ticker.screening_generation, (
            *ticker.snapshots,
            produce_realtime_dashboard(_with_chained_history(dashboard_fixture())[0]),
            produce_realtime_stock_alerts(_with_chained_history(timely_fixture())[0]),
        ), (
            produce_realtime_ticker_workspace_summary(inputs, ticker.snapshots, ticker.summary_charts),
            produce_realtime_pattern_watch_publication(inputs, ticker.snapshots),
        )

    def strip(manifest):
        # A Dashboard / Stock Alerts manifest names the screening generation it read, whose id hashes its manifest.
        return {key: value for key, value in manifest.items() if key not in ("history_scope_chain", "screening_generation")}

    monkeypatch.delenv(MANIFEST_CHAIN_DIGEST_SWITCH, raising=False)
    chain, generation_off, same_off, derived_off = produce()
    monkeypatch.setenv(MANIFEST_CHAIN_DIGEST_SWITCH, "ON")
    _chain, generation_on, same_on, derived_on = produce()
    digest = history_scope_chain_digest(chain)
    assert generation_off.manifest["history_scope_chain"] == chain
    assert generation_on.manifest["history_scope_chain"] == digest
    assert len(same_off) == len(same_on) == 4 and len(derived_off) == len(derived_on) == 2
    for before, after in zip((*same_off, *derived_off), (*same_on, *derived_on)):
        assert before.source_manifest["history_scope_chain"] == chain
        assert after.source_manifest["history_scope_chain"] == digest
        assert before.source_manifest["source_manifest_sha256"] == after.source_manifest["source_manifest_sha256"]
    for before, after in zip(same_off, same_on):
        assert strip(before.source_manifest) == strip(after.source_manifest)


def test_the_ticker_reader_hands_the_stored_digest_form_to_the_identity_check(monkeypatch):
    """The reader selects `source_manifest->'history_scope_chain'` (no SQL change): a page that stores the digest form
    reaches the identity check with it, through the per-ticker read, and the page answers."""
    from fastapi.testclient import TestClient

    import realtime.ticker_repository as ticker_repository
    from realtime.ticker_projection import TICKER_WORKSPACE_VERSION
    from tests.realtime.test_ticker_vertical_slice import COHORT_ID, OBSERVED_AT, ticker_app

    app, store = ticker_app()
    row = store.snapshots[store.current[(str(COHORT_ID), TICKER_WORKSPACE_VERSION, "TSLA")]]
    digest = history_scope_chain_digest(CHAIN)
    row["source_manifest"] = dict(row["source_manifest"], history_scope_chain=digest)
    row["source_manifest_sha256"] = canonical_sha256(row["source_manifest"])
    calls = []

    def resolve(_cursor, manifest, **_kwargs):
        calls.append(manifest["history_scope_chain"])
        return row["source_manifest"]["source_manifest_sha256"], None

    monkeypatch.setattr(ticker_repository, "source_manifest_identity_cursor", resolve)
    with TestClient(app) as client:
        response = client.get("/api/stock/TSLA/quote", params={"cohort_id": str(COHORT_ID), "read_mode": "retained"})
    assert response.status_code == 200, response.text
    assert calls and all(chain == digest for chain in calls)
