"""Maintenance tool `scripts/republish_realtime_v2_session_close.py` (Nov 28 2026): guards, modes and refusals.

The database and pipeline calls are replaced by fakes. The real calls were exercised end to end on a copy of the Nov 27
close (test_realtime_v2_rp1128) and then on live (release 90dc461a, Nov 28 06:43-06:45 UTC).
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import pytest

import scripts.republish_realtime_v2_session_close as tool

COHORT = "59a71687-7dd0-5d38-a6dd-13d10008aaaa"
CUTOFF = datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)
SATURDAY = datetime(2026, 11, 28, 6, 40, tzinfo=timezone.utc)
COPY_DSN = "host=pg dbname=test_realtime_v2_rp1128 user=u"
LIVE_DSN = "host=pg dbname=stocks_realtime_v2 user=u"
BASE = ["--cohort-id", COHORT, "--session-date", "2026-11-27", "--cutoff", "2026-11-27T18:00:00+00:00"]
KNOWN = ["--known-by", "2026-11-27T18:26:00+00:00"]
COUNTS = {table: 10 for table in tool.COUNT_TABLES}


def _release(release_id="ee4c53d7-0000-0000-0000-000000000000", *, cutoff=CUTOFF, session=date(2026, 11, 27), generation=15):
    return dict(release_id=release_id, cutoff=cutoff, session_date=session, publication_generation=generation,
                receipt_id="001ddcca-7996-457a-9291-ca19874129cf", provider_tier="MASSIVE_ADVANCED", universe_sha256="u",
                desired_revision_id=None, desired_snapshot_sha256=None, membership_sha256=None,
                manifest=dict(snapshots=[dict(snapshot_type="TICKER_WORKSPACE_V1")] * 3))


def _state(current=None, *, generation=16, complete=True, receipts=None, counts=None):
    return dict(current=_release() if current is None else current, generation=generation,
                counts=dict(counts or COUNTS), receipts_at_cutoff=receipts or {"INPUT_READY": 1, "PORTAL_READY": 1},
                session_close_snapshots=[], recovery=dict(complete=complete, latest_state="COMPLETE" if complete else "MISSED",
                                                          next_attempt=3))


def _snapshot(workspaces):
    return SimpleNamespace(snapshot_id="s", source_generation=16, generated_at=CUTOFF,
                           payload=dict(workspaces=[{}] * workspaces, pattern_hold=dict(policy="pattern_watch_hold_v1")))


class Ports:
    def __init__(self, *, before=None, after=None, members=3, workspaces=3, unavailable=(), publish_error=None):
        self.calls = []
        self.states = [before or _state(), after or _state(_release("90dc461a-0000-0000-0000-000000000000", generation=16))]
        self.members, self.workspaces, self.unavailable, self.publish_error = members, workspaces, unavailable, publish_error
        self.pool = SimpleNamespace(closed=False)
        self.pool.closeall = lambda: setattr(self.pool, "closed", True)

    def connect(self, args, dsn):
        self.calls.append(("connect", dsn))
        return "provider", self.pool

    def verify_pool(self, provider):
        self.calls.append(("verify_pool",))

    def compute_db(self, provider):
        return "compute"

    def publication_db(self, provider):
        return "publication"

    def read_state(self, compute, args, *, checked_at):
        self.calls.append(("read_state",))
        return self.states.pop(0)

    def project(self, compute, scope, *, persist):
        self.calls.append(("project", persist, scope["source_generation"], scope["known_by"]))
        inputs = SimpleNamespace(members=[{}] * self.members)
        projection = SimpleNamespace(snapshots=[{}] * self.workspaces, unavailable_members=list(self.unavailable))
        return ("cycle" if persist else None), inputs, projection, _snapshot(self.workspaces), _snapshot(self.workspaces)

    def publish(self, publication, cycle, current, cohort_id):
        self.calls.append(("publish", cycle, str(current["release_id"])))
        if self.publish_error:
            raise self.publish_error
        return (SimpleNamespace(release_id="90dc461a", publication_disposition="CURRENT", pointer_swapped=True),
                SimpleNamespace(release_id="5b26dd47", publication_disposition="SESSION_CLOSE"))

    def names(self):
        return [call[0] for call in self.calls]


def _run(argv, ports, *, dsn=COPY_DSN, now=SATURDAY, monkeypatch=None, tmp_path=None):
    if tmp_path is not None:
        path = tmp_path / "dsn"
        path.write_text(dsn, encoding="utf-8")
        argv = [*argv, "--dsn-file", str(path)]
    report_path = tmp_path / "report.json" if tmp_path is not None else None
    if report_path is not None:
        argv = [*argv, "--report-path", str(report_path)]
    status = tool.main(argv, ports=ports, now=now)
    report = json.loads(report_path.read_text()) if report_path is not None else None
    return status, report


# --- arguments and guards -------------------------------------------------------------------------------------------

def test_known_by_is_required_unless_verify_and_must_not_precede_the_cutoff(capsys):
    with pytest.raises(SystemExit):
        tool.parse_args(BASE)
    with pytest.raises(SystemExit):
        tool.parse_args([*BASE, "--known-by", "2026-11-27T17:59:00+00:00"])
    assert tool.parse_args([*BASE, "--verify"]).known_by is None
    args = tool.parse_args([*BASE, *KNOWN])
    assert args.cohort_id == UUID(COHORT) and args.cutoff == CUTOFF and not args.execute


def test_naive_times_and_execute_with_verify_are_rejected(capsys):
    with pytest.raises(SystemExit):
        tool.parse_args(["--cohort-id", COHORT, "--session-date", "2026-11-27", "--cutoff", "2026-11-27T18:00:00", *KNOWN])
    with pytest.raises(SystemExit):
        tool.parse_args([*BASE, *KNOWN, "--execute", "--verify"])


@pytest.mark.parametrize("now,expected", [
    (datetime(2026, 11, 30, 13, 59, tzinfo=timezone.utc), False),
    (datetime(2026, 11, 30, 14, 0, tzinfo=timezone.utc), True),
    (datetime(2026, 11, 30, 21, 10, tzinfo=timezone.utc), True),
    (datetime(2026, 11, 30, 21, 11, tzinfo=timezone.utc), False),
    (datetime(2026, 11, 28, 15, 0, tzinfo=timezone.utc), False),  # Saturday
])
def test_protected_hours(now, expected):
    assert tool.protected_hours(now) is expected


def test_database_target_accepts_a_copy_or_the_confirmed_live_database_only():
    assert tool.database_target(COPY_DSN, None) == ("test_realtime_v2_rp1128", True)
    assert tool.database_target(LIVE_DSN, "stocks_realtime_v2") == ("stocks_realtime_v2", False)
    for dsn, confirm in ((LIVE_DSN, None), (LIVE_DSN, "other"), ("host=pg dbname=postgres", "stocks_realtime_v2"),
                         ("host=pg user=u", None)):
        with pytest.raises(tool.Refused):
            tool.database_target(dsn, confirm)


# --- modes ----------------------------------------------------------------------------------------------------------

def test_dry_run_projects_without_persisting_and_never_publishes(tmp_path):
    ports = Ports()
    status, report = _run([*BASE, *KNOWN], ports, tmp_path=tmp_path)
    assert status == 0 and report["result"] == "DRY_RUN_COMPLETE" and report["mode"] == "DRY_RUN"
    assert ("project", False, 16, datetime(2026, 11, 27, 18, 26, tzinfo=timezone.utc)) in ports.calls
    assert "publish" not in ports.names() and "verify_pool" not in ports.names()
    assert report["copy"] is True and report["workspaces"] == 3 and report["unavailable"] == 0
    assert ports.pool.closed


def test_execute_persists_publishes_once_and_reports_both_releases(tmp_path):
    ports = Ports()
    status, report = _run([*BASE, *KNOWN, "--execute"], ports, tmp_path=tmp_path)
    assert status == 0 and report["result"] == "PUBLISHED"
    assert ports.names() == ["connect", "read_state", "project", "publish", "read_state"]
    assert ports.calls[2][1] is True and ports.calls[3][1] == "cycle"
    assert report["release"]["pointer_swapped"] is True and report["session_close_release"]["release_id"] == "5b26dd47"
    assert report["before"]["release"]["generation"] == 15 and "warning" not in report


def test_verify_reads_state_only_even_in_protected_hours(tmp_path):
    ports = Ports()
    status, report = _run([*BASE, "--verify"], ports, tmp_path=tmp_path,
                          now=datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc))
    assert status == 0 and report["result"] == "VERIFIED"
    assert ports.names() == ["connect", "read_state"]
    assert report["before"]["receipts_at_cutoff"] == {"INPUT_READY": 1, "PORTAL_READY": 1}


def test_live_verifies_the_pool_target_and_a_copy_does_not(tmp_path):
    ports = Ports()
    status, _ = _run([*BASE, "--verify", "--confirm-database-name", "stocks_realtime_v2"], ports, dsn=LIVE_DSN,
                     tmp_path=tmp_path)
    assert status == 0 and "verify_pool" in ports.names()


def test_dsn_falls_back_to_the_service_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("REALTIME_V2_APP_DSN", COPY_DSN)
    ports = Ports()
    status = tool.main([*BASE, "--verify"], ports=ports, now=SATURDAY)
    assert status == 0 and ports.calls[0] == ("connect", COPY_DSN)
    monkeypatch.delenv("REALTIME_V2_APP_DSN")
    assert tool.main([*BASE, "--verify"], ports=Ports(), now=SATURDAY) == tool.EXIT_REFUSED


# --- refusals: nothing is written ------------------------------------------------------------------------------------

def _refused(argv, ports, tmp_path, **kwargs):
    status, report = _run(argv, ports, tmp_path=tmp_path, **kwargs)
    assert status == tool.EXIT_REFUSED and report["result"] == "REFUSED"
    assert "publish" not in ports.names()
    return report


def test_live_without_confirmation_is_refused_before_connecting(tmp_path):
    ports = Ports()
    _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path, dsn=LIVE_DSN)
    assert ports.calls == []


def test_protected_hours_refuse_a_dry_run_or_an_execute_unless_allowed(tmp_path):
    monday = datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)
    report = _refused([*BASE, *KNOWN, "--execute"], Ports(), tmp_path, now=monday)
    assert "protected hours" in report["reason"]
    status, report = _run([*BASE, *KNOWN, "--allow-protected-hours"], Ports(), tmp_path=tmp_path, now=monday)
    assert status == 0 and report["result"] == "DRY_RUN_COMPLETE"


def test_no_current_release_or_another_close_is_refused_before_projecting(tmp_path):
    ports = Ports(before=_state(current=False))
    ports.states[0]["current"] = None
    report = _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path)
    assert "no current release" in report["reason"] and "project" not in ports.names()
    ports = Ports(before=_state(_release(cutoff=datetime(2026, 11, 30, 14, 35, tzinfo=timezone.utc),
                                         session=date(2026, 11, 30))))
    report = _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path)
    assert "not the 2026-11-27" in report["reason"] and "project" not in ports.names()


def test_an_incomplete_close_window_is_left_to_the_scheduler_recovery(tmp_path):
    ports = Ports(before=_state(complete=False))
    report = _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path)
    assert "not COMPLETE (MISSED)" in report["reason"] and "project" not in ports.names()


def test_an_incomplete_projection_is_refused(tmp_path):
    ports = Ports(workspaces=2, unavailable=[dict(ticker="CAT", stage="ticker_projection", reason="weekly history drift")])
    report = _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path)
    assert "2 of 3 workspaces, 1 unavailable" in report["reason"]


def test_expect_members_mismatch_is_refused(tmp_path):
    report = _refused([*BASE, *KNOWN, "--expect-members", "147"], Ports(), tmp_path)
    assert "3 members, expected 147" in report["reason"]


def test_a_generation_not_above_the_current_release_is_refused(tmp_path):
    ports = Ports(before=_state(_release(generation=16), generation=16))
    report = _refused([*BASE, *KNOWN, "--execute"], ports, tmp_path)
    assert "not below the new generation" in report["reason"]


def test_a_release_that_moved_while_computing_is_refused(tmp_path):
    ports = Ports(publish_error=tool.Refused("the current release moved while the cycle was computed"))
    status, report = _run([*BASE, *KNOWN, "--execute"], ports, tmp_path=tmp_path)
    assert status == tool.EXIT_REFUSED and "moved" in report["reason"]


def test_changed_control_rows_are_reported(tmp_path):
    after = _state(_release("90dc461a-0000-0000-0000-000000000000", generation=16),
                   receipts={"INPUT_READY": 2, "PORTAL_READY": 1})
    ports = Ports(after=after)
    status, report = _run([*BASE, *KNOWN, "--execute"], ports, tmp_path=tmp_path)
    assert status == 0 and report["result"] == "PUBLISHED" and "receipts" in report["warning"]
