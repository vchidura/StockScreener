"""r207 iso2 (Dec 4 2026, the r205 survey's O16): one name stuck in another preparation stage no longer holds the
Options session activation for every name.

P1-1 (Nov 28) set aside, at open + N min, a name whose CATALOG_QUOTE still answered NO_USABLE_CONTRACTS. A name stuck in
HISTORY (an EquityHistoryIdentityError that became FAILED, or "required Options history is incomplete" retried), in
REFERENCE_OI or in CATALOG_QUOTE for another reason still held SESSION_ACTIVATION. With REALTIME_V3_OPEN_SET_ASIDE=ON
and REALTIME_V3_REFERENCE_SET_ASIDE not OFF (unset = ON) it is set aside for the day the same way (its stuck row BLOCKED
`MEMBER_SET_ASIDE:<STAGE>_UNAVAILABLE:...`), within P1-1's cap (2 of 25, one budget), and an allocation already computed
with it is redone for the remaining names. OFF: r206's statements exactly.
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from realtime import advanced_options_member_set_aside as aside
from realtime import advanced_options_lifecycle as lifecycle
from realtime.advanced_options_member_set_aside import (
    OPEN_SET_ASIDE_SETTING,
    REALLOCATION_REASON,
    open_set_aside_cursor,
    session_set_aside_cursor,
)

UTC = timezone.utc
SESSION = date(2026, 11, 27)
OPEN = datetime(2026, 11, 27, 14, 30, tzinfo=UTC)
AFTER = OPEN + timedelta(minutes=5, seconds=1)
REFERENCE = "REALTIME_V3_REFERENCE_SET_ASIDE"
NAMES = tuple(sorted(("AAPL", "AMD", "DELL", "SPY", "QQQ", "WMT", "MU", "BAC", "NOW", "NVDA", "TSLA", "META", "MSFT",
                      "GOOGL", "AMZN", "AVGO", "COIN", "CRM", "IWM", "LLY", "MSTR", "NFLX", "PLTR", "SNOW", "APP")))
IDENTITY = "Equity history identity is ambiguous for MU: two security bindings"
INCOMPLETE = "required Options history is incomplete for MU"
ISO2 = "REALTIME_V2_TICKER_SET_ASIDE"
DELL = "NO_USABLE_CONTRACTS:DELL:rows=400:NON_POSITIVE_ASK=400"


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (OPEN_SET_ASIDE_SETTING, REFERENCE, "REALTIME_V3_OPEN_SET_ASIDE_MINUTES"):
        monkeypatch.delenv(name, raising=False)
    # r209 review fix: (c) needs the iso2 switch ON; the tests below describe ON unless they say otherwise.
    monkeypatch.setenv(ISO2, "ON")
    aside._OPEN_RECORDED.clear()
    yield
    aside._OPEN_RECORDED.clear()


class _Calendar:
    def session_open(self, _session_date):
        return OPEN


class _Cursor:
    """Answers each statement by the first marker it contains; keeps (sql, params); per-marker rowcount."""

    def __init__(self, answers=(), rowcounts=()):
        self.answers = list(answers)
        self.rowcounts = list(rowcounts)
        self.executed = []
        self.rowcount = 0
        self._rows = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        self._rows, self.rowcount = [], 0
        for marker, rows in self.answers:
            if marker in sql:
                self._rows = list(rows)
                break
        for marker, count in self.rowcounts:
            if marker in sql:
                self.rowcount = count
                break

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


STICKY = "status='BLOCKED' AND blocked_reason LIKE"
ACTIVATED = "activated_session_binding_id FROM"
CATALOG = "status='RETRY' AND retry_reason LIKE"
STUCK = "coalesce(terminal_reason,retry_reason,'')"
CATALOG_UPDATE = "reason(ticker,value)"
STUCK_UPDATE = "reason(ticker,stage,value)"
ALLOCATION_CHECK = "configured_underlyings' ?|"
REALLOCATE = "SET status='RETRY',watermark='{}'::jsonb"
CAPACITY_RUNNING = "stage='CAPACITY_SHARDS' AND status='RUNNING'"
ACTIVATION_WORK = "stage='SESSION_ACTIVATION' FOR UPDATE"
ACTIVATION_GUARD = "stage='SESSION_ACTIVATION' AND status IN ('PENDING','RETRY')"
WAKE = "SET next_retry_at=%s,updated_at"


def _cursor(*, stuck=(), catalog=(), sticky=(), activated=None, activation_status=None,
            allocation_with_set_aside=0, capacity_running=0, reallocated=24):
    durable_stuck = []
    for row in stuck:
        if len(row) == 7:
            durable_stuck.append(row)
            continue
        ticker, stage, status, reason, count, *rest = row
        observed_at = rest[0] if rest else AFTER
        evidence = {
            aside.OPEN_OWN_FAILURE_EVIDENCE_KEY: {
                "session_date": SESSION.isoformat(),
                "stage": stage,
                "reason": reason,
                "count": count,
                "failed_at": observed_at.isoformat(),
            }
        }
        durable_stuck.append((ticker, stage, status, reason, count, evidence, observed_at))
    return _Cursor(
        [
            (STICKY, [(name,) for name in sticky]),
            (ACTIVATED, [(activated,)]),
            (ACTIVATION_WORK, [] if activation_status is None else [(activation_status,)]),
            (CATALOG_UPDATE, [(name,) for name, _reason in catalog]),
            (STUCK_UPDATE, [(row[0],) for row in durable_stuck]),
            (CATALOG, list(catalog)),
            (STUCK, durable_stuck),
            (CAPACITY_RUNNING, [(capacity_running,)]),
            (ALLOCATION_CHECK, [(allocation_with_set_aside,)]),
        ],
        rowcounts=[(REALLOCATE, reallocated), (WAKE, 23)],
    )


def _run(cursor, checked=AFTER):
    return open_set_aside_cursor(cursor, revision_id="rev", session_date=SESSION, underlyings=NAMES,
                                 checked_at=checked, calendar=_Calendar())


def _lines(text):
    return [json.loads(line[len("OPTIONS_OPEN_SET_ASIDE "):]) for line in text.splitlines()
            if line.startswith("OPTIONS_OPEN_SET_ASIDE ")]


def _faults(text):
    return [json.loads(line[len("FAULT "):]) for line in text.splitlines() if line.startswith("FAULT {")]


def _sqls(cursor):
    return [sql for sql, _params in cursor.executed]


def test_a_name_failed_in_history_is_set_aside_for_the_day(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)])
    assert _run(cursor) == ("MU",)
    update = next(params for sql, params in cursor.executed if STUCK_UPDATE in sql)
    assert update[2] == ["MU"] and update[3] == ["HISTORY"]
    assert update[4] == [f"MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:FAILED:{IDENTITY}"[:160]]
    assert not any(CATALOG_UPDATE in sql for sql in _sqls(cursor))  # no catalog candidate: (a)'s UPDATE is not run
    out = capsys.readouterr()
    (line,) = _lines(out.out)
    assert line["action"] == "SET_ASIDE" and line["set_aside"] == ["MU"]
    assert line["stuck"] == {"MU": {"stage": "HISTORY", "status": "FAILED", "reason": IDENTITY, "failure_streak": 1}}
    assert line["names"] == {"MU": f"HISTORY_UNAVAILABLE:FAILED:{IDENTITY}"} and "reallocated_rows" not in line
    (fault,) = _faults(out.err)
    assert fault["kind"] == "MEMBER_SET_ASIDE" and fault["action"] == "SET_ASIDE_FOR_SESSION"
    assert fault["context"]["ticker"] == "MU" and "HISTORY_UNAVAILABLE" in fault["message"]


def test_a_retrying_name_uses_the_durable_two_failure_count_after_restart(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    assert _run(_cursor(stuck=[("MU", "HISTORY", "RETRY", INCOMPLETE, 1, AFTER)])) == ()
    aside._OPEN_RECORDED.clear()  # a process restart has no bearing on the persisted count
    assert _run(_cursor(stuck=[
        ("MU", "HISTORY", "RETRY", INCOMPLETE, 2, AFTER + timedelta(seconds=1))
    ])) == ("MU",)


def test_generic_failure_streak_does_not_replace_the_own_reason_count(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    evidence = {
        aside.OPEN_OWN_FAILURE_EVIDENCE_KEY: {
            "session_date": SESSION.isoformat(),
            "stage": "HISTORY",
            "reason": INCOMPLETE,
            "count": 1,
            "failed_at": AFTER.isoformat(),
        }
    }
    assert _run(_cursor(stuck=[
        ("MU", "HISTORY", "RETRY", INCOMPLETE, 99, evidence, AFTER),
    ])) == ()


def test_lifecycle_failure_evidence_persists_and_resets_the_own_reason_count():
    first = aside.open_own_failure_evidence(
        {},
        session_date=SESSION,
        stage="HISTORY",
        status="RETRY",
        reason=INCOMPLETE,
        failed_at=AFTER,
        calendar=_Calendar(),
    )
    second = aside.open_own_failure_evidence(
        first,
        session_date=SESSION,
        stage="HISTORY",
        status="RETRY",
        reason=INCOMPLETE,
        failed_at=AFTER + timedelta(seconds=1),
        calendar=_Calendar(),
    )
    assert second[aside.OPEN_OWN_FAILURE_EVIDENCE_KEY]["count"] == 2
    reset = aside.open_own_failure_evidence(
        second,
        session_date=SESSION,
        stage="HISTORY",
        status="RETRY",
        reason="PROVIDER_BUDGET_EXHAUSTED",
        failed_at=AFTER + timedelta(seconds=2),
        calendar=_Calendar(),
    )
    assert aside.OPEN_OWN_FAILURE_EVIDENCE_KEY not in reset


def _failure_claim():
    return SimpleNamespace(
        revision_id="rev",
        intent_id="intent",
        session_date=SESSION,
        ticker="MU",
        stage="HISTORY",
        attempt=3,
        owner_id="owner",
        owner_epoch=2,
        prior_evidence={
            aside.OPEN_OWN_FAILURE_EVIDENCE_KEY: {
                "session_date": SESSION.isoformat(),
                "stage": "HISTORY",
                "reason": INCOMPLETE,
                "count": 1,
                "failed_at": AFTER.isoformat(),
            }
        },
    )


# r208's statement (bd0970c6 `fail_advanced_options_preparation_cursor`), verbatim.
R208_FAILURE_SQL = (
    "UPDATE rt.advanced_options_preparation_work SET "
    "status=%s,failure_streak=failure_streak+1,"
    "next_retry_at=%s,lease_owner=NULL,lease_until=NULL,"
    "terminal_reason=%s,blocked_reason=NULL,retry_reason=%s,"
    "provider_request_count=provider_request_count+%s,"
    "response_bytes=response_bytes+%s,"
    "completed_at=%s,updated_at=clock_timestamp() "
    "WHERE revision_id=%s AND intent_id=%s AND stage=%s "
    "AND status='RUNNING' AND lease_owner=%s AND lease_epoch=%s"
)


@pytest.mark.parametrize("iso2", [None, "OFF", "RECORD", "bogus"])
@pytest.mark.parametrize("retryable", [True, False])
def test_lifecycle_failure_write_is_r208_unless_iso2_is_on(monkeypatch, iso2, retryable):
    """r209 review fix: with OPEN_SET_ASIDE ON and REFERENCE_SET_ASIDE unset (live), the iso2 switch unset / OFF /
    RECORD / refused leaves the failure statement and its parameters exactly r208's (no evidence write)."""
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    if iso2 is None:
        monkeypatch.delenv(ISO2, raising=False)
    else:
        monkeypatch.setenv(ISO2, iso2)
    cursor = _Cursor(rowcounts=[("status=%s,failure_streak", 1)])
    lifecycle.fail_advanced_options_preparation_cursor(
        cursor, _failure_claim(), failed_at=AFTER + timedelta(seconds=1), reason=INCOMPLETE, retryable=retryable)
    sql, parameters = cursor.executed[-1]
    assert sql == R208_FAILURE_SQL
    assert len(parameters) == 12 and parameters[0] == ("RETRY" if retryable else "FAILED")
    assert not any(hasattr(value, "adapted") for value in parameters)


def test_lifecycle_failure_write_stores_the_durable_own_reason_count(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _Cursor(rowcounts=[("status=%s,failure_streak", 1)])
    claim = SimpleNamespace(
        revision_id="rev",
        intent_id="intent",
        session_date=SESSION,
        ticker="MU",
        stage="HISTORY",
        attempt=3,
        owner_id="owner",
        owner_epoch=2,
        prior_evidence={
            aside.OPEN_OWN_FAILURE_EVIDENCE_KEY: {
                "session_date": SESSION.isoformat(),
                "stage": "HISTORY",
                "reason": INCOMPLETE,
                "count": 1,
                "failed_at": AFTER.isoformat(),
            }
        },
    )
    lifecycle.fail_advanced_options_preparation_cursor(
        cursor,
        claim,
        failed_at=AFTER + timedelta(seconds=1),
        reason=INCOMPLETE,
        retryable=True,
    )
    sql, parameters = cursor.executed[-1]
    evidence = parameters[1].adapted
    assert "evidence=%s" in sql
    assert evidence[aside.OPEN_OWN_FAILURE_EVIDENCE_KEY]["count"] == 2


def test_failures_before_the_open_do_not_count(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 40, OPEN - timedelta(seconds=1))])
    assert _run(cursor) == ()


def test_preopen_and_budget_waits_do_not_inflate_the_since_open_count(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    assert _run(_cursor(stuck=[
        ("MU", "HISTORY", "RETRY", "PROVIDER_BUDGET_EXHAUSTED", 50, AFTER)
    ])) == ()
    assert _run(_cursor(stuck=[
        ("MU", "HISTORY", "RETRY", INCOMPLETE, 1, AFTER + timedelta(seconds=1))
    ])) == ()
    assert _run(_cursor(stuck=[
        ("MU", "HISTORY", "RETRY", INCOMPLETE, 2, AFTER + timedelta(seconds=2))
    ])) == ("MU",)


@pytest.mark.parametrize("stage,reason", [
    ("REFERENCE_OI", "CATALOG_QUOTE evidence is unavailable"),   # a wait on another stage
    ("HISTORY", "PROVIDER_BUDGET_EXHAUSTED"),                    # the shared provider budget
    ("CATALOG_QUOTE", "target-session provider window is not open; opens 14:31:30"),
    ("HISTORY", "OperationalError"),                             # an infrastructure error type
    ("CATALOG_QUOTE", "SerializationFailure"),
    ("CATALOG_QUOTE", DELL),                                     # (a)'s own case
])
def test_waits_and_infrastructure_errors_are_not_one_tickers_data(monkeypatch, stage, reason):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(stuck=[("MU", stage, "RETRY", reason, 9)])
    assert _run(cursor) == ()
    assert not any(sql.lstrip().startswith("UPDATE") for sql in _sqls(cursor))


@pytest.mark.parametrize("reason", [
    "RuntimeError:P8 Massive selection failed for MU: HTTP 503",
    "P8 Massive selection failed for MU: HTTP 429",
    "catalog quote timed out for MU",
])
def test_provider_and_transport_reasons_are_never_the_names_own(monkeypatch, reason):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(stuck=[("MU", "CATALOG_QUOTE", "FAILED", reason, 1, AFTER)])
    assert _run(cursor) == ()
    assert not any(sql.lstrip().startswith("UPDATE") for sql in _sqls(cursor))


def test_one_budget_with_the_no_usable_contracts_names(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    both = _cursor(catalog=[("DELL", DELL)], stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)])
    assert _run(both) == ("DELL", "MU")  # 2 of 25: the cap
    three = _cursor(catalog=[("DELL", DELL)], stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1),
                                                     ("WMT", "CATALOG_QUOTE", "FAILED", "catalog identity conflicts", 1)])
    assert _run(three) == ()
    assert not any(sql.lstrip().startswith("UPDATE") and "CAPACITY" not in sql for sql in _sqls(three))
    lines = _lines(capsys.readouterr().out)
    assert lines[-1]["action"] == "ABOVE_CAP_WAIT" and set(lines[-1]["stuck"]) == {"MU", "WMT"}


def test_an_allocation_computed_with_the_name_is_redone(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)], allocation_with_set_aside=1)
    assert _run(cursor) == ("MU",)
    check = next(params for sql, params in cursor.executed if ALLOCATION_CHECK in sql)
    assert check == ("rev", ["MU"])
    sql, params = next((sql, params) for sql, params in cursor.executed if REALLOCATE in sql)
    assert "stage='CAPACITY_SHARDS' AND status IN ('COMPLETE','RETRY','PENDING')" in sql  # never a running row
    assert params == (AFTER, REALLOCATION_REASON, "rev", ["MU"])
    out = capsys.readouterr()
    lines = _lines(out.out)
    assert [line["event"] for line in lines] == ["REALLOCATE", "OPEN_SET_ASIDE"]
    assert lines[1]["reallocated_rows"] == 24
    assert [fault["action"] for fault in _faults(out.err)] == ["REALLOCATED_WITHOUT_SET_ASIDE", "SET_ASIDE_FOR_SESSION"]


def test_a_later_pass_redoes_an_allocation_that_still_holds_the_name(monkeypatch):
    """The allocation was running at the set-aside and completed with the name: the next pass redoes it."""
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    later = _cursor(sticky=("MU",), allocation_with_set_aside=1)
    assert _run(later, AFTER + timedelta(seconds=30)) == ("MU",)
    assert any(REALLOCATE in sql for sql in _sqls(later))
    done = _cursor(sticky=("MU",), allocation_with_set_aside=0)
    assert _run(done, AFTER + timedelta(seconds=60)) == ("MU",)
    assert not any(REALLOCATE in sql for sql in _sqls(done))


def test_a_running_allocation_holds_activation_until_rechecked(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    cursor = _cursor(sticky=("MU",), capacity_running=1)
    assert _run(cursor, AFTER + timedelta(seconds=30)) == ("MU",)
    sql, params = next((sql, params) for sql, params in cursor.executed if ACTIVATION_GUARD in sql)
    assert params == (AFTER + timedelta(seconds=60), REALLOCATION_REASON, "rev")
    assert not any(REALLOCATE in sql for sql in _sqls(cursor))
    assert _lines(capsys.readouterr().out)[0]["event"] == "REALLOCATION_WAIT"


def test_record_names_the_stuck_name_and_writes_nothing(monkeypatch, capsys):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "RECORD")
    cursor = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)], allocation_with_set_aside=1)
    assert _run(cursor) == ()
    assert not any(sql.lstrip().startswith("UPDATE") or ALLOCATION_CHECK in sql for sql in _sqls(cursor))
    (line,) = _lines(capsys.readouterr().out)
    assert line["action"] == "WOULD_SET_ASIDE" and line["stuck"]["MU"]["stage"] == "HISTORY"


def test_after_activation_or_before_the_deadline_nothing_changes(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    activated = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)], activated="binding",
                        allocation_with_set_aside=1)
    assert _run(activated) == ()
    assert not any("UPDATE" in sql or STUCK in sql for sql in _sqls(activated))
    early = _cursor(stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)])
    assert _run(early, OPEN + timedelta(minutes=4, seconds=59)) == ()
    assert len(early.executed) == 1


def test_off_is_r206_exactly(monkeypatch):
    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    monkeypatch.setenv(REFERENCE, "OFF")
    cursor = _cursor(catalog=[("DELL", DELL)], stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)],
                     allocation_with_set_aside=1)
    assert _run(cursor) == ("DELL",)
    sqls = _sqls(cursor)
    assert sqls[0] == ("SELECT ticker FROM rt.advanced_options_preparation_work "
                       "WHERE revision_id=%s AND stage='CATALOG_QUOTE' AND status='BLOCKED' AND blocked_reason LIKE %s")
    assert len(sqls) == 5 and not any(STUCK in sql or ALLOCATION_CHECK in sql or STUCK_UPDATE in sql for sql in sqls)


def test_the_window_reads_the_stuck_names_too(monkeypatch):
    rows = [("DELL", "MEMBER_SET_ASIDE:" + DELL), ("MU", f"MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:FAILED:{IDENTITY}")]
    cursor = _Cursor([("work.blocked_reason LIKE", rows)])
    assert session_set_aside_cursor(cursor, SESSION) == {
        "DELL": ["MEMBER_SET_ASIDE_FOR_SESSION", "NO_USABLE_CONTRACTS"],
        "MU": ["HISTORY_UNAVAILABLE", "MEMBER_SET_ASIDE_FOR_SESSION"],
    }
    assert "work.stage IN ('CATALOG_QUOTE','REFERENCE_OI','HISTORY')" in cursor.executed[0][0]
    monkeypatch.setenv(REFERENCE, "OFF")
    off = _Cursor([("work.blocked_reason LIKE", rows[:1])])
    session_set_aside_cursor(off, SESSION)
    assert off.executed[0][0] == (
        "SELECT work.ticker,work.blocked_reason FROM rt.advanced_options_preparation_work AS work "
        "JOIN rt.advanced_options_preparation_sessions AS session USING(revision_id) "
        "WHERE session.session_date=%s AND session.expiration_state IS NULL AND work.stage='CATALOG_QUOTE' "
        "AND work.status='BLOCKED' AND work.blocked_reason LIKE %s ORDER BY work.ticker")


def test_the_blocked_reason_fits_the_column():
    reason = aside._stuck_blocked_reason(("HISTORY", "RETRY", "x" * 400, 3))
    assert len(reason) == 160 and reason.startswith("MEMBER_SET_ASIDE:HISTORY_UNAVAILABLE:RETRY:")


@pytest.mark.parametrize("iso2", [None, "OFF", "RECORD"])
def test_iso2_switch_not_on_is_r208_with_the_live_switches(monkeypatch, capsys, iso2):
    """r209 review fix: live runs OPEN_SET_ASIDE=ON with REFERENCE_SET_ASIDE unset (= ON). With the iso2 switch unset,
    OFF or RECORD, (c) does nothing: the statements and parameters are exactly those of r208's (a) path (the same as
    REFERENCE_SET_ASIDE=OFF), no FOR UPDATE on SESSION_ACTIVATION, no stuck read, no reallocation; the window read is
    r208's too."""
    def run(env_iso2, reference):
        if env_iso2 is None:
            monkeypatch.delenv(ISO2, raising=False)
        else:
            monkeypatch.setenv(ISO2, env_iso2)
        if reference is None:
            monkeypatch.delenv(REFERENCE, raising=False)
        else:
            monkeypatch.setenv(REFERENCE, reference)
        aside._OPEN_RECORDED.clear()
        cursor = _cursor(catalog=[("DELL", DELL)], stuck=[("MU", "HISTORY", "FAILED", IDENTITY, 1)],
                         allocation_with_set_aside=1, activation_status="PENDING")
        result = _run(cursor)
        window = _Cursor([("work.blocked_reason LIKE", [])])
        session_set_aside_cursor(window, SESSION)
        return result, cursor.executed, window.executed

    monkeypatch.setenv(OPEN_SET_ASIDE_SETTING, "ON")
    r208 = run("ON", "OFF")  # REFERENCE_SET_ASIDE=OFF: r208's (a) statements (test_off_is_r206_exactly)
    live = run(iso2, None)
    assert live == r208 and live[0] == ("DELL",)
    assert not any("FOR UPDATE" in sql or STUCK in sql for sql, _params in live[1])
    assert "work.stage='CATALOG_QUOTE'" in live[2][0][0]
