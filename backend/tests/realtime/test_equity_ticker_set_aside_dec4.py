"""r207 iso2 E3: one Equity member's minute without a bar or a confirmed-empty record no longer fails the window.

Before (Nov 13 E:18:05 GS, Nov 24 AMT / TMO / LEN, Nov 27 AMT / FTNT): the input gate raised
`AdvancedInputGateMissingMinutes`, the stage blocked (ADVANCED_INPUT_NOT_READY) and the window FAILED for every member.
Now (REALTIME_V2_TICKER_SET_ASIDE=ON) the holed member is set aside for the window: the gate names it in its
identity (a key present only then), the 5m finalization leaves it out, one EQUITY_TICKER_SET_ASIDE line and one
MEMBER_SET_ASIDE fault. Unset / OFF are silent r208; explicit RECORD preserves r208 and emits a preview. A repeated member in
consecutive windows escalates back to the r208 block.
"""
from __future__ import annotations

import ast
import json
from contextlib import nullcontext
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

import realtime.equity_ticker_set_aside as rule
import realtime.stage_runners_advanced_equity as gate
import realtime.stage_runners_equity as runners

SWITCH = "REALTIME_V2_TICKER_SET_ASIDE"
CUTOFF = datetime(2026, 11, 24, 19, 15, tzinfo=UTC)
PLAN = UUID(int=88)
SESSION_ID = UUID(int=44)
GENERATION = UUID(int=55)
SHARD_MAP = "b" * 64
AMT, LEN, SPY = 39515, 39518, 11


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (SWITCH, "REALTIME_V2_CONFIRMED_EMPTY_MINUTES", "REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(SWITCH, "ON")
    for store in (rule._WINDOW_REPORTED, rule._SYSTEMIC_REPORTED, rule._LAST_ASIDE, rule._SETTING_LOGGED):
        store.clear()
    rule._WINDOW_REPEAT_DECISIONS.clear()
    rule._LAST_WINDOW_SET_ASIDE = None
    faults = []
    monkeypatch.setattr("realtime.fault_journal.emit_fault", lambda **fields: faults.append(fields))
    yield faults


class _Cursor:
    def __init__(self, fetchone, fetchall):
        self._one, self._all, self.statements = list(fetchone), list(fetchall), []

    def execute(self, statement, parameters=()):
        self.statements.append((statement, parameters))

    def fetchone(self):
        return self._one.pop(0)

    def fetchall(self):
        return self._all.pop(0)


class _GateDatabase:
    """The gate's reads for `members`, each with the window's five stream minutes except `holes` ({member: minutes})."""

    def __init__(self, members=(SPY, AMT, LEN, 12, 13), holes=None, tickers=None, barrier=False, cutoff=CUTOFF):
        holes = holes or {}
        start = cutoff - timedelta(minutes=5)
        bars, offset = [], 0
        for member in members:
            for index in range(5):
                if index in holes.get(member, ()):
                    continue
                offset += 1
                bars.append((member, start + timedelta(minutes=index), start + timedelta(minutes=index + 1),
                             UUID(int=1000 + offset), f"{offset:064x}", "REALTIME_STREAM", (), GENERATION,
                             SESSION_ID, offset, None))
        sessions = ((SESSION_ID, GENERATION, 7, "LIVE", cutoff - timedelta(minutes=30), None, cutoff, 1_000, 10_000,
                     PLAN),)
        journals = ((GENERATION, SESSION_ID, 7, PLAN, "WRITING", (0,), SHARD_MAP),)
        checkpoints = ((GENERATION, 7, offset, str(SESSION_ID), cutoff, 0, SHARD_MAP, UUID(int=802), SHARD_MAP),)
        self.reads = (
            [(UUID(int=33), len(members), "MASSIVE_ADVANCED"), (0,)],
            [*([()] if barrier else []),                       # no finalizer barrier opened yet
             tuple((member,) for member in members), tuple(bars), sessions, journals, checkpoints,
             tuple((member, ticker) for member, ticker in (tickers or {}).items())],
        )
        self.cursors = []

    def transaction(self, **_options):
        cursor = _Cursor(*self.reads)
        self.cursors.append(cursor)
        return nullcontext(cursor)


def _context(catalog="stages_v3", tier="MASSIVE_ADVANCED"):
    return SimpleNamespace(
        plan=SimpleNamespace(cohort_id=UUID(int=1), stage_catalog_version=catalog, session_date=date(2026, 11, 24)),
        window=SimpleNamespace(window_id=UUID(int=2), cutoff=CUTOFF, release_at=CUTOFF + timedelta(seconds=5),
                               deadline=CUTOFF + timedelta(minutes=4), provider_tier=tier),
    )


def _lines(capsys):
    return [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().out.splitlines()
            if line.startswith(rule.TICKER_SET_ASIDE_EVENT + " ")]


# ------------------------------------------------------------------------------------------------------------ switch
def test_switch_is_off_when_unset_or_blank_and_record_is_explicit(monkeypatch, capsys):
    assert rule.ticker_set_aside_mode({}) == "OFF"
    assert rule.ticker_set_aside_mode({SWITCH: " "}) == "OFF"
    assert rule.ticker_set_aside_mode({SWITCH: "record"}) == "RECORD"
    assert rule.ticker_set_aside_mode({SWITCH: "on"}) == "ON"
    assert rule.ticker_set_aside_mode({SWITCH: "off"}) == "OFF"
    assert rule.ticker_set_aside_mode({SWITCH: "OF"}) == "OFF"
    assert rule.ticker_set_aside_mode({SWITCH: "OF"}) == "OFF"
    out = capsys.readouterr().out.splitlines()
    assert out == ['EQUITY_TICKER_SET_ASIDE_SETTING {"mode": "OFF", "refused": "OF", '
                   '"setting": "REALTIME_V2_TICKER_SET_ASIDE"}']


def test_the_valve_is_the_r205_rule():
    assert rule.systemic_limit(147) == 29 and rule.systemic_limit(105) == 21 and rule.systemic_limit(4) == 1
    assert rule.within_valve(1, 147) and rule.within_valve(29, 147) and not rule.within_valve(30, 147)
    assert not rule.within_valve(1, 1) and not rule.within_valve(0, 147)


# -------------------------------------------------------------------------------------------------------------- gate
def test_no_hole_identity_is_byte_identical_unset_on_and_off_and_prints_nothing(monkeypatch, capsys, _clean):
    digests = []
    for value in (None, "ON", "OFF"):
        if value is None:
            monkeypatch.delenv(SWITCH, raising=False)
        else:
            monkeypatch.setenv(SWITCH, value)
        database = _GateDatabase()
        digests.append(gate.advanced_input_gate_identity(database, _context()))
        assert not any("ref.security_revisions" in statement for statement, _ in database.cursors[0].statements)
    assert len(set(digests)) == 1 and len(digests[0]) == 64
    assert _lines(capsys) == [] and _clean == []


def test_off_the_holed_member_fails_the_gate_as_before(monkeypatch, capsys, _clean):
    monkeypatch.setenv(SWITCH, "OFF")
    with pytest.raises(gate.AdvancedInputGateMissingMinutes) as raised:
        gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}), _context())
    assert raised.value.missing == ((AMT, CUTOFF - timedelta(minutes=2)),)
    assert str(raised.value) == "Advanced input gate lacks exact stream/repair bar coverage"
    assert _lines(capsys) == [] and _clean == []


def test_record_previews_but_preserves_the_r208_gate(monkeypatch, capsys, _clean):
    monkeypatch.setenv(SWITCH, "RECORD")
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}), _context())
    (line,) = _lines(capsys)
    assert line["mode"] == "RECORD" and line["action"] == "WOULD_SET_ASIDE"
    assert _clean == []


def test_on_the_holed_member_is_set_aside_named_and_reported_once(capsys, _clean):
    database = _GateDatabase(holes={AMT: (3,)}, tickers={AMT: "AMT"})
    digest = gate.advanced_input_gate_identity(database, _context())
    again = gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}, tickers={AMT: "AMT"}), _context())
    assert digest == again and len(digest) == 64
    assert digest != gate.advanced_input_gate_identity(_GateDatabase(), _context())
    lines = _lines(capsys)
    assert len(lines) == 1 and lines[0]["action"] == "SET_ASIDE" and lines[0]["stage"] == "EQUITY_INPUT_GATE"
    assert lines[0]["items"] == [{
        "instrument_id": AMT, "ticker": "AMT", "reason_code": "MEMBER_MINUTE_MISSING",
        "cause": "NO_BAR_AND_NO_CONFIRMED_EMPTY_RECORD", "missing_minutes": ["2026-11-24T19:13:00+00:00"],
        "error_type": "AdvancedInputGateMissingMinutes",
        "error": "Advanced input gate lacks exact stream/repair bar coverage",
    }]
    assert lines[0]["members"] == 5 and lines[0]["systemic_limit"] == 1
    assert [(fault["kind"], fault["severity"], fault["action"]) for fault in _clean] == [
        ("MEMBER_SET_ASIDE", "DEGRADED", "SET_ASIDE_FOR_WINDOW")]
    assert "AMT set aside for Equity window" in _clean[0]["message"]


def test_the_identity_names_the_set_aside_and_keeps_every_other_check(monkeypatch):
    seen = {}
    monkeypatch.setattr(gate, "canonical_sha256", lambda value: seen.setdefault("identity", value) and "f" * 64)
    gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}), _context())
    identity = seen["identity"]
    assert identity["set_aside_members"] == ((AMT, (CUTOFF - timedelta(minutes=2),)),)
    assert identity["members"] == (SPY, 12, 13, AMT, LEN) or set(identity["members"]) == {SPY, 12, 13, AMT, LEN}
    assert len(identity["bars"]) == 24 and "provider_confirmed_empty" not in identity
    # A set-aside never excuses another defect: a stream bar without its lineage still fails the gate.
    database = _GateDatabase(holes={AMT: (3,)})
    bars = list(database.reads[1][1])
    bars[0] = (*bars[0][:7], None, *bars[0][8:])
    database.reads[1][1] = tuple(bars)
    with pytest.raises(ValueError, match="exact stream/repair bar coverage"):
        gate.advanced_input_gate_identity(database, _context())


def test_strict_reads_do_not_set_aside_and_print_nothing(capsys, _clean):
    with gate._strict_gate():
        with pytest.raises(gate.AdvancedInputGateMissingMinutes):
            gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}), _context())
    assert gate._GATE_STRICT.get() is False
    assert _lines(capsys) == [] and _clean == []


def test_above_the_valve_or_every_member_the_gate_blocks_as_before(capsys, _clean):
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,), LEN: (4,)}), _context())
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        gate.advanced_input_gate_identity(_GateDatabase(members=(AMT,), holes={AMT: (3,)}), _context())
    lines = _lines(capsys)
    assert [line["action"] for line in lines] == ["SYSTEMIC_REFUSED", "SYSTEMIC_REFUSED"]
    assert lines[0]["failed"] == 2 and lines[0]["members"] == 5 and lines[0]["systemic_limit"] == 1
    assert [fault["kind"] for fault in _clean] == ["TICKER_SET_ASIDE_SYSTEMIC"] * 2
    assert all(fault["severity"] == "ERROR" for fault in _clean)


def test_a_later_window_that_takes_the_member_again_reports_it_recovered(capsys, _clean):
    gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}, tickers={AMT: "AMT"}), _context())
    later = _context()
    later.window.window_id, later.window.cutoff = UUID(int=3), CUTOFF   # same reads, the next window
    gate.advanced_input_gate_identity(_GateDatabase(), later)
    gate.advanced_input_gate_identity(_GateDatabase(), later)
    lines = _lines(capsys)
    assert [line["action"] for line in lines] == ["SET_ASIDE", "RECOVERED"]
    assert lines[1]["items"] == [{"instrument_id": AMT, "ticker": "AMT"}]
    assert [fault["kind"] for fault in _clean] == ["MEMBER_SET_ASIDE", "MEMBER_RECOVERED"]


def test_a_member_missing_in_consecutive_windows_escalates(capsys, _clean):
    gate.advanced_input_gate_identity(_GateDatabase(holes={AMT: (3,)}), _context())
    later = _context()
    later.window.window_id = UUID(int=3)
    later.window.cutoff = CUTOFF + timedelta(minutes=5)
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        gate.advanced_input_gate_identity(
            _GateDatabase(holes={AMT: (3,)}, cutoff=later.window.cutoff),
            later,
        )
    assert [line["action"] for line in _lines(capsys)] == ["SET_ASIDE", "REPEATED_REFUSED"]
    assert _clean[-1]["kind"] == "TICKER_SET_ASIDE_SYSTEMIC"


# ----------------------------------------------------------------------------------------------- the gate stage's wait
def _waiting(monkeypatch, outcomes):
    calls = []

    def identity(_database, _context, **_scope):
        calls.append(gate._GATE_STRICT.get())
        outcome = outcomes[min(len(calls), len(outcomes)) - 1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(gate, "advanced_input_gate_identity", identity)
    clock = SimpleNamespace(now=CUTOFF, sleeps=[])

    def sleep(seconds):
        clock.sleeps.append(seconds)
        clock.now += timedelta(seconds=seconds)

    context = SimpleNamespace(window=SimpleNamespace(cutoff=CUTOFF, deadline=CUTOFF + timedelta(minutes=4)))
    return calls, clock, lambda: gate._gate_identity_waiting_for_empty_minutes(
        None, context, clock=lambda: clock.now, sleep=sleep)


MISSING = gate.AdvancedInputGateMissingMinutes({(AMT, CUTOFF - timedelta(minutes=2))})


def test_the_wait_reads_strictly_then_one_read_sets_the_member_aside(monkeypatch):
    monkeypatch.setenv("REALTIME_V2_CONFIRMED_EMPTY_MINUTES", "ON")
    monkeypatch.setenv("REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS", "6")
    calls, clock, run = _waiting(monkeypatch, [MISSING, MISSING, MISSING, MISSING, "a" * 64])
    assert run() == "a" * 64
    assert calls == [True, True, True, True, False] and sum(clock.sleeps) == 6


def test_a_record_seen_during_the_wait_passes_without_a_set_aside(monkeypatch):
    monkeypatch.setenv("REALTIME_V2_CONFIRMED_EMPTY_MINUTES", "ON")
    monkeypatch.setenv("REALTIME_V2_INPUT_GATE_EMPTY_MINUTE_WAIT_SECONDS", "75")
    calls, _clock, run = _waiting(monkeypatch, [MISSING, "b" * 64])
    assert run() == "b" * 64 and calls == [True, True]


def test_no_wait_configured_and_off_blocks_after_one_read_as_before(monkeypatch):
    calls, _clock, run = _waiting(monkeypatch, [MISSING, "a" * 64])
    assert run() == "a" * 64 and calls == [True, False]           # ON: the one read, then the set-aside read
    monkeypatch.setenv(SWITCH, "OFF")
    calls, _clock, run = _waiting(monkeypatch, [MISSING, "a" * 64])
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        run()
    assert calls == [True]


def test_the_runner_still_blocks_when_the_set_aside_read_refuses(monkeypatch):
    monkeypatch.setattr(gate, "V2StageDatabase", lambda *_a, **_k: None)
    _calls, _clock, _run = _waiting(monkeypatch, [MISSING])
    outcome = gate.advanced_equity_input_gate_runner(None)(
        SimpleNamespace(window=SimpleNamespace(cutoff=CUTOFF, deadline=CUTOFF + timedelta(minutes=4))))
    assert outcome.state == "BLOCKED_POLICY" and outcome.reason_codes == (gate.ADVANCED_INPUT_NOT_READY,)


def test_the_gate_runner_marks_an_isolated_window_degraded(monkeypatch):
    monkeypatch.setattr(gate, "V2StageDatabase", lambda *_a, **_k: None)
    monkeypatch.setattr(gate, "_gate_identity_waiting_for_empty_minutes", lambda *_a, **_k: "a" * 64)
    monkeypatch.setattr(gate, "five_minute_set_aside_instruments", lambda *_a, **_k: frozenset({AMT}))
    outcome = gate.advanced_equity_input_gate_runner(None)(_context())
    assert outcome.state == "COMPLETE"
    assert outcome.reason_codes == ("EQUITY_TICKER_SET_ASIDE",)


# -------------------------------------------------------------------------------------------------- 5m finalization
def test_finalization_leaves_out_the_set_aside_member_only(monkeypatch):
    def database(**holes):
        return _GateDatabase(holes=holes.get("holes"), barrier=True)

    assert gate.five_minute_set_aside_instruments(database(holes={AMT: (3,)}), _context()) == frozenset({AMT})
    assert gate.five_minute_set_aside_instruments(database(), _context()) == frozenset()
    assert gate.five_minute_set_aside_instruments(
        database(holes={AMT: (3,), LEN: (1,)}), _context()) == frozenset()          # systemic: as before
    assert gate.five_minute_set_aside_instruments(database(holes={AMT: (3,)}), _context("stages_v2")) == frozenset()
    assert gate.five_minute_set_aside_instruments(
        database(holes={AMT: (3,)}), _context(tier="MASSIVE_DEVELOPER")) == frozenset()
    monkeypatch.setenv(SWITCH, "OFF")
    database = _GateDatabase(holes={AMT: (3,)})
    assert gate.five_minute_set_aside_instruments(database, _context()) == frozenset() and database.cursors == []
    monkeypatch.setenv(SWITCH, "RECORD")
    database = _GateDatabase(holes={AMT: (3,)})
    assert gate.five_minute_set_aside_instruments(database, _context()) == frozenset()
    assert database.cursors == []


def test_an_opened_barrier_keeps_its_universe(monkeypatch):
    class Opened:
        def __init__(self, barrier_members, cohort_members):
            self.rows = [tuple((f"instrument:{member}:5m",) for member in barrier_members),
                         tuple((member,) for member in cohort_members)]
            self.statements = []

        def transaction(self, **_options):
            database = self

            class Cursor:
                def execute(self, statement, parameters=()):
                    database.statements.append((statement, parameters))

                def fetchall(self):
                    return database.rows.pop(0)

            return nullcontext(Cursor())

    database = Opened((SPY, 12, 13, LEN), (SPY, 12, 13, AMT, LEN))
    assert gate.five_minute_set_aside_instruments(database, _context()) == frozenset({AMT})
    barrier = uuid5(NAMESPACE_URL, f"stockscreener:equity-5m-finalizer:{UUID(int=2)}")
    assert database.statements[0][1] == (str(barrier),)
    assert gate.five_minute_set_aside_instruments(
        Opened((SPY, 12, 13, AMT, LEN), (SPY, 12, 13, AMT, LEN)), _context()) == frozenset()


def test_finalize_enqueues_without_the_set_aside_and_sweeps_every_member(monkeypatch):
    seen = {}

    class Database:
        def transaction(self, **_options):
            class Cursor:
                def execute(self, *_args):
                    pass

                def fetchall(self):
                    return [(SPY,), (AMT,), (LEN,)]

            return nullcontext(Cursor())

    monkeypatch.setattr(
        runners,
        "five_minute_set_aside_instruments",
        lambda _database, _context, **_scope: frozenset({AMT}),
    )
    monkeypatch.setattr(runners, "enqueue_five_minute_finalizer_jobs_cursor",
                        lambda _cursor, **scope: seen.setdefault("enqueued", scope["instrument_ids"]))
    monkeypatch.setattr(runners, "run_five_minute_finalizer_once",
                        lambda *_args, **_kwargs: SimpleNamespace(reason_codes=(), claimed=0))
    monkeypatch.setattr(runners, "evaluate_job_barrier_cursor", lambda *_args: SimpleNamespace(state="COMPLETE"))
    monkeypatch.setattr(runners, "sweep_missed_five_minute_windows",
                        lambda _database, **scope: seen.setdefault("swept", scope["instrument_ids"]) and 0)
    context = SimpleNamespace(
        plan=SimpleNamespace(cohort_id=UUID(int=1)), is_cancelled=lambda: False, started_at=CUTOFF,
        stage_run_id=UUID(int=7),
        window=SimpleNamespace(window_id=UUID(int=2), cutoff=CUTOFF),
    )
    assert runners.finalize_five_minute_inputs(Database(), context, build_id="b") == ("COMPLETE", ())
    assert seen["enqueued"] == (SPY, LEN) and seen["swept"] == (SPY, AMT, LEN)
    monkeypatch.setattr(
        runners,
        "five_minute_set_aside_instruments",
        lambda _database, _context, **_scope: frozenset(),
    )
    seen.clear()
    runners.finalize_five_minute_inputs(Database(), context, build_id="b")
    assert seen["enqueued"] == (SPY, AMT, LEN) == seen["swept"]


def test_the_materialize_stage_reads_the_gate_with_the_set_aside():
    tree = ast.parse(open(runners.__file__, encoding="utf-8").read())
    materialize = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "equity_materialize_runner"
    )
    calls = [
        node for node in ast.walk(materialize)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "advanced_input_gate_identity"
    ]
    assert len(calls) == 1
    assert {keyword.arg for keyword in calls[0].keywords} == {
        "session_close_work",
    }
    assert gate._GATE_STRICT.get() is False


def test_the_published_screening_row_is_marked_and_clean_payloads_stay_equal():
    from realtime.screening_projection import produce_realtime_screening
    from tests.realtime.test_screening_vertical_slice import screening_fixture

    inputs = screening_fixture()
    member = inputs.members[0]
    clean = produce_realtime_screening(inputs)
    empty = produce_realtime_screening(inputs, quality_by_instrument={})
    marked = produce_realtime_screening(
        inputs,
        quality_by_instrument={member["instrument_id"]: (rule.MEMBER_MINUTE_SET_ASIDE,)},
    )
    assert clean == empty
    marked_row = next(row.payload for row in marked.rows if row.ticker == member["ticker"])
    assert rule.MEMBER_MINUTE_SET_ASIDE in marked_row["quality"]
    assert all(
        row.payload == next(clean_row.payload for clean_row in clean.rows if clean_row.ticker == row.ticker)
        for row in marked.rows
        if row.ticker != member["ticker"]
    )


def test_exact_close_uses_explicit_session_close_work_identity(capsys, _clean):
    close = _context()
    close.window.cutoff = datetime(2026, 11, 24, 21, 0, tzinfo=UTC)
    ordinary = _GateDatabase(holes={AMT: (3,)}, cutoff=close.window.cutoff)
    digest = gate.advanced_input_gate_identity(
        ordinary,
        close,
        session_close_work=False,
    )
    assert len(digest) == 64
    (line,) = _lines(capsys)
    assert line["action"] == "SET_ASIDE"

    dedicated = _GateDatabase(holes={AMT: (3,)}, cutoff=close.window.cutoff)
    with pytest.raises(gate.AdvancedInputGateMissingMinutes):
        gate.advanced_input_gate_identity(
            dedicated,
            close,
            session_close_work=True,
        )
    assert gate.five_minute_set_aside_instruments(
        _GateDatabase(holes={AMT: (3,)}, barrier=True),
        close,
        session_close_work=True,
    ) == frozenset()
    assert _lines(capsys) == [] and [fault["kind"] for fault in _clean] == ["MEMBER_SET_ASIDE"]
