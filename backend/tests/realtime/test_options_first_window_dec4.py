"""r207 bind (Dec 4 2026), the Options scheduler's part of REALTIME_V3_OPTIONS_SESSION_BINDING (design 2.4 / 2.5, R3 on
fakes): the opening breadth pass (RECORD line / ON pass, once, idempotent, never a window gate) and the session's first
window cutoff O1 = min(O, capture review + 30 s) when the residents were live before the capture (RECORD line / ON).
OFF passes nothing: the cycle is r206 exactly. Windows 2..78 never change."""

import inspect
import logging
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

import realtime.advanced_options_continuous_scheduler as scheduler
import realtime.advanced_options_p8_production as production
import scripts.run_advanced_options_v3_production as production_script
from realtime.options_session_binding import (
    FIRST_WINDOW_RELEASE_AFTER_CAPTURE,
    OPTIONS_SESSION_BINDING_ENVIRONMENT as KEY,
    SessionBindingScheduler,
    opening_breadth_deadline,
    start_session_binding_scheduler,
)

UTC = timezone.utc
SESSION_DATE = date(2026, 12, 4)
E = datetime(2026, 12, 4, 14, 35, tzinfo=UTC)
REVIEWED = E + timedelta(seconds=71)            # 14:36:11 (Dec 1: 14:36:10.95)
TODAYS_O = E + timedelta(seconds=249)           # 14:39:09 (Dec 1: 14:39:09.34)
NOW = REVIEWED + timedelta(seconds=1)
OPEN = datetime(2026, 12, 4, 14, 30, tzinfo=UTC)
ACTIVATION_SEEN = OPEN + timedelta(seconds=145)   # 14:32:25: the scheduler's first cycle after the session row
GENERATION = UUID("50000000-0000-0000-0000-000000000001")
WINDOW_ID = UUID("70000000-0000-0000-0000-000000000001")


class _Cursor:
    def __init__(self, answers):
        self.answers = answers
        self.statements = []
        self._last = None

    def execute(self, sql, params=()):
        self.statements.append((sql, params))
        self._last = sql

    def _answer(self):
        for needle, value in self.answers.items():
            if needle in self._last:
                if isinstance(value, Exception):
                    raise value
                return value
        raise AssertionError(self._last)

    def fetchone(self):
        return self._answer()

    def fetchall(self):
        return self._answer()


class _Provider:
    def __init__(self, answers):
        self.cursor = _Cursor(answers)

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        yield SimpleNamespace(cursor=self.cursor)


def _registration(created_at, status="WRITING"):
    return {"FROM rt.advanced_journal_registry": (status, created_at)}


# --- the switch on the scheduler -----------------------------------------------------------------------------------

def test_off_passes_no_helper_and_record_or_on_pass_one():
    assert start_session_binding_scheduler("OFF") is None
    assert start_session_binding_scheduler("RECORD").mode == "RECORD"
    assert start_session_binding_scheduler("ON").mode == "ON"
    with pytest.raises(ValueError):
        SessionBindingScheduler("OFF")


def test_the_scheduler_service_refuses_an_invalid_value_at_start(monkeypatch):
    import scripts.run_advanced_options_v3_scheduler as service

    source = inspect.getsource(service.parse_args)
    assert 'options_session_binding_mode(service="SCHEDULER")' in source
    main = inspect.getsource(service.main)
    assert 'start_session_binding_scheduler(announce_options_session_binding("SCHEDULER"))' in main
    assert '"session_binding": session_binding' in main


# --- the opening breadth pass ------------------------------------------------------------------------------------------

def _opening(mode, *, sequence=0, error=None, checked=ACTIVATION_SEEN, receipt_waiting=False, created_at=None):
    answers = {"LEFT JOIN rt.advanced_options_downstream_heads": (
        error if error is not None else ("sid", checked - timedelta(seconds=3) if created_at is None else created_at,
                                         sequence))}
    runs = []
    helper = SessionBindingScheduler(mode)
    first = helper.opening(_Provider(answers), session_date=SESSION_DATE, checked=checked,
                           receipt_waiting=receipt_waiting,
                           run_breadth=lambda deadline: runs.append(deadline) or {"status": "COMPLETE",
                                                                                  "underlyings": 25})
    second = helper.opening(_Provider(answers), session_date=SESSION_DATE, checked=checked,
                            run_breadth=lambda deadline: runs.append(deadline))
    return first, second, runs


def test_record_logs_the_opening_breadth_once_and_calls_nothing(caplog):
    with caplog.at_level(logging.WARNING):
        first, second, runs = _opening("RECORD")
    assert first["status"] == "RECORD" and first["session_row_age_seconds"] == 3.0 and second is None and runs == []
    assert f"OPTIONS_OPENING_BREADTH_RECORD would_start={ACTIVATION_SEEN.isoformat()}" in caplog.text
    assert "provider_calls=0" in caplog.text


def test_on_runs_the_opening_breadth_once(caplog):
    with caplog.at_level(logging.WARNING):
        first, second, runs = _opening("ON")
    # the pass ends before the first Equity receipt can come (E:14:35 + 60 s - 5 s)
    assert first["status"] == "RAN" and first["breadth"]["underlyings"] == 25 and second is None
    assert runs == [OPEN + timedelta(minutes=5, seconds=55)]
    assert "OPTIONS_OPENING_BREADTH started=" in caplog.text


@pytest.mark.parametrize("mode", ("RECORD", "ON"))
def test_the_opening_breadth_is_skipped_once_a_window_is_attached(mode):
    first, _second, runs = _opening(mode, sequence=4)
    assert first["status"] == "SKIPPED_ALREADY_ATTACHED" and runs == []


def test_an_unreadable_head_is_read_again_next_cycle():
    """v2 (review Dec 3): the session is marked seen only after a successful read."""
    helper = SessionBindingScheduler("ON")
    runs = []
    bad = _Provider({"LEFT JOIN rt.advanced_options_downstream_heads": RuntimeError("db")})
    good = _Provider({"LEFT JOIN rt.advanced_options_downstream_heads": ("sid", ACTIVATION_SEEN, 0)})
    assert helper.opening(bad, session_date=SESSION_DATE, checked=ACTIVATION_SEEN,
                          run_breadth=lambda deadline: runs.append(deadline)) == {"status": "HEAD_UNREADABLE"}
    again = helper.opening(good, session_date=SESSION_DATE, checked=ACTIVATION_SEEN + timedelta(seconds=2),
                           run_breadth=lambda deadline: runs.append(deadline) or {"status": "COMPLETE"})
    assert again["status"] == "RAN" and len(runs) == 1
    assert helper.opening(good, session_date=SESSION_DATE, checked=ACTIVATION_SEEN,
                          run_breadth=lambda deadline: runs.append(deadline)) is None


def test_an_exception_anywhere_in_the_opening_hook_is_a_skip_not_a_cycle_error(caplog):
    with caplog.at_level(logging.WARNING):
        first, second, runs = _opening("ON", created_at="not a time")  # checked - row[1] raises
    assert first == {"status": "SKIPPED_HOOK_ERROR"} and second is None and runs == []
    assert "OPTIONS_OPENING_BREADTH skipped=HOOK_ERROR" in caplog.text


@pytest.mark.parametrize("mode", ("RECORD", "ON"))
def test_the_opening_pass_never_runs_with_an_equity_receipt_waiting(caplog, mode):
    with caplog.at_level(logging.WARNING):
        first, _second, runs = _opening(mode, receipt_waiting=True)
    assert runs == [] and first["skip_reason"] == "EQUITY_RECEIPT_WAITING"
    assert first["status"] == ("RECORD" if mode == "RECORD" else "SKIPPED_EQUITY_RECEIPT_WAITING")


@pytest.mark.parametrize(("seen", "expected"), (
    (OPEN + timedelta(seconds=145), OPEN + timedelta(minutes=5, seconds=55)),     # 14:32:25: before E:14:35's receipt
    (OPEN + timedelta(minutes=4, seconds=50), OPEN + timedelta(minutes=5, seconds=55)),  # 14:34:50: 65 s left
    (OPEN + timedelta(minutes=5, seconds=45), "NO_TIME_BEFORE_THE_NEXT_EQUITY_RECEIPT"),  # 14:35:45: 10 s left
    (OPEN + timedelta(minutes=6, seconds=30), "EQUITY_RECEIPT_DUE"),               # 14:36:30: E:14:35 may still come
    (OPEN + timedelta(minutes=8, seconds=30), OPEN + timedelta(minutes=10, seconds=55)),  # 14:38:30: until 14:40:55
))
def test_the_opening_pass_ends_before_the_next_equity_receipt(seen, expected):
    deadline, reason = opening_breadth_deadline(seen, OPEN)
    assert (deadline if reason is None else reason) == expected


def test_on_a_late_seen_session_row_skips_the_opening_pass():
    first, _second, runs = _opening("ON", checked=OPEN + timedelta(minutes=6, seconds=30))
    assert first["status"] == "SKIPPED_EQUITY_RECEIPT_DUE" and runs == []


def test_the_opening_pass_is_keyed_by_the_session_open_and_idempotent(monkeypatch):
    opened = datetime(2026, 12, 4, 14, 30, tzinfo=UTC)
    acquisition = SimpleNamespace(authority=SimpleNamespace(session_date=SESSION_DATE))
    state = SimpleNamespace(load_package=lambda: {"cohort": {"underlyings": ["SPY"]}},
                            load_acquisition_binding=lambda: acquisition)
    monkeypatch.setattr(scheduler, "PostgresContinuousSessionStateRepository", lambda *a, **k: state)
    captures = []
    monkeypatch.setattr(scheduler, "_capture_breadth",
                        lambda provider, **kwargs: captures.append(kwargs) or {"status": "COMPLETE"})
    fresh = scheduler._opening_breadth(
        _Provider({"FROM rt.option_breadth_captures": (0,)}), session_date=SESSION_DATE, api_key="k",
        clock=lambda: NOW, transport_factory=None)
    assert fresh == {"equity_cutoff": opened.isoformat(), "status": "COMPLETE"}
    (call,) = captures
    assert call["equity_cutoff"] == opened and call["acquisition"] is acquisition
    again = scheduler._opening_breadth(
        _Provider({"FROM rt.option_breadth_captures": (25,)}), session_date=SESSION_DATE, api_key="k",
        clock=lambda: NOW, transport_factory=None)
    assert again["status"] == "SKIPPED_ALREADY_CAPTURED" and len(captures) == 1


def test_a_failing_opening_pass_is_a_status_not_an_error(monkeypatch):
    monkeypatch.setattr(scheduler, "PostgresContinuousSessionStateRepository",
                        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("no session")))
    result = scheduler._opening_breadth(_Provider({}), session_date=SESSION_DATE, api_key="k", clock=lambda: NOW,
                                        transport_factory=None)
    assert result["status"] == "FAILED" and "no session" in result["reason"]


# --- the first window cutoff -------------------------------------------------------------------------------------------

def _first(mode, *, registered_at, status="WRITING", options_cutoff=TODAYS_O, now=NOW, authorized=(),
           capture_started=REVIEWED - timedelta(seconds=1)):
    answers = _registration(registered_at, status) if registered_at is not None else {
        "FROM rt.advanced_journal_registry": None}
    return SessionBindingScheduler(mode).first_window_cutoff(
        _Provider(answers), journal_generation=GENERATION, capture_started=capture_started, observed=REVIEWED,
        options_cutoff=options_cutoff, now=now, authorized_cutoffs=authorized)


def test_record_keeps_todays_o_and_says_what_on_would_do(caplog):
    with caplog.at_level(logging.WARNING):
        chosen, evidence = _first("RECORD", registered_at=REVIEWED + timedelta(seconds=19))  # registered at the attach
    assert chosen == TODAYS_O and evidence["residents_live"] is False
    assert evidence["would_cutoff"] == (REVIEWED + FIRST_WINDOW_RELEASE_AFTER_CAPTURE).isoformat()
    assert evidence["gain_seconds"] == 148.0
    assert "OPTIONS_FIRST_WINDOW_RECORD mode=RECORD" in caplog.text and "residents_live=false" in caplog.text


def test_record_with_live_residents_still_keeps_todays_o():
    chosen, evidence = _first("RECORD", registered_at=REVIEWED - timedelta(minutes=4))
    assert chosen == TODAYS_O and evidence["residents_live"] is True and "applied" not in evidence


def test_on_with_live_residents_releases_the_first_window_30_s_after_the_capture():
    chosen, evidence = _first("ON", registered_at=REVIEWED - timedelta(minutes=4))
    assert chosen == REVIEWED + timedelta(seconds=30) and evidence["applied"] == "YES"
    # the authority inequalities: prepared_at (review) < O1 <= E + 300 and O1 <= today's O
    assert REVIEWED < chosen <= E + timedelta(seconds=300) and chosen <= TODAYS_O


@pytest.mark.parametrize(("kwargs", "applied"), (
    ({"registered_at": REVIEWED + timedelta(seconds=19)}, "NO_RESIDENTS_NOT_LIVE"),   # registered at the attach
    ({"registered_at": None}, "NO_RESIDENTS_NOT_LIVE"),                                 # no registration
    ({"registered_at": REVIEWED - timedelta(minutes=4), "status": "PENDING"}, "NO_RESIDENTS_NOT_LIVE"),
    ({"registered_at": REVIEWED - timedelta(minutes=4), "options_cutoff": REVIEWED + timedelta(seconds=20)},
     "NO_NOT_EARLIER"),
    ({"registered_at": REVIEWED - timedelta(minutes=4), "now": REVIEWED + timedelta(seconds=26)}, "NO_TOO_CLOSE"),
))
def test_on_keeps_todays_o_otherwise(kwargs, applied):
    chosen, evidence = _first("ON", **kwargs)
    assert chosen == kwargs.get("options_cutoff", TODAYS_O) and evidence["applied"] == applied


def test_on_a_retry_reuses_the_stored_early_cutoff():
    stored = REVIEWED + timedelta(seconds=30)
    chosen, evidence = _first("ON", registered_at=None, authorized=(stored,), now=stored + timedelta(seconds=1))
    assert chosen == stored and evidence["applied"] == "YES_STORED"


def test_an_exception_anywhere_in_the_first_window_hook_keeps_todays_o(caplog):
    with caplog.at_level(logging.WARNING):
        chosen, evidence = _first("ON", registered_at="not a time")  # registration[1] <= capture_started raises
    assert chosen == TODAYS_O and evidence["status"] == "SKIPPED_HOOK_ERROR"
    assert "OPTIONS_FIRST_WINDOW_RECORD mode=ON skipped=HOOK_ERROR" in caplog.text


def test_an_unreadable_registration_is_not_live():
    chosen, evidence = SessionBindingScheduler("ON").first_window_cutoff(
        _Provider({"FROM rt.advanced_journal_registry": RuntimeError("db")}), journal_generation=GENERATION,
        capture_started=REVIEWED, observed=REVIEWED, options_cutoff=TODAYS_O, now=NOW)
    assert chosen == TODAYS_O and evidence["residents_live"] is False


# --- the cycle on fakes ------------------------------------------------------------------------------------------------

def _cycle(monkeypatch, session_binding, *, bindings=(), receipt=True, registered_at=REVIEWED - timedelta(minutes=4),
           now=NOW):
    receipt_row = (str(uuid4()), E, E + timedelta(seconds=18), "a" * 64) if receipt else None
    answers = {
        "SELECT desired_cohort_id::text FROM rt.advanced_options_continuous_sessions": ("cohort",),
        "FROM rt.cycle_receipts": receipt_row,
        "LEFT JOIN rt.advanced_options_downstream_heads": ("sid", NOW - timedelta(minutes=4), len(bindings)),
        "SELECT options_cutoff FROM rt.advanced_options_window_cycle_authorizations": [],
        "FROM rt.advanced_journal_registry": ("WRITING", registered_at),
        "FROM rt.option_breadth_captures": (0,),
    }
    acquisition = SimpleNamespace(
        authority=SimpleNamespace(acquisition_stop=E + timedelta(hours=6), authorization_id=uuid4(),
                                  journal_generation=GENERATION, session_date=SESSION_DATE),
        contract_tickers=("O:SPY261204C00690000",),
    )
    attached = []
    state = SimpleNamespace(
        load_package=lambda: {"authorization_reference": "ref"}, load_bundle_document=lambda: {},
        load_preopen_session_binding=lambda bundle: "session", load_downstream_bindings=lambda session: bindings,
        load_acquisition_binding=lambda: acquisition, attach_downstream_binding=lambda s, d: attached.append(d),
    )
    seen = SimpleNamespace(authorized=[], bound=[], built=[], breadth=[])
    clock_values = iter([now] * 50)
    capture = SimpleNamespace(selection=SimpleNamespace(reviewed_at=REVIEWED, selected=(), valid_until=TODAYS_O,
                                                        policy=SimpleNamespace(maximum_snapshot_age_seconds=300)),
                              evidence={"selection_sha256": "s" * 64})

    class Factory:
        production_binding_payload = {"p": 1}

        def __init__(self, *_args):
            pass

        def bind_continuous_selection(self, **kwargs):
            seen.bound.append(kwargs)
            return SimpleNamespace(history=SimpleNamespace(binding_sha256="h" * 64))

        def persist_selection_cursor(self, *_args, **_kwargs):
            pass

    def authorize(arguments, **_kwargs):
        seen.authorized.append(arguments)
        return {"window_id": str(WINDOW_ID), "window_cycle_authorization_sha256": "w" * 64,
                "publication_authorization_reference": "pub"}

    def build(**kwargs):
        seen.built.append(kwargs)
        return SimpleNamespace(sequence=kwargs["sequence"], binding_sha256="d" * 64)

    monkeypatch.setattr(scheduler, "PostgresContinuousSessionStateRepository", lambda *a, **k: state)
    monkeypatch.setattr(scheduler, "_scheduler_budget", lambda *a, **k: "budget")
    monkeypatch.setattr(scheduler, "_capture", lambda *a, **k: capture)
    monkeypatch.setattr(scheduler, "p8_options_cycle_cutoff_from_capture", lambda *a, **k: TODAYS_O)
    monkeypatch.setattr(production_script, "_authorize_window", authorize)
    monkeypatch.setattr(scheduler, "load_advanced_options_equity_input_binding_cursor",
                        lambda *_a: SimpleNamespace(binding_sha256="q" * 64))
    monkeypatch.setattr(scheduler, "_P8ProductionCapture", Factory)
    monkeypatch.setattr(scheduler, "build_p8_downstream_binding", build)
    monkeypatch.setattr(scheduler, "_capture_breadth",
                        lambda provider, **kwargs: seen.breadth.append(kwargs) or {"status": "COMPLETE"})
    monkeypatch.setattr(scheduler, "quiet_contract_count", lambda *a, **k: 0)
    kwargs = {} if session_binding is None else {"session_binding": session_binding}
    seen.result = scheduler._run_schedule_cycle(
        _Provider(answers), session_date=SESSION_DATE, api_key="k", clock=lambda: next(clock_values),
        transport_factory=None, **kwargs)
    return seen


def test_off_cycle_is_r206(monkeypatch):
    seen = _cycle(monkeypatch, None)
    assert seen.result["status"] == "ATTACHED" and "first_window" not in seen.result
    assert seen.authorized[0].options_cutoff == TODAYS_O and seen.built[0]["options_cutoff"] == TODAYS_O
    assert "options_cutoff_ceiling" not in seen.bound[0] and len(seen.breadth) == 1


def test_record_cycle_keeps_todays_o_and_reports_the_first_window(monkeypatch):
    seen = _cycle(monkeypatch, SessionBindingScheduler("RECORD"))
    assert seen.authorized[0].options_cutoff == TODAYS_O and "options_cutoff_ceiling" not in seen.bound[0]
    assert seen.result["first_window"]["mode"] == "RECORD" and seen.result["first_window"]["residents_live"] is True
    assert seen.result["options_cutoff"] == TODAYS_O.isoformat()


def test_on_cycle_authorizes_binds_and_attaches_the_early_first_window(monkeypatch):
    seen = _cycle(monkeypatch, SessionBindingScheduler("ON"))
    o1 = REVIEWED + timedelta(seconds=30)
    assert seen.authorized[0].options_cutoff == o1
    assert seen.authorized[0].window_deadline == o1 + timedelta(seconds=300)
    assert seen.bound[0]["options_cutoff_ceiling"] == o1 and seen.built[0]["options_cutoff"] == o1
    assert seen.result["first_window"]["applied"] == "YES" and seen.result["options_cutoff"] == o1.isoformat()


@pytest.mark.parametrize("mode", ("RECORD", "ON"))
def test_windows_after_the_first_never_change(monkeypatch, mode):
    previous = SimpleNamespace(finalized_cutoff=E - timedelta(minutes=5), sequence=1, binding_sha256="p" * 64)
    seen = _cycle(monkeypatch, SessionBindingScheduler(mode), bindings=(previous,))
    assert seen.authorized[0].options_cutoff == TODAYS_O and "first_window" not in seen.result
    assert "options_cutoff_ceiling" not in seen.bound[0]


def test_on_cycle_with_residents_not_live_keeps_todays_o(monkeypatch):
    seen = _cycle(monkeypatch, SessionBindingScheduler("ON"), registered_at=REVIEWED + timedelta(seconds=19))
    assert seen.authorized[0].options_cutoff == TODAYS_O and "options_cutoff_ceiling" not in seen.bound[0]
    assert seen.result["first_window"]["applied"] == "NO_RESIDENTS_NOT_LIVE"


@pytest.mark.parametrize(("mode", "status"), ((None, None), ("RECORD", "RECORD"), ("ON", "RAN")))
def test_before_the_first_equity_window_the_opening_breadth_rides_on_the_waiting_result(monkeypatch, mode, status):
    seen = _cycle(monkeypatch, None if mode is None else SessionBindingScheduler(mode), receipt=False,
                  now=ACTIVATION_SEEN)
    if mode is None:
        assert seen.result == {"status": "WAITING_FOR_MATERIALIZED_E"} and seen.breadth == []
    else:
        assert seen.result["status"] == "WAITING_FOR_MATERIALIZED_E"
        assert seen.result["opening_breadth"]["status"] == status
        assert len(seen.breadth) == (1 if mode == "ON" else 0)
        if mode == "ON":
            assert seen.breadth[0]["until"] == OPEN + timedelta(minutes=5, seconds=55)
            assert seen.breadth[0]["equity_cutoff"] == OPEN


def test_on_a_scheduler_restart_with_a_receipt_waiting_captures_first_and_skips_the_opening_pass(monkeypatch):
    seen = _cycle(monkeypatch, SessionBindingScheduler("ON"))
    assert seen.result["status"] == "ATTACHED" and len(seen.breadth) == 1  # the window's own pass only
    assert "until" not in seen.breadth[0] or seen.breadth[0]["until"] is None


def test_capture_breadth_honours_until(monkeypatch):
    calls = []
    monkeypatch.setattr(scheduler, "_breadth_spots", lambda *a: {})
    monkeypatch.setattr(scheduler.breadth_capture, "capture_options_breadth",
                        lambda provider, **kwargs: calls.append(kwargs) or {"status": "COMPLETE"})
    acquisition = SimpleNamespace(authority=SimpleNamespace(
        acquisition_stop=E + timedelta(hours=6), session_date=SESSION_DATE, cohort_id=uuid4()))
    package = {"cohort": {"underlyings": ["SPY"]}, "authorization_reference": "ref"}
    transport = lambda *a, **k: "transport"  # noqa: E731
    until = ACTIVATION_SEEN + timedelta(seconds=40)
    scheduler._capture_breadth(None, package=package, acquisition=acquisition, equity_cutoff=OPEN, api_key="k",
                               clock=lambda: ACTIVATION_SEEN, transport_factory=transport, until=until)
    scheduler._capture_breadth(None, package=package, acquisition=acquisition, equity_cutoff=OPEN, api_key="k",
                               clock=lambda: ACTIVATION_SEEN, transport_factory=transport)
    assert calls[0]["deadline"] == until
    assert calls[1]["deadline"] == ACTIVATION_SEEN + timedelta(seconds=scheduler.BREADTH_SECONDS)


def test_the_production_binding_takes_the_ceiling_only_when_given():
    binding_source = inspect.getsource(production._P8ProductionCapture._binding)
    assert 'ceiling = getattr(continuous, "options_cutoff_ceiling", None)' in binding_source
    assert "cycle_cutoff = min(cycle_cutoff, ceiling)" in binding_source
    bind_source = inspect.getsource(production._P8ProductionCapture.bind_continuous_selection)
    assert "options_cutoff_ceiling=None" in bind_source
    assert "if options_cutoff_ceiling is not None:" in bind_source


def test_the_key_is_not_read_by_the_cycle_itself(monkeypatch):
    monkeypatch.setenv(KEY, "MAYBE")  # the cycle gets the helper object; the service read the key at its start
    seen = _cycle(monkeypatch, None)
    assert seen.result["status"] == "ATTACHED"
