"""P0-4 (fix session Nov 28): REALTIME_V3_NATIVE_REPLAY_PIN and the window-level ending of a native replay divergence.

The DB-backed reproduction of the Nov 27 E:15:25 race (real loader, a requeued bar committed between the PLAN read
and the replay) is test_native_replay_pin_p04_v2_db.py; these are the pieces without a database."""
from __future__ import annotations

import inspect
import json
import threading
from dataclasses import replace
from datetime import timedelta
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest

from realtime import advanced_options_p8_production as production
from realtime.advanced_options_equity_input import (
    initial_advanced_options_equity_context_requirements,
    load_advanced_options_equity_context_cursor,
)
from realtime.advanced_options_native_loader import (
    advanced_options_native_input_plan_payload,
    freeze_advanced_options_native_input_plan,
)
from realtime.advanced_options_native_replay_pin import (
    NATIVE_INPUT_REPLAY_DIVERGED,
    NATIVE_REPLAY_DIVERGED_MESSAGE,
    NATIVE_REPLAY_PIN_RECORD_EVENT,
    NATIVE_REPLAY_PIN_SETTING,
    NativeReplayPinMode,
    frozen_pin,
    is_native_replay_divergence,
    native_replay_pin_mode,
    record_pin_difference,
)
from realtime.advanced_options_rolling_state import AdvancedOptionsWindowRetryDiverged
from realtime.preflight import DetectorFamily
from tests.realtime.test_advanced_options_equity_input import (  # noqa: F401 - the autouse history fake
    _Cursor,
    _dependencies,
    history_resolver,
)
from tests.realtime.test_advanced_options_native_loader import _plan, _preflight
from tests.realtime.test_advanced_options_window_tolerance import _window_role


# --- the switch ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("raw", "mode"), (
    (None, NativeReplayPinMode.OFF), ("", NativeReplayPinMode.OFF), ("  ", NativeReplayPinMode.OFF),
    ("off", NativeReplayPinMode.OFF), ("Record", NativeReplayPinMode.RECORD), (" ON ", NativeReplayPinMode.ON),
))
def test_the_switch_reads_off_record_on(raw, mode):
    environ = {} if raw is None else {NATIVE_REPLAY_PIN_SETTING: raw}
    assert native_replay_pin_mode(environ) is mode


@pytest.mark.parametrize("raw", ("1", "TRUE", "PIN", "ON;"))
def test_an_invalid_value_raises(raw):
    with pytest.raises(ValueError, match=NATIVE_REPLAY_PIN_SETTING):
        native_replay_pin_mode({NATIVE_REPLAY_PIN_SETTING: raw})


def test_the_window_service_refuses_an_invalid_value_at_its_start():
    from scripts import run_advanced_options_v3_production as script

    source = inspect.getsource(script)
    assert "native_replay_pin_mode()" in source
    assert source.index("native_replay_pin_mode()") < source.index("if kind in (AdvancedOptionsProcessKind.MARKET_STATE")


# --- the divergence is recognised exactly -------------------------------------------------------------------------------

def test_only_the_loader_divergence_is_recognised():
    assert is_native_replay_divergence(ValueError(NATIVE_REPLAY_DIVERGED_MESSAGE))
    assert not is_native_replay_divergence(ValueError(NATIVE_REPLAY_DIVERGED_MESSAGE + "!"))
    assert not is_native_replay_divergence(ValueError("Advanced Options input-ready replay diverged from frozen PLAN"))
    assert not is_native_replay_divergence(AdvancedOptionsWindowRetryDiverged(NATIVE_REPLAY_DIVERGED_MESSAGE))
    assert not is_native_replay_divergence(RuntimeError(NATIVE_REPLAY_DIVERGED_MESSAGE))


def test_the_loader_raises_the_same_text_as_before():
    from realtime import advanced_options_native_loader as loader

    source = inspect.getsource(loader.assemble_advanced_options_native_inputs_cursor)
    assert "raise ValueError(NATIVE_REPLAY_DIVERGED_MESSAGE)" in source
    assert NATIVE_REPLAY_DIVERGED_MESSAGE == "native input replay diverged from frozen PLAN"


# --- the pin travels with the frozen PLAN, outside its identity -----------------------------------------------------------

def test_the_pin_is_not_part_of_the_plan_identity():
    plan = _plan()
    pin = ((("O3", "f" * 64, "SPY"), (("5d6e", plan.cutoff, plan.cutoff),)),)
    plain = freeze_advanced_options_native_input_plan(plan, _preflight(plan))
    pinned = freeze_advanced_options_native_input_plan(plan, replace(_preflight(plan), equity_context_pin=pin))

    assert plain.equity_context_pin is None and pinned.equity_context_pin == pin
    assert (pinned.plan_id, pinned.plan_sha256) == (plain.plan_id, plain.plan_sha256)
    assert pinned == plain
    assert advanced_options_native_input_plan_payload(pinned) == advanced_options_native_input_plan_payload(plain)
    assert "equity_context_pin" not in repr(pinned)


# --- the context read: capture and pinned read ----------------------------------------------------------------------------

class _LateBarCursor(_Cursor):
    """The fake known-by read of test_advanced_options_equity_input, with the oldest of the last three 5m bars of SPY
    missing until `requeued`, and the pinned primary-key read answered from the rows the known-by read returned."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.requeued = False
        self.seen = {}
        self.known_by_reads = 0
        self.pinned_reads = 0

    def fetchall(self):
        if "JOIN unnest(%s::uuid[],%s::timestamptz[])" in self.query:
            self.pinned_reads += 1
            ids, observed = self.parameters
            rows = [self.seen[(value, at)] for value, at in zip(ids, observed) if (value, at) in self.seen]
            return sorted(rows, key=lambda row: (row["bar_end"], row["bar_revision_id"]))
        rows = super().fetchall()
        if "WITH candidate AS" in self.query:
            self.known_by_reads += 1
            for row in rows:  # one stable revision id per bar (the parent draws a new one per read)
                security = self.securities_by_instrument[row["instrument_id"]]
                row["bar_revision_id"] = str(uuid5(NAMESPACE_URL, f"{security}:{self.parameters['interval']}:"
                                                                  f"{row['bar_end'].isoformat()}"))
            if self.parameters["interval"] == "5m" and not self.requeued:
                cutoff = self.parameters["end"]
                spy = [key for key, value in self.securities_by_instrument.items()
                       if value == "55555555-5555-4555-8555-555555555555"]
                rows = [row for row in rows
                        if not (row["instrument_id"] in spy and row["bar_end"] == cutoff - timedelta(minutes=10))]
            for row in rows:
                self.seen[(row["bar_revision_id"], row["observed_at"])] = row
        return rows


_HISTORY_COHORT = uuid5(NAMESPACE_URL, "p04-history-cohort")


def _contexts(cursor, binding, equity, **kwargs):
    return load_advanced_options_equity_context_cursor(
        cursor,
        equity_plan=equity,
        history_source_cohort_id=_HISTORY_COHORT,
        equity_cutoff=binding.equity_cutoff,
        requirements=initial_advanced_options_equity_context_requirements(),
        underlyings=("QQQ", "SPY"),
        **kwargs,
    )


def _reasons(contexts):
    return {row.lane.value: row.reason_codes for row in contexts}


def test_capture_keeps_every_live_key_and_changes_nothing():
    equity, binding = _dependencies()
    plain = _contexts(_LateBarCursor(), binding, equity)
    captured = {}
    kept = _contexts(_LateBarCursor(), binding, equity, live_rows_out=captured)

    assert _reasons(plain) == _reasons(kept)
    assert [row.membership_sha256 for row in plain] != [] and all(
        len(a.members) == len(b.members) for a, b in zip(plain, kept)
    )
    # O3 (3 x 5m), OS1 (2 x 5m) and OS2 (3 x 5m), each for QQQ and SPY; the history (1d) context is not pinned.
    assert sorted((key[0], key[2]) for key in captured) == sorted(
        (lane, ticker) for lane in ("O3", "OS1", "OS2") for ticker in ("QQQ", "SPY")
    )
    o3_spy = captured[("O3", initial_advanced_options_equity_context_requirements()[0].requirement_sha256, "SPY")]
    # The last three final bars by the cutoff, the lost one missing: not consecutive, so the lane's check fails.
    assert [member[2] for member in o3_spy] == [
        binding.equity_cutoff - timedelta(minutes=minutes) for minutes in (15, 5, 0)
    ]
    assert "O3_SPY_E_CONTEXT_INCOMPLETE" in _reasons(plain)["O3"]
    assert "OS2_SPY_E_CONTEXT_INCOMPLETE" in _reasons(plain)["OS2"]
    assert _reasons(plain)["OS1"] == ()


def test_a_replay_with_the_pin_reads_the_plan_rows_after_the_requeue():
    equity, binding = _dependencies()
    cursor = _LateBarCursor()
    captured = {}
    planned = _contexts(cursor, binding, equity, live_rows_out=captured)
    cursor.requeued = True  # the swept bar is committed after the PLAN read
    unpinned = _contexts(cursor, binding, equity)
    reads_before = cursor.known_by_reads
    replay_rows = {}
    pinned = _contexts(cursor, binding, equity, live_rows_pin=dict(frozen_pin(captured)), live_rows_out=replay_rows)

    assert _reasons(unpinned)["O3"] == () and _reasons(unpinned)["OS2"] == ()  # today's replay sees the bar
    assert [(row.lane, row.reason_codes, row.membership_sha256, row.members) for row in pinned] == [
        (row.lane, row.reason_codes, row.membership_sha256, row.members) for row in planned
    ]
    assert replay_rows == captured
    assert cursor.pinned_reads == len(captured)
    # Only the history reads (not pinned) went to the known-by read; no live (5m) known-by read in the pinned replay.
    assert cursor.known_by_reads == reads_before


# --- the RECORD line ----------------------------------------------------------------------------------------------------

def test_record_names_the_differing_keys_only_when_they_differ(capsys):
    equity, binding = _dependencies()
    cursor = _LateBarCursor()
    captured = {}
    _contexts(cursor, binding, equity, live_rows_out=captured)
    plan = replace(_plan(), equity_context_pin=frozen_pin(captured))

    assert record_pin_difference(plan, dict(captured)) == 0
    assert capsys.readouterr().out == ""

    cursor.requeued = True
    replay = {}
    _contexts(cursor, binding, equity, live_rows_out=replay)
    assert record_pin_difference(plan, replay) == 2
    line = json.loads(capsys.readouterr().out.strip()[len(NATIVE_REPLAY_PIN_RECORD_EVENT) + 1:])
    assert line["lanes"] == ["O3", "OS2"] and line["tickers"] == ["SPY"]
    assert line["applied"] is False and line["mode"] == "RECORD"
    assert all(len(row["replay_added"]) == 1 for row in line["differences"])


def test_record_never_raises(capsys):
    assert record_pin_difference(object(), {"x": 1}) == 0
    assert "NATIVE_REPLAY_PIN_RECORD_FAILED" in capsys.readouterr().out


# --- the window role: a divergence ends the window, not the role ----------------------------------------------------------

def _run(monkeypatch, error):
    stopped = threading.Event()
    attempts, failed = [], []

    def serial(**_kwargs):
        attempts.append(1)
        stopped.set()
        raise error

    def fail(**kwargs):
        failed.append(kwargs)
        return {"status": "FINISHED", "window_state": "FAILED",
                "reason_codes": list(kwargs.get("reason_codes", ("WINDOW_RETRY_DIVERGED",)))}

    monkeypatch.setattr(production, "fail_v3_window_attempt", fail)
    return _window_role(monkeypatch, serial)(stopped), attempts, failed


def test_a_native_replay_divergence_ends_the_window_and_the_role_goes_on(monkeypatch, capsys):
    result, attempts, failed = _run(monkeypatch, ValueError(NATIVE_REPLAY_DIVERGED_MESSAGE))

    assert result["status"] == "COMPLETE" and len(attempts) == 1
    assert failed[0]["reason"] == NATIVE_REPLAY_DIVERGED_MESSAGE
    assert failed[0]["reason_codes"] == (NATIVE_INPUT_REPLAY_DIVERGED,)
    window = next(iter(result["windows"].values()))
    assert (window["window_state"], window["reason_codes"]) == ("FAILED", [NATIVE_INPUT_REPLAY_DIVERGED])
    captured = capsys.readouterr()
    faults = [json.loads(line[len("FAULT "):]) for line in captured.err.splitlines() if line.startswith("FAULT ")]
    assert [(row["kind"], row["action"], row["severity"]) for row in faults] == [
        ("WINDOW_ENDED", "WINDOW_FAILED_HOLD_RELEASED", "DEGRADED"),
    ]
    attempt_lines = [json.loads(line) for line in captured.out.splitlines() if '"advanced_options_window_attempt"' in line]
    assert [(row["status"], row["window_state"], row["reason_codes"]) for row in attempt_lines] == [
        ("FINISHED", "FAILED", [NATIVE_INPUT_REPLAY_DIVERGED]),
    ]


@pytest.mark.parametrize("error", (
    ValueError("Advanced Options native input PLAN changed"),
    ValueError("Advanced Options input-ready replay diverged from frozen PLAN"),
))
def test_any_other_value_error_still_ends_the_role(monkeypatch, error):
    with pytest.raises(ValueError) as raised:
        _run(monkeypatch, error)
    assert raised.value is error


def test_the_retry_divergence_path_is_unchanged(monkeypatch):
    result, _attempts, failed = _run(monkeypatch, AdvancedOptionsWindowRetryDiverged("persisted rolling checkpoint conflicts"))
    assert "reason_codes" not in failed[0]
    assert next(iter(result["windows"].values()))["window_state"] == "FAILED"


def test_detector_family_values_name_the_pin_keys():
    # The pin key is (lane value, requirement sha256, ticker); the RECORD line's lanes are these values.
    assert {row.lane for row in initial_advanced_options_equity_context_requirements()} == {
        DetectorFamily.O3, DetectorFamily.OS1, DetectorFamily.OS2,
    }
