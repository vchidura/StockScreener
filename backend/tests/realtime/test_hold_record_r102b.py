"""G102 R102 follow-up (Nov 19 night): REALTIME_V3_RESIDENT_HOLD_RECORD on the market-state and flow roles (OFF / RECORD).

Nov 19 E:18:00: the barrier was 19,724,996 at every refresh after 18:05:00.030 and E:18:00 was the first open window, yet
market-state processed past it at about 18:05:02.7-18:05:34 while flow stayed on it; the hold each role applied was never
logged. RECORD logs the hold's transitions and a consumer past the limit it applies (one FAULT per target window)."""

import json
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest

import realtime.advanced_options_p8_roles as roles
from realtime.advanced_options_hold_record import (
    CONSUMER_PAST_HOLD,
    RESIDENT_HOLD_RECORD_EVENT,
    RESIDENT_HOLD_RECORD_SETTING,
    ResidentHoldRecorder,
    resident_hold_record_mode,
)
from realtime.advanced_options_resident_barrier import ResidentConsumerHold
from realtime.fault_journal import parse_fault_line

UTC = timezone.utc
E1800 = UUID("d6bc781e-60c0-5d42-a5a5-02a66343a295")
E1805 = UUID("4429ea6e-05a2-54a3-9189-5505bbb0887e")
CUTOFF = datetime(2026, 11, 19, 18, 5, tzinfo=UTC)


def _hold(window=E1800, cutoff=CUTOFF, raw=11_330_748, event=19_724_996):
    return ResidentConsumerHold(equity_cutoff=cutoff - timedelta(minutes=5), target_window_id=window, cutoff=cutoff,
                                deadline=cutoff + timedelta(minutes=5), raw_offset=raw, normalized_offset=event)


class _Clock:
    def __init__(self, at):
        self.at = at

    def __call__(self):
        return self.at


def _lines(capsys, prefix=RESIDENT_HOLD_RECORD_EVENT):
    return [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().err.splitlines()
            if line.startswith(prefix + " ")]


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(RESIDENT_HOLD_RECORD_SETTING, raising=False)


def test_switch_values_and_loud_failure():
    assert resident_hold_record_mode({}) == "OFF"
    assert resident_hold_record_mode({RESIDENT_HOLD_RECORD_SETTING: " "}) == "OFF"
    assert resident_hold_record_mode({RESIDENT_HOLD_RECORD_SETTING: " record "}) == "RECORD"
    for bad in ("ON", "YES", "1", "TRUE"):
        with pytest.raises(ValueError, match=RESIDENT_HOLD_RECORD_SETTING):
            resident_hold_record_mode({RESIDENT_HOLD_RECORD_SETTING: bad})


@pytest.mark.parametrize("kind", ("MARKET_STATE", "FLOW"))
def test_role_service_refuses_to_start_with_an_invalid_value(monkeypatch, kind):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, "ON")
    with pytest.raises(ValueError, match=RESIDENT_HOLD_RECORD_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, "RECORD")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_role_gets_a_recorder_only_in_record_with_a_hold(monkeypatch):
    assert roles._resident_hold_recorder("MARKET_STATE", object()) is None  # OFF: nothing runs
    monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, "RECORD")
    assert roles._resident_hold_recorder("MARKET_STATE", None) is None  # no hold (V4 catalog): nothing to record
    recorder = roles._resident_hold_recorder("FLOW", object())
    assert isinstance(recorder, ResidentHoldRecorder) and recorder.role == "FLOW" and recorder.active
    monkeypatch.setenv(RESIDENT_HOLD_RECORD_SETTING, "bad")
    with pytest.raises(ValueError, match=RESIDENT_HOLD_RECORD_SETTING):
        roles._resident_hold_recorder("MARKET_STATE", object())


def test_off_records_nothing(capsys):
    recorder = ResidentHoldRecorder("MARKET_STATE", mode="OFF")
    assert recorder.observe(_hold()) is None and recorder.observe(None) is None
    assert recorder.check_consumer(_hold(), normalized_offset=19_750_811) is False
    assert capsys.readouterr().err == "" and recorder.lines == 0


def test_transitions_before_and_after_the_cutoff(capsys):
    clock = _Clock(CUTOFF - timedelta(seconds=30))
    recorder = ResidentHoldRecorder("MARKET_STATE", mode="RECORD", clock=clock)
    assert recorder.observe(_hold(event=19_700_000)) == "TARGET"  # first hold
    assert recorder.observe(_hold(event=19_700_000)) is None  # unchanged
    assert recorder.observe(_hold(event=19_710_000)) is None  # before the cutoff the barrier follows the newest event
    clock.at = CUTOFF + timedelta(seconds=1)
    assert recorder.observe(_hold()) == "MOVED_AFTER_CUTOFF"  # fixed at the barrier
    assert recorder.observe(_hold()) is None
    assert recorder.observe(_hold(event=19_725_577)) == "MOVED_AFTER_CUTOFF"  # what Nov 19 needs to see
    assert recorder.observe(None) == "NONE"
    assert recorder.observe(None) is None
    assert recorder.observe(_hold()) == "RESUMED"
    assert recorder.observe(_hold(window=E1805, cutoff=datetime(2026, 11, 19, 18, 8, 19, tzinfo=UTC),
                                  event=19_890_094)) == "TARGET"
    lines = _lines(capsys)
    assert [line["event"] for line in lines] == ["TARGET", "MOVED_AFTER_CUTOFF", "MOVED_AFTER_CUTOFF", "NONE", "RESUMED",
                                                 "TARGET"]
    assert lines[0]["previous"] is None and lines[0]["role"] == "MARKET_STATE"
    assert lines[2]["previous"]["normalized_offset"] == 19_724_996 and lines[2]["hold"]["normalized_offset"] == 19_725_577
    assert lines[3]["hold"] is None and lines[4]["previous"] is None
    assert lines[5]["hold"]["target_window_id"] == str(E1805) and lines[5]["previous"]["target_window_id"] == str(E1800)
    assert recorder.lines == 6


def test_a_consumer_past_its_hold_is_one_fault_per_window(capsys):
    clock = _Clock(CUTOFF + timedelta(seconds=34))
    recorder = ResidentHoldRecorder("MARKET_STATE", mode="RECORD", clock=clock)
    assert recorder.check_consumer(_hold(), normalized_offset=19_724_996) is False  # at the barrier
    assert recorder.check_consumer(_hold(), normalized_offset=19_700_000) is False  # behind
    assert recorder.check_consumer(None, normalized_offset=19_750_811) is False  # no hold
    assert capsys.readouterr().err == ""
    assert recorder.check_consumer(_hold(), normalized_offset=19_750_811) is True  # the Nov 19 shape
    assert recorder.check_consumer(_hold(), normalized_offset=19_751_000) is True  # same window: reported once
    err = capsys.readouterr().err.splitlines()
    faults = [parse_fault_line(line) for line in err if parse_fault_line(line)]
    records = [json.loads(line.split(" ", 1)[1]) for line in err if line.startswith(RESIDENT_HOLD_RECORD_EVENT + " ")]
    assert len(faults) == 1 and len(records) == 1
    fault = faults[0]
    assert fault["kind"] == CONSUMER_PAST_HOLD and fault["severity"] == "DEGRADED"
    assert "19750811 > 19724996" in fault["message"] and str(E1800) in fault["message"]
    assert records[0]["event"] == CONSUMER_PAST_HOLD and records[0]["after_cutoff"] is True
    assert records[0]["past"] == [{"offset": "normalized", "consumer": 19_750_811, "limit": 19_724_996}]
    flow = ResidentHoldRecorder("FLOW", mode="RECORD", clock=clock)
    assert flow.check_consumer(_hold(), raw_offset=11_330_748) is False
    assert flow.check_consumer(_hold(), raw_offset=11_330_749) is True
    assert flow.check_consumer(_hold(window=E1805, raw=11_400_000, event=19_890_094), raw_offset=11_400_001) is True
    err = capsys.readouterr().err.splitlines()
    assert len([line for line in err if parse_fault_line(line)]) == 2


def test_recording_never_raises(capsys):
    recorder = ResidentHoldRecorder("FLOW", mode="RECORD", clock=lambda: (_ for _ in ()).throw(RuntimeError("clock")))
    assert recorder.observe(_hold()) is None
    assert recorder.check_consumer(_hold(), raw_offset=11_330_800) is False
    assert recorder.check_consumer(object(), raw_offset=1) is False


def test_ahead_of_the_limit_before_the_cutoff_is_not_past_the_hold(capsys):
    """P2-2 (fix session Nov 28): Nov 27 14:50:56, window 8dcbff02 (cutoff 14:52:06): the shard-process parent saw its
    children at 959,176 against the 958,577 it applied - before the cutoff, where the limit follows the newest event.
    That logged a CONSUMER_PAST_HOLD FAULT with after_cutoff false in every window (33 that day). Now nothing before
    the cutoff, and the window's one report stays available for a real one after it."""
    cutoff = datetime(2026, 11, 27, 14, 52, 6, 705434, tzinfo=UTC)
    window = UUID("8dcbff02-ebb3-537a-8b32-960b4c27cab9")
    hold = _hold(window=window, cutoff=cutoff, raw=37_091, event=958_577)
    clock = _Clock(datetime(2026, 11, 27, 14, 50, 56, 592355, tzinfo=UTC))
    recorder = ResidentHoldRecorder("MARKET_STATE", mode="RECORD", clock=clock)
    assert recorder.check_consumer(hold, normalized_offset=959_176) is False
    assert recorder.check_consumer(hold, normalized_offset=1_000_000) is False
    flow = ResidentHoldRecorder("FLOW", mode="RECORD", clock=clock)
    assert flow.check_consumer(hold, raw_offset=37_200) is False
    assert capsys.readouterr().err == "" and recorder.lines == 0 and flow.lines == 0
    clock.at = cutoff  # from the cutoff on the limit is the barrier: a consumer past it is reported, once
    assert recorder.check_consumer(hold, normalized_offset=958_577) is False  # at the barrier
    assert recorder.check_consumer(hold, normalized_offset=958_578) is True
    assert recorder.check_consumer(hold, normalized_offset=958_600) is True
    err = capsys.readouterr().err.splitlines()
    faults = [parse_fault_line(line) for line in err if parse_fault_line(line)]
    records = [json.loads(line.split(" ", 1)[1]) for line in err if line.startswith(RESIDENT_HOLD_RECORD_EVENT + " ")]
    assert len(faults) == 1 and len(records) == 1 and records[0]["after_cutoff"] is True
    assert faults[0]["kind"] == CONSUMER_PAST_HOLD and "958578 > 958577" in faults[0]["message"]
