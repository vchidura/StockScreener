"""Nov 24 incident, the follow-on: one poisoned window must not stop the Options window role, and an infrastructure
error must not poison a window.

The ingress crash-looped on a database CHECK. Each crash wrote a FAILED INGRESS completion for the window it was bound
to (five windows). The window role raised out of its loop on the oldest of them, restarted, met it again, and reached
no healthy window until that window's deadline passed."""
import logging
import threading
from contextlib import contextmanager
from types import SimpleNamespace
from uuid import UUID

import psycopg2
import pytest
from psycopg2 import errors as pg_errors

import realtime.advanced_options_p8_roles as roles
from realtime.advanced_options_resident_barrier import ResidentCompletionBarrierState
from realtime.advanced_options_service import OPTIONS_V3_STAGE_ORDER, AdvancedOptionsProcessKind
from realtime.advanced_options_v3_deployment import (
    ADVANCED_OPTIONS_V3_PROFILE_SHA256, ADVANCED_OPTIONS_V3_QUALIFICATION_STATE, advanced_options_v3_profile_payload,
)
from realtime.contracts import EQUITY_VALIDATION_UNIVERSE
from realtime.stage_graph import STAGE_CATALOG_VERSION_V5
from tests.realtime.test_advanced_options_p8_docker_runtime import _package
from tests.realtime.test_options_acquisition_attempts_r100c_r100d import _cli, _cli_setup, _printed

SWITCH = roles.RESIDENT_FAILURE_ROW_ENVIRONMENT
REASON = "RESIDENT_INGRESS_FAILED:ROLE_EXCEPTION:CheckViolation"
BAD, GOOD = UUID(int=0xBAD), UUID(int=0x600D)
V5 = {"orchestration": {"catalog_version": STAGE_CATALOG_VERSION_V5}}


class _Provider:
    @contextmanager
    def transaction(self, *_args, **_kwargs):
        yield SimpleNamespace(cursor=object())


def _binding(window_id):
    return SimpleNamespace(window_id=window_id, enrollment=SimpleNamespace(control_plane=SimpleNamespace(
        cohort_id=UUID(int=6), source_flow=SimpleNamespace(journal_generation=UUID(int=3)))))


def _barrier(monkeypatch):
    def evaluate(_cursor, *, target_window_id, **_kwargs):
        failed = target_window_id == BAD
        return SimpleNamespace(
            state=ResidentCompletionBarrierState.FAILED if failed else ResidentCompletionBarrierState.COMPLETE,
            reason_codes=(REASON,) if failed else (),
            members=() if failed else tuple(
                SimpleNamespace(member=SimpleNamespace(value=name), evidence={"status": "COMPLETE"})
                for name in ("INGRESS", "MARKET_STATE", "FLOW")))
    monkeypatch.setattr(roles, "evaluate_resident_completion_barrier_cursor", evaluate)


# ---- the barrier check

def test_a_failed_barrier_still_raises_for_the_single_window_path(monkeypatch):
    _barrier(monkeypatch)
    with pytest.raises(RuntimeError, match="P8 V3 resident completion failed: " + REASON):
        roles._v3_resident_dependencies(_Provider(), _binding(BAD), V5)


def test_a_failed_barrier_is_a_result_when_the_loop_asks_for_it(monkeypatch):
    _barrier(monkeypatch)
    assert roles._v3_resident_dependencies(_Provider(), _binding(BAD), V5, failed_as_result=True) == {
        "status": "FAILED", "reason_codes": (REASON,)}
    healthy = roles._v3_resident_dependencies(_Provider(), _binding(GOOD), V5, failed_as_result=True)
    assert healthy == {name: {"status": "COMPLETE"} for name in ("INGRESS", "MARKET_STATE", "FLOW")}


# ---- the continuous window loop: today's case

def test_the_window_role_ends_the_poisoned_window_and_runs_the_healthy_one_behind_it(monkeypatch, capsys):
    from realtime import advanced_options_p8_production as production

    package = _package()
    package.update({
        "equity_input_binding": {"symbols": list(EQUITY_VALIDATION_UNIVERSE.equity_tickers)},
        "cohort": {**package["cohort"], "underlyings": ["QQQ", "SPY"]},
        "v3_deployment": {
            "profile": advanced_options_v3_profile_payload(), "profile_sha256": ADVANCED_OPTIONS_V3_PROFILE_SHA256,
            "state": ADVANCED_OPTIONS_V3_QUALIFICATION_STATE, "window_role_authorized": True,
            "qualification_verdict": "PASS",
        },
    })
    package["orchestration"].update({"catalog_version": STAGE_CATALOG_VERSION_V5, "stage_order": list(OPTIONS_V3_STAGE_ORDER)})
    bundle = {"package_sha256": package["package_sha256"], "orchestration": dict(package["orchestration"]),
              "production_binding": {"control": {"option_underlyings": ["QQQ", "SPY"]}}}
    _barrier(monkeypatch)
    monkeypatch.setattr(roles, "_wait_role_evidence", lambda *_a, **_k: pytest.fail("V5 used filesystem role evidence"))
    stopped = threading.Event()
    evaluated, served = [], []
    real = roles._v3_resident_dependencies

    def dependencies(provider, binding, bundle_, **kwargs):
        evaluated.append(binding.window_id)
        return real(provider, binding, bundle_, **kwargs)

    def pending(**_kwargs):
        if len(served) >= 1:
            stopped.set()
        return (_binding(BAD), _binding(GOOD))           # the poisoned window is the older one, listed first

    def serial(**kwargs):
        served.append(kwargs["binding"].window_id)
        return {"status": "FINISHED", "window_state": "COMPLETE", "stage_order": list(OPTIONS_V3_STAGE_ORDER)}

    monkeypatch.setattr(roles, "_v3_resident_dependencies", dependencies)
    monkeypatch.setattr(production, "run_v3_serial_window", serial)
    monkeypatch.setattr(production, "load_v3_pending_window_bindings", pending)

    result = roles._run_window(package=package, bundle=bundle, binding=_binding(GOOD), provider=_Provider(),
                               pool=object(), environment={}, stop_event=stopped)

    assert result["status"] == "COMPLETE"                                    # the role did not die
    assert served == [GOOD]                                                  # the healthy window behind it ran
    assert result["windows"][str(BAD)] == {"status": "FAILED", "reason_codes": [REASON]}
    assert result["windows"][str(GOOD)]["window_state"] == "COMPLETE"
    assert evaluated.count(BAD) == 1                                         # ended once, not re-evaluated every pass
    assert REASON in capsys.readouterr().out                                 # one attempt line names the reason


# ---- which role errors write a FAILED member row

def _failure(monkeypatch, mode, error):
    if mode is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, mode)
    recorded = []
    monkeypatch.setattr(roles, "_lease", lambda *_a, **_k: (UUID(int=9), 3))
    monkeypatch.setattr(roles, "record_resident_completion_cursor", lambda _cursor, completion: recorded.append(completion))
    roles._record_v3_resident_failure(_Provider(), _binding(BAD), bundle=V5, kind=AdvancedOptionsProcessKind.INGRESS, error=error)
    return recorded


def test_switch_values():
    assert roles.resident_failure_row_mode({}) == "ALWAYS"
    for value in ("", " ", "always"):
        assert roles.resident_failure_row_mode({SWITCH: value}) == "ALWAYS"
    assert roles.resident_failure_row_mode({SWITCH: " skip_infrastructure "}) == "SKIP_INFRASTRUCTURE"
    with pytest.raises(ValueError, match=SWITCH):
        roles.resident_failure_row_mode({SWITCH: "NEVER"})


@pytest.mark.parametrize("error", [pg_errors.CheckViolation("stream_sessions_advanced_scope_check"),
                                   psycopg2.OperationalError("server closed the connection"),
                                   ConnectionResetError("reset"), OSError("disk"), RuntimeError("lease lost"),
                                   ValueError("source identity mismatch")])
def test_unset_every_role_error_writes_the_failed_row_as_before(monkeypatch, error):
    for mode in (None, "ALWAYS"):
        (completion,) = _failure(monkeypatch, mode, error)
        assert completion.reason_codes == (f"ROLE_EXCEPTION:{type(error).__name__}",)
        assert completion.target_window_id == BAD


@pytest.mark.parametrize("error", [pg_errors.CheckViolation("stream_sessions_advanced_scope_check"),      # today
                                   psycopg2.OperationalError("server closed the connection"),
                                   ConnectionResetError("reset"), OSError("disk")])
def test_skip_infrastructure_does_not_poison_the_window_and_says_so(monkeypatch, caplog, error):
    caplog.set_level(logging.ERROR)
    assert _failure(monkeypatch, "SKIP_INFRASTRUCTURE", error) == []
    assert "advanced_options_resident_failure_row_skipped kind=INGRESS" in caplog.text
    assert type(error).__name__ in caplog.text


@pytest.mark.parametrize("error", [RuntimeError("P8 market-state logical shard lease was lost"),
                                   ValueError("Advanced Options normalized source identity mismatch")])
def test_skip_infrastructure_still_writes_the_row_for_other_errors(monkeypatch, error):
    (completion,) = _failure(monkeypatch, "SKIP_INFRASTRUCTURE", error)
    assert completion.reason_codes == (f"ROLE_EXCEPTION:{type(error).__name__}",)


def test_an_invalid_value_writes_the_row_and_does_not_replace_the_role_error(monkeypatch):
    (completion,) = _failure(monkeypatch, "SOMETIMES", pg_errors.CheckViolation("x"))
    assert completion.reason_codes == ("ROLE_EXCEPTION:CheckViolation",)


# ---- the extension tool says what the ingress needs

def test_the_extension_tool_names_the_ingress_requirement(tmp_path, capsys):
    _binding_, path, journal_root = _cli_setup(tmp_path)
    assert _cli(path, journal_root, "--add", "4") == 0
    document = _printed(capsys)
    assert document["result"] == "DRY_RUN" and "r174 or later" in document["ingress_requirement"]
    assert "CheckViolation" in document["ingress_requirement"]
