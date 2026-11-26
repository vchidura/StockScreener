"""r191 (Nov 26 2026): the Options window may hold the provider key only while X5 (REST cutoff quotes) is RECORD, and the
REST trades pass can be paced (REALTIME_V3_OPTIONS_REST_TRADES_MAX_REQUESTS_PER_SECOND). No provider, no database."""
from __future__ import annotations

import threading

import pytest

from realtime import advanced_options_p8_runtime as p8
from realtime import options_rest_trades as rest
from realtime.advanced_options_service import AdvancedOptionsProcessKind as Kind

X5 = "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES"
KEY = "POLYGON_API_KEY"
DSN = {"REALTIME_V2_APP_DSN": "postgresql://app@db/stocks_realtime_v2"}
REFUSED = "P8 downstream service received a provider credential"


# ---- the window's provider key ----------------------------------------------------------------------------------------

def test_the_window_may_hold_the_key_only_while_x5_is_record():
    p8.validate_p8_docker_service_environment(Kind.WINDOW, {**DSN, KEY: "k", X5: "RECORD"})
    p8.validate_p8_docker_service_environment(Kind.WINDOW, {**DSN, KEY: "k", X5: " record "})  # parsed like X5 does


@pytest.mark.parametrize("x5", [None, "", "OFF", "ON", "yes", "RECORD,ON"])
def test_the_window_with_the_key_in_any_other_x5_mode_is_refused(x5):
    environment = {**DSN, KEY: "k"}
    if x5 is not None:
        environment[X5] = x5
    with pytest.raises(RuntimeError, match=REFUSED):
        p8.validate_p8_docker_service_environment(Kind.WINDOW, environment)


@pytest.mark.parametrize("kind", [k for k in Kind if k not in (Kind.WINDOW, Kind.INGRESS)])
def test_every_other_downstream_service_stays_keyless_even_with_x5_record(kind):
    with pytest.raises(RuntimeError, match=REFUSED):
        p8.validate_p8_docker_service_environment(kind, {**DSN, KEY: "k", X5: "RECORD"})
    p8.validate_p8_docker_service_environment(kind, {**DSN, X5: "RECORD"})  # keyless is fine


def test_a_keyless_window_starts_in_every_x5_mode_and_ingress_is_unchanged():
    for x5 in ("OFF", "RECORD", "ON"):
        p8.validate_p8_docker_service_environment(Kind.WINDOW, {**DSN, X5: x5})
    p8.validate_p8_docker_service_environment(Kind.INGRESS, {**DSN, KEY: "k"})
    with pytest.raises(RuntimeError, match="P8 ingress provider credential is unavailable"):
        p8.validate_p8_docker_service_environment(Kind.INGRESS, dict(DSN))
    # Split acquisition: ingress is a downstream service again, and the window rule does not reach it.
    with pytest.raises(RuntimeError, match=REFUSED):
        p8.validate_p8_docker_service_environment(
            Kind.INGRESS, {**DSN, KEY: "k", X5: "RECORD", "REALTIME_V3_ACQUISITION_SPLIT": "ENABLED"})


def test_the_rest_of_the_guard_still_applies_to_a_window_with_the_key():
    with pytest.raises(RuntimeError, match="P8 Docker service app DSN is unavailable"):
        p8.validate_p8_docker_service_environment(Kind.WINDOW, {KEY: "k", X5: "RECORD"})
    with pytest.raises(RuntimeError, match="forbidden authority: BROKER_URL"):
        p8.validate_p8_docker_service_environment(Kind.WINDOW, {**DSN, KEY: "k", X5: "RECORD", "BROKER_URL": "x"})


class _Reached(Exception):
    pass


class _State:
    def load_execution_bundle(self, **_kwargs):
        raise _Reached()


def test_the_service_start_passes_the_guard_with_x5_record_and_stops_at_it_otherwise():
    stop = threading.Event()
    with pytest.raises(_Reached):
        p8.run_p8_docker_service(Kind.WINDOW, None, None, environment={**DSN, KEY: "k", X5: "RECORD"},
                                 session_state=_State(), stop_event=stop)
    with pytest.raises(RuntimeError, match=REFUSED):
        p8.run_p8_docker_service(Kind.WINDOW, None, None, environment={**DSN, KEY: "k", X5: "OFF"},
                                 session_state=_State(), stop_event=stop)
    with pytest.raises(RuntimeError, match=REFUSED):
        p8.run_p8_docker_service(Kind.FLOW, None, None, environment={**DSN, KEY: "k", X5: "RECORD"},
                                 session_state=_State(), stop_event=stop)


# ---- REST pacing ------------------------------------------------------------------------------------------------------

def test_the_rate_setting_unset_is_unpaced_and_anything_but_a_whole_number_in_range_is_refused():
    assert rest.max_requests_per_second({}) is None
    assert rest.max_requests_per_second({rest.MAX_REQUESTS_PER_SECOND_ENV: "  "}) is None
    assert rest.max_requests_per_second({rest.MAX_REQUESTS_PER_SECOND_ENV: "100"}) == 100
    assert rest.max_requests_per_second({rest.MAX_REQUESTS_PER_SECOND_ENV: " 5 "}) == 5
    assert rest.max_requests_per_second({rest.MAX_REQUESTS_PER_SECOND_ENV: "1000"}) == 1000
    for raw in ("4", "1001", "0", "-100", "1e2", "100.0", "abc", "１００"):
        with pytest.raises(ValueError, match=rest.MAX_REQUESTS_PER_SECOND_ENV):
            rest.max_requests_per_second({rest.MAX_REQUESTS_PER_SECOND_ENV: raw})


def test_unset_keeps_the_r190_policy_and_a_rate_joins_the_policy_and_its_identity():
    assert rest.pass_policy({}) == (rest.POLICY, rest.POLICY_SHA256)
    capped, capped_sha = rest.pass_policy({rest.FIRST_PAGE_CAP_ENV: "600"})
    assert "max_requests_per_second" not in capped          # the cap-only identity is r190's
    paced, paced_sha = rest.pass_policy({rest.MAX_REQUESTS_PER_SECOND_ENV: "100"})
    assert paced == {**rest.POLICY, "max_requests_per_second": 100}
    assert paced_sha not in (rest.POLICY_SHA256, capped_sha)
    both, both_sha = rest.pass_policy({rest.FIRST_PAGE_CAP_ENV: "600", rest.MAX_REQUESTS_PER_SECOND_ENV: "100"})
    assert both == {**capped, "max_requests_per_second": 100} and both_sha not in (capped_sha, paced_sha)
    assert rest.pass_policy({rest.MAX_REQUESTS_PER_SECOND_ENV: "120"})[1] != paced_sha
    assert "max_requests_per_second" not in rest.POLICY      # the pinned policy itself is untouched


class _Clock:
    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def test_the_pacer_spaces_request_starts_evenly_and_never_bursts():
    clock = _Clock()
    pacer = rest.RequestPacer(100, clock=clock, sleep=clock.sleep)
    starts = []
    for _ in range(5):
        pacer.wait()
        starts.append(clock.now)
    gaps = [round(b - a, 9) for a, b in zip(starts, starts[1:])]
    assert gaps == [0.01] * 4 and pacer.waits == 4 and pacer.wait_seconds == pytest.approx(0.04)


def test_an_idle_pacer_does_not_bank_slots():
    clock = _Clock()
    pacer = rest.RequestPacer(10, clock=clock, sleep=clock.sleep)
    pacer.wait()
    clock.now += 5.0                     # a long gap (a slow response) earns no burst afterwards
    pacer.wait()
    assert clock.slept == [] and pacer.waits == 0
    pacer.wait()
    assert clock.slept == [pytest.approx(0.1)] and pacer.waits == 1


def test_the_pacer_spaces_starts_across_threads():
    import time

    pacer = rest.RequestPacer(200)
    starts = []
    lock = threading.Lock()
    barrier = threading.Barrier(6)

    def worker():
        barrier.wait(timeout=5)
        for _ in range(10):
            pacer.wait()
            with lock:
                starts.append(time.monotonic())

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    starts.sort()
    assert len(starts) == 60
    # 60 starts at 200 / second need at least 59 intervals of 5 ms.
    assert starts[-1] - starts[0] >= 59 * 0.005 * 0.9
    # No second holds more than 200 starts, and no 50 ms holds more than 10 + 1.
    assert max(sum(1 for s in starts if t <= s < t + 0.05) for t in starts) <= 11


def test_the_pacer_refuses_a_rate_that_is_not_positive():
    for rate in (0, -1):
        with pytest.raises(ValueError):
            rest.RequestPacer(rate)


def test_the_recorder_reports_the_rate_in_its_start_line(monkeypatch):
    monkeypatch.setenv(rest.MAX_REQUESTS_PER_SECOND_ENV, "100")
    lines = []
    rest.RestTradesRecorder("RECORD", emit=lambda event, doc: lines.append((event, doc))).start()
    ((event, doc),) = lines
    assert event == rest.REST_TRADES_SETTING_EVENT
    assert doc["policy"]["max_requests_per_second"] == 100 and doc["policy_sha256"] == rest.pass_policy()[1]

    monkeypatch.delenv(rest.MAX_REQUESTS_PER_SECOND_ENV)
    lines.clear()
    rest.RestTradesRecorder("RECORD", emit=lambda event, doc: lines.append((event, doc))).start()
    ((_event, doc),) = lines
    assert "max_requests_per_second" not in doc["policy"] and doc["policy_sha256"] == rest.POLICY_SHA256


def test_the_scheduler_refuses_an_invalid_rate_at_start(monkeypatch):
    import importlib

    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(rest.MAX_REQUESTS_PER_SECOND_ENV, "2000")
    with pytest.raises(ValueError, match=rest.MAX_REQUESTS_PER_SECOND_ENV):
        script.parse_args(argv)
    monkeypatch.setenv(rest.MAX_REQUESTS_PER_SECOND_ENV, "100")
    assert script.parse_args(argv).continuous


def test_the_pass_http_wrapper_waits_on_the_pacer_before_each_request():
    """The wrapper in RestTradesRecorder._run: the pacer is consulted before the transport is built, once per
    request (pages and retries included), and only when a rate is set."""
    import inspect

    source = inspect.getsource(rest.RestTradesRecorder._run)
    wrapper = source[source.index("def http(url, params):"):]
    wrapper = wrapper[: wrapper.index("transport.get(url, params)")]
    assert wrapper.index("pacer.wait()") < wrapper.index("transport_factory(")
    assert 'rate = self._policy.get("max_requests_per_second")' in source
    assert "pacer = RequestPacer(int(rate)) if rate else None" in source
    assert 'document["pacing"]' in source and "if pacer is not None:" in source
