#!/usr/bin/env python3
"""Load only a component's Docker secrets, then replace this process."""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from dotenv import dotenv_values
from psycopg2.pool import ThreadedConnectionPool


BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.advanced_realtime_fencing import (
    PostgresLeaseHeartbeat,
    RUNTIME_GROUP_RESOURCE,
    role_resource_key,
)
from realtime.advanced_session_schedule import session_wake_window
from realtime.database_access_v2 import (
    APP_ROLE,
    V2AccessConfig,
    V2ConnectionProvider,
)
from realtime.migrations import EXPECTED_V2_DATABASE_NAME
from scripts.check_realtime_v2_role_sleep import SLEEP_STATE_PATH


OWNED_SECRETS = {
    "controller": frozenset({"app_dsn", "provider_key"}),
    "capability-refresh": frozenset({"app_dsn", "provider_key"}),
    "preparation": frozenset({"app_dsn", "provider_key"}),
    "ingress": frozenset({"app_dsn", "provider_key"}),
    "bridge": frozenset({"app_dsn"}),
    "scheduler": frozenset({"app_dsn"}),
    "finalizer": frozenset({"app_dsn"}),
    "detectors": frozenset({"app_dsn"}),
    "canonical-stock-alerts": frozenset({"app_dsn"}),
    "publication-retry": frozenset({"app_dsn"}),
    "options-lifecycle": frozenset({"app_dsn", "provider_key"}),
    "options-scheduler": frozenset({"app_dsn", "provider_key"}),
    "options-v3-acquisition": frozenset({
        "app_dsn",
        "provider_key",
    }),
    "options-p8-ingress": frozenset({"app_dsn"}),
    "options-p8-market-state": frozenset({"app_dsn"}),
    "options-p8-flow": frozenset({"app_dsn"}),
    "options-p8-window": frozenset({"app_dsn"}),
    "options-p8-executor": frozenset({"app_dsn", "provider_key"}),
    "api": frozenset({"api_dsn"}),
}
# --- G106 X5 (Nov 26): secrets a component MAY be given beside the ones it requires. The Options window role holds the
# provider key only when its service command passes --provider-key-file (REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES=RECORD
# fetches as-of-cutoff quotes there); without it the role stays keyless, exactly as before. An ambient POLYGON_API_KEY is
# still refused: the key reaches a child only through the secret file.
OPTIONAL_SECRETS = {
    "options-p8-window": frozenset({"provider_key"}),
}
# --- end G106 X5
SECRET_ENVIRONMENT = {
    "app_dsn": "REALTIME_V2_APP_DSN",
    "api_dsn": "REALTIME_V2_API_DSN",
    "provider_key": "POLYGON_API_KEY",
}
FENCED_ROLE_NAMES = {
    "controller": "controller",
    "capability-refresh": "capability-refresh",
    "preparation": "equity-preparation",
    "ingress": "equity-ingress",
    "bridge": "bridge",
    "scheduler": "scheduler",
    "finalizer": "finalizer",
    "detectors": "detectors",
    "canonical-stock-alerts": "canonical-stock-alerts",
    "publication-retry": "publication-retry",
    "options-lifecycle": "options-lifecycle",
    "options-scheduler": "options-scheduler",
    "options-v3-acquisition": "options-acquisition",
    "options-p8-ingress": "options-ingress",
    "options-p8-market-state": "options-market-state",
    "options-p8-flow": "options-flow",
    "options-p8-window": "options-window",
}
# These only have work around a session, so they sleep between sessions. Controller,
# Equity scheduler, Options lifecycle, preparation, capability refresh, retention and publication
# retry all have work off-hours and are absent on purpose.
SESSION_BOUND_COMPONENTS = frozenset({
    "ingress",
    "bridge",
    "finalizer",
    "detectors",
    "canonical-stock-alerts",
    "options-scheduler",
    "options-v3-acquisition",
    "options-p8-ingress",
    "options-p8-market-state",
    "options-p8-flow",
    "options-p8-window",
})
OFF_HOURS_SLEEP_ENVIRONMENT = "REALTIME_V3_OFF_HOURS_SLEEP"
# G102 R90 (Nov 18 night): ON = a fenced child gets one SIGTERM on a stop (see run_fenced_child); unset/OFF = two.
STOP_CHILD_ONCE_ENVIRONMENT = "REALTIME_V2_STOP_CHILD_ONCE"
SLEEP_POLL_SECONDS = 60
# Unfinished work may hold a role awake past its window, but not indefinitely.
MAXIMUM_SLEEP_HOLD = timedelta(hours=2)
SLEEP_HOLD_POLL_SECONDS = 60
UTC = timezone.utc


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--component",
        choices=tuple(OWNED_SECRETS),
        required=True,
    )
    parser.add_argument("--app-dsn-file", type=Path)
    parser.add_argument("--api-dsn-file", type=Path)
    parser.add_argument("--provider-key-file", type=Path)
    parser.add_argument("--environment-file", type=Path)
    # A probe inspects the running role, so it must not contend for its lease.
    parser.add_argument("--health-probe", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    if args.command and args.command[0] == "--":
        args.command = args.command[1:]
    if not args.command:
        parser.error("a child command is required after --")
    paths = {
        "app_dsn": args.app_dsn_file,
        "api_dsn": args.api_dsn_file,
        "provider_key": args.provider_key_file,
    }
    owned = OWNED_SECRETS[args.component]
    supplied = {
        name for name, path in paths.items() if path is not None
    }
    if args.environment_file is not None:
        if args.component != "options-p8-executor":
            parser.error(
                "--environment-file is reserved for options-p8-executor"
            )
        if supplied:
            parser.error(
                "--environment-file cannot be combined with secret files"
            )
        args.environment_file = args.environment_file.resolve()
        args.secret_paths = {}
    else:
        optional = OPTIONAL_SECRETS.get(args.component, frozenset())
        if not set(owned) <= supplied <= set(owned) | set(optional):
            parser.error(
                f"{args.component} requires exactly: "
                f"{', '.join(sorted(owned))}"
                + (f" (and may take: {', '.join(sorted(optional))})" if optional else "")
            )
        args.secret_paths = {
            name: paths[name].resolve()
            for name in sorted(supplied)
        }
    return args


def _secret(path: Path, name: str) -> str:
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError as error:
        raise RuntimeError(f"{name} secret file is unavailable") from error
    if not value:
        raise RuntimeError(f"{name} secret file is empty")
    return value


def child_environment(component, secret_paths, base_environment):
    owned = OWNED_SECRETS[component]
    environment = dict(base_environment)
    for secret_name, variable in SECRET_ENVIRONMENT.items():
        if variable in environment:
            raise RuntimeError(
                f"{variable} must be supplied only through a secret file"
            )
        if secret_name in owned or (
            # G106 X5: an optional secret reaches the child only when its file was supplied.
            secret_name in OPTIONAL_SECRETS.get(component, frozenset())
            and secret_name in secret_paths
        ):
            environment[variable] = _secret(
                secret_paths[secret_name],
                secret_name,
            )
    return environment


def child_environment_from_file(component, path, base_environment):
    environment = dict(base_environment)
    owned = OWNED_SECRETS[component]
    values = dotenv_values(path)
    for secret_name in owned:
        variable = SECRET_ENVIRONMENT[secret_name]
        if variable in environment:
            raise RuntimeError(
                f"{variable} must be supplied only through the environment file"
            )
        value = str(values.get(variable) or "").strip()
        if not value:
            raise RuntimeError(
                f"{variable} is absent from the environment file"
            )
        environment[variable] = value
    return environment


def run_child(command, environment, *, windows: bool | None = None) -> int:
    use_subprocess = os.name == "nt" if windows is None else windows
    if use_subprocess:
        return subprocess.run(
            command,
            env=environment,
            check=False,
        ).returncode
    os.execvpe(command[0], command, environment)
    raise RuntimeError("container child replacement unexpectedly returned")


def session_work_is_unfinished_cursor(cursor, *, checked_at) -> bool:
    cursor.execute(
        "SELECT EXISTS (SELECT 1 FROM rt.advanced_journal_registry "
        "WHERE status IN ('REGISTERED','WRITING','DRAINING')) "
        "OR EXISTS (SELECT 1 FROM rt.window_runs "
        "WHERE state IN ('PENDING','RUNNING') AND deadline>%s)",
        (checked_at,),
    )
    return bool(cursor.fetchone()[0])


def write_sleep_state(path, *, wake_at) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(
        json.dumps({"sleeping": True, "wake_at": wake_at.isoformat()}),
        encoding="utf-8",
    )
    os.replace(temporary, path)


def clear_sleep_state(path) -> None:
    path.unlink(missing_ok=True)


def run_session_bound_child(
    component,
    command,
    environment,
    *,
    utc_clock=lambda: datetime.now(UTC),
    calendar=None,
    state_path=SLEEP_STATE_PATH,
    wait=None,
    run_child_window=None,
) -> int:
    """Keep the container up, and run the role only around each session.

    Nothing outside this process has to start the role: the container stays up,
    so a missed external trigger can never cost a session.
    """
    if calendar is None:
        from options.calendar import OptionExchangeCalendar

        calendar = OptionExchangeCalendar("XNYS")
    stop = threading.Event()
    wait = wait or stop.wait
    run_child_window = run_child_window or run_fenced_child

    def request_stop(*_unused):
        stop.set()

    while not stop.is_set():
        wake_at, sleep_at = session_wake_window(utc_clock(), calendar)
        now = utc_clock()
        if now < wake_at:
            prior_int = signal.signal(signal.SIGINT, request_stop)
            prior_term = signal.signal(signal.SIGTERM, request_stop)
            try:
                write_sleep_state(state_path, wake_at=wake_at)
                wait(min(
                    SLEEP_POLL_SECONDS,
                    (wake_at - now).total_seconds(),
                ))
            finally:
                signal.signal(signal.SIGINT, prior_int)
                signal.signal(signal.SIGTERM, prior_term)
            continue
        clear_sleep_state(state_path)
        exit_code = run_child_window(
            component,
            command,
            environment,
            sleep_at=sleep_at,
            utc_clock=utc_clock,
        )
        if exit_code is not None:
            return exit_code
    clear_sleep_state(state_path)
    return 0


def stop_child_once_enabled(environment) -> bool:
    """`REALTIME_V2_STOP_CHILD_ONCE` (G102 R90); unset or blank is OFF. Anything but OFF or ON raises, so the role
    refuses to start rather than run silently OFF."""
    raw = environment.get(STOP_CHILD_ONCE_ENVIRONMENT)
    value = str(raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{STOP_CHILD_ONCE_ENVIRONMENT} must be OFF or ON, not {raw!r}")
    return value == "ON"


def requested_stop_exit_code(returncode, stop_signal):
    """G102 stack stop (Nov 13): the wrapper ends its child with SIGTERM when it is itself stopped by a signal; a child
    without a SIGTERM handler (Options lifecycle, market-state) then ends by that signal (returncode -15), which
    SystemExit turns into status 241 and a clean stop looked like a failure. A child that ended by the stop signal after
    a requested stop is reported 0; every other exit (a lost lease sets no stop signal) is passed through."""
    if stop_signal is not None and returncode in (-int(signal.SIGTERM), -int(signal.SIGINT)):
        return 0
    return returncode


def run_fenced_child(
    component,
    command,
    environment,
    *,
    process_factory=subprocess.Popen,
    clock=time.monotonic,
    sleep_at=None,
    utc_clock=lambda: datetime.now(UTC),
) -> int | None:
    """Run one role under its lease. None means it stopped for off-hours sleep."""
    role_name = FENCED_ROLE_NAMES[component]
    pool = ThreadedConnectionPool(
        1,
        3 if component == "options-lifecycle" else 2,
        dsn=environment["REALTIME_V2_APP_DSN"],
        options="-c timezone=UTC",
    )
    provider = V2ConnectionProvider(
        {APP_ROLE: pool},
        V2AccessConfig(
            security_mode="hardened",
            role_prefix=EXPECTED_V2_DATABASE_NAME,
            statement_timeout_ms=30_000,
        ),
    )
    provider.verify()
    stop = threading.Event()
    owner_id = uuid4()
    identity = (
        f"compose:{component}:{os.getpid()}:{environment.get('HOSTNAME','')}"
    )
    group = (
        PostgresLeaseHeartbeat(
            provider,
            resource_key=RUNTIME_GROUP_RESOURCE,
            owner_id=owner_id,
            runtime_kind="COMPOSE",
            role_name="runtime",
            process_identity=identity,
            stop_event=stop,
        )
        if component == "options-lifecycle"
        else None
    )
    role = PostgresLeaseHeartbeat(
        provider,
        resource_key=role_resource_key(role_name),
        owner_id=owner_id,
        runtime_kind="COMPOSE",
        role_name=role_name,
        process_identity=identity,
        stop_event=stop,
    )
    process = None
    stop_signals = []
    # G102 R90 (Nov 18 night): REALTIME_V2_STOP_CHILD_ONCE=ON ends the child with ONE SIGTERM. Today the handler below
    # and the loop's stop branch each send one, microseconds apart; a child whose handler calls Event.set() (most of
    # them: `lambda *_: stop.set()`) deadlocks when the second lands inside the first one's Event.set() (reproduced on
    # the Options window service, 5 of 27 stops hung). OFF (default, unset): two as before.
    stop_child_once = stop_child_once_enabled(environment)
    child_terminated = []

    def terminate_child():
        if stop_child_once and child_terminated:
            return
        child_terminated.append(True)
        process.terminate()

    def request_stop(signum=None, _frame=None):
        # R43 (Nov 11): say why a fenced role stops (a signal here; a lost lease is logged by the heartbeat).
        if signum is not None:
            stop_signals.append(signum)
            print(json.dumps({"fenced_role_stop_signal": signal.Signals(signum).name, "component": component}),
                  file=sys.stderr, flush=True)
        stop.set()
        if process is not None and process.poll() is None:
            terminate_child()

    prior_int = signal.getsignal(signal.SIGINT)
    prior_term = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        if group is not None:
            group.start()
        role.start()
        process = process_factory(command, env=environment)
        if group is not None:
            group.mark_running()
        role.mark_running()
        next_sleep_check = sleep_at
        while process.poll() is None:
            if stop.wait(0.5):
                if process.poll() is None:
                    terminate_child()
                break
            checked_at = utc_clock()
            if next_sleep_check is None or checked_at < next_sleep_check:
                continue
            held = checked_at < sleep_at + MAXIMUM_SLEEP_HOLD
            if held:
                with provider.transaction(APP_ROLE, read_only=True) as unit:
                    held = session_work_is_unfinished_cursor(
                        unit.cursor,
                        checked_at=checked_at,
                    )
            if held:
                next_sleep_check = checked_at + timedelta(
                    seconds=SLEEP_HOLD_POLL_SECONDS
                )
                continue
            process.terminate()
            process.wait()
            return None
        return requested_stop_exit_code(process.wait(), stop_signals[0] if stop_signals else None)
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        role.close()
        if group is not None:
            group.close()
        pool.closeall()
        signal.signal(signal.SIGINT, prior_int)
        signal.signal(signal.SIGTERM, prior_term)


def main(argv=None) -> int:
    args = parse_args(argv)
    environment = (
        child_environment_from_file(
            args.component,
            args.environment_file,
            os.environ,
        )
        if args.environment_file is not None
        else child_environment(
            args.component,
            args.secret_paths,
            os.environ,
        )
    )
    if args.health_probe:
        return run_child(args.command, environment)
    if (
        args.component in SESSION_BOUND_COMPONENTS
        and environment.get(OFF_HOURS_SLEEP_ENVIRONMENT) == "ENABLED"
    ):
        return run_session_bound_child(
            args.component,
            args.command,
            environment,
        )
    if args.component in FENCED_ROLE_NAMES:
        return run_fenced_child(
            args.component,
            args.command,
            environment,
        )
    return run_child(args.command, environment)


if __name__ == "__main__":
    raise SystemExit(main())
