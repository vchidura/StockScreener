"""Policy for the split Equity session-close run."""
from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta


SESSION_CLOSE_RUN_SWITCH = "REALTIME_V2_SESSION_CLOSE_RUN"
# The run's own budget (scope item 2). Unset or blank: the close recovery budget the scheduler resolved
# (REALTIME_V2_CLOSE_RECOVERY_BUDGET_SECONDS, itself 300 when unset). Accepts [1, 900].
SESSION_CLOSE_BUDGET_SWITCH = "REALTIME_V2_SESSION_CLOSE_BUDGET_SECONDS"
MODE_OFF = "OFF"
MODE_RECORD = "RECORD"
MODE_ON = "ON"


def session_close_run_mode(
    environ: Mapping[str, str] | None = None,
) -> str:
    source = os.environ if environ is None else environ
    mode = (source.get(SESSION_CLOSE_RUN_SWITCH) or MODE_OFF).strip().upper()
    if mode not in {MODE_OFF, MODE_RECORD, MODE_ON}:
        raise ValueError(
            f"{SESSION_CLOSE_RUN_SWITCH} must be OFF, RECORD or ON"
        )
    return mode


@dataclass(frozen=True, slots=True)
class SessionCloseRunPolicy:
    mode: str
    budget_seconds: int
    maximum_attempts: int = 8
    retry_spacing: timedelta = timedelta(minutes=2)

    def __post_init__(self) -> None:
        if self.mode not in {MODE_OFF, MODE_RECORD, MODE_ON}:
            raise ValueError("session-close mode is invalid")
        if not 1 <= self.budget_seconds <= 900:
            raise ValueError("session-close budget must be in [1, 900]")
        if self.maximum_attempts < 1 or self.retry_spacing <= timedelta(0):
            raise ValueError("session-close retry policy is invalid")

    @property
    def enabled(self) -> bool:
        return self.mode != MODE_OFF

    @property
    def publishes(self) -> bool:
        return self.mode == MODE_ON

    @property
    def ordinary_close_is_session_close(self) -> bool:
        return self.mode != MODE_ON


def session_close_run_policy(
    budget_seconds: int,
    environ: Mapping[str, str] | None = None,
) -> SessionCloseRunPolicy:
    source = os.environ if environ is None else environ
    own = (source.get(SESSION_CLOSE_BUDGET_SWITCH) or "").strip()
    if own:
        try:
            budget_seconds = int(own)
        except ValueError:
            raise ValueError(
                f"{SESSION_CLOSE_BUDGET_SWITCH} must be an integer in [1, 900]"
            ) from None
    return SessionCloseRunPolicy(
        session_close_run_mode(environ),
        budget_seconds,
    )
