"""G106 OP5: the Options preparation at the open, made fast (`REALTIME_V3_OPTIONS_FAST_PREPARATION`).

OFF (unset or blank) is the preparation as it was: one work row per lifecycle cycle, a poll sleep after every cycle,
every provider read made by the lifecycle thread. ON changes how fast the same work is done, never what is done:

* the lifecycle does not sleep after a cycle that completed work (`run_advanced_options_v3_lifecycle.py`);
* one cycle claims up to `FAST_PREPARATION_BATCH_CLAIMS` rows of one stage (`FAST_PREPARATION_BATCH_STAGES`), reserves
  each row's provider budget one after another exactly as a single claim does, runs the read-only part of the rows on
  at most `FAST_PREPARATION_WORKERS` threads (the chain-snapshot reads of CATALOG_QUOTE, the Equity history read of
  HISTORY), then applies and completes the rows one after another in claim order (stage order, then ticker).

The selection rules, the policies and their hashes are not touched. Anything but OFF or ON is refused (the lifecycle
service does not start)."""
from __future__ import annotations

from enum import Enum
import json
import os
import sys
from typing import Mapping


FAST_PREPARATION_SETTING = "REALTIME_V3_OPTIONS_FAST_PREPARATION"
FAST_PREPARATION_SETTING_EVENT = "OPTIONS_FAST_PREPARATION_SETTING"
# The stages whose per-name work has a read-only part that can run beside the others. REFERENCE_OI, CAPACITY_SHARDS
# and SESSION_ACTIVATION stay one row per cycle (the first two cost ~0.25-0.5 s a name, the last is one row).
FAST_PREPARATION_BATCH_STAGES = ("CATALOG_QUOTE", "HISTORY")
# Rows claimed by one cycle. The 16 names of Nov 19 fit one batch; a larger universe takes several cycles.
FAST_PREPARATION_BATCH_CLAIMS = 16
# Concurrent reads. Four keeps the burst at the open small (four chain-snapshot requests in flight instead of one),
# needs four more database connections than today, and already brings the 16-name capture from ~154 s of work to
# about the length of its longest name (SPY / QQQ, ~31 s) plus the serial apply; more workers gain little because the
# pages of one name are read one after another.
FAST_PREPARATION_WORKERS = 4


class FastPreparationMode(str, Enum):
    OFF = "OFF"
    ON = "ON"


def fast_preparation_mode(environ: Mapping[str, str] | None = None) -> FastPreparationMode:
    """`REALTIME_V3_OPTIONS_FAST_PREPARATION`; unset or blank is OFF. Anything but OFF or ON raises."""
    raw = (os.environ if environ is None else environ).get(FAST_PREPARATION_SETTING)
    return parse_fast_preparation_mode(raw)


def parse_fast_preparation_mode(raw: object) -> FastPreparationMode:
    if isinstance(raw, FastPreparationMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{FAST_PREPARATION_SETTING} must be OFF or ON, not {raw!r}")
    value = (raw or "").strip().upper() or FastPreparationMode.OFF.value
    try:
        return FastPreparationMode(value)
    except ValueError:
        raise ValueError(f"{FAST_PREPARATION_SETTING} must be OFF or ON, not {raw!r}") from None


def log_fast_preparation_setting(mode: FastPreparationMode) -> None:
    """One start line on the lifecycle service (the operator's check right after the deploy)."""
    try:
        document = {
            "mode": mode.value,
            "setting": FAST_PREPARATION_SETTING,
            "batch_stages": list(FAST_PREPARATION_BATCH_STAGES),
            "batch_claims": FAST_PREPARATION_BATCH_CLAIMS,
            "workers": FAST_PREPARATION_WORKERS,
        }
        print(
            f"{FAST_PREPARATION_SETTING_EVENT} "
            f"{json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}",
            file=sys.stderr,
            flush=True,
        )
    except Exception:  # noqa: BLE001 - a log line never stops the service
        pass
