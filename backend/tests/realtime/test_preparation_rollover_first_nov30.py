"""Nov 30 2026: after the month-end close the preparation role ran one 1D rollover action, then its end-of-day
maintenance slot (fed calendar, earnings calendar ~5 min, fundamentals) before the other 293 1D / 1MO actions; the close
window waits for those rows and R77's last attempt is ~38 minutes after the close. The slot now waits while the rollover
is progressing; it still runs whenever the rollover has nothing to do (the pre-open idle slot is unchanged)."""
from __future__ import annotations

import inspect

from scripts import run_realtime_v2_advanced_equity_preparation as preparation


def test_maintenance_slot_waits_while_the_rollover_progresses():
    source = inspect.getsource(preparation.main)
    reset = source.index("rollover_progressed = False")
    rollover = source.index("rollover_result = _run_rollover(rollover)")
    marked = source.index('progressed = rollover_progressed = rollover_result == "PROGRESSED"')
    slot = source.index(
        'if result.status == "IDLE" and _now() >= next_fed_calendar_at and not rollover_progressed:'
    )
    assert reset < rollover < marked < slot
    # The flag is reset every pass, before the rollover runs, so one quiet pass lets the slot run.
    loop = source.index("while not stop.is_set():")
    assert loop < reset
    assert source.count("rollover_progressed = False") == 1
