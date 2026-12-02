#!/usr/bin/env python3
"""G106 W4: the daily Options alert outcome report for one session, read-only (method and options in
realtime/options_alert_outcomes_daily.py; run with --help).

Inside an image that ships the module (r204 and later):
    python scripts/report_options_alert_outcomes.py --dsn-file /run/secrets/realtime_v2_api_dsn --session 2026-12-01
On an older image pipe the module itself instead (it only needs realtime/options_alert_outcomes.py, in the image since
r149):
    docker exec -i <api container> python -B - --dsn-file /run/secrets/realtime_v2_api_dsn \
        < backend/realtime/options_alert_outcomes_daily.py > options-alert-outcomes-<session>.jsonl
"""
from __future__ import annotations

import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from realtime.options_alert_outcomes_daily import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
