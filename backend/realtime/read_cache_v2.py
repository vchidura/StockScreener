"""Dec 1 2026 (r202 "read" piece, design note Nov 30 section 3 "Phase 0"): portal read caches that survive the other
product's publications.

`REALTIME_V2_API_READ_CACHE_V2` (API role; read when the API starts, an invalid value refuses the start):
- unset / blank / OFF: every cache exactly as before.
- ON:
  - the shared response cache (`REALTIME_V2_API_RESPONSE_CACHE=ON`) keys an Equity read by the Equity publication and
    an Options read by the Options publication (`portal_api_serving.publication_scope`), so an off-grid Options
    release no longer drops the Equity answers (and an Equity window no longer drops the Options answers); a read that
    depends on both keeps both;
  - `/api/stocks/market-board` joins the response-cache policy (its inputs are the retained summary and the members'
    stored bars, both bound to the Equity publication);
  - the Ticker Workspace summary's member part (147 member reads and their evidence references) is kept per summary
    snapshot (`RealtimeTickerWorkspaceRepository.workspace_publication`); the summary's own identity, reference and
    corporate-action checks still run on every read;
  - the Options page payloads of a release (FLOW, SCREENER, ALERTS: about 3.5 MB loaded and hashed on every read) are
    kept per release (`advanced_options_projection.load_advanced_options_page_release_cursor`);
  - the ticker chart cache holds TICKER_CHART_CACHE_SIZE_V2 charts (more than two per member at 147 members).
Anything else raises.

Kept in a module of its own so the projection modules read the switch without importing the web stack.
"""
from __future__ import annotations

import os

READ_CACHE_V2_SWITCH = "REALTIME_V2_API_READ_CACHE_V2"


def read_cache_v2_enabled(environ=None) -> bool:
    raw = (os.environ if environ is None else environ).get(READ_CACHE_V2_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{READ_CACHE_V2_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"
