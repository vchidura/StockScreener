"""r205 (Dec 3 2026, "perm"): the switches made permanent are no longer read anywhere, a value still set is ignored,
and the RECORD pieces approved to go with r205 (W1 / W2 / W3 / W11) still start with the removed keys absent.

Removed (code always ON): REALTIME_V2_MANIFEST_BOUND_AS_STORED, REALTIME_V2_TICKER_PAGE_SPLIT,
REALTIME_V2_TICKER_QUOTES_SNAPSHOT, REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP, REALTIME_V2_API_LIVE_1M_QUOTES,
REALTIME_V2_API_READ_CACHE_V2, REALTIME_V2_API_BATCH_READ_MODEL, REALTIME_V2_API_BATCH_SET_READS.
REALTIME_V3_P8_STATE_AT_ACTIVATION keeps its ON mode only (BIND is permanent; tests in test_p8_state_at_activation_dec1).
ON parity with the base tree: test_ticker_page_split_dec1 (r205_on_parity).
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[2]
REMOVED = (
    "REALTIME_V2_MANIFEST_BOUND_AS_STORED",
    "REALTIME_V2_TICKER_PAGE_SPLIT",
    "REALTIME_V2_TICKER_QUOTES_SNAPSHOT",
    "REALTIME_V2_EQUITY_FIRST_WINDOW_WARMUP",
    "REALTIME_V2_API_LIVE_1M_QUOTES",
    "REALTIME_V2_API_READ_CACHE_V2",
    "REALTIME_V2_API_BATCH_READ_MODEL",
    "REALTIME_V2_API_BATCH_SET_READS",
)


def _string_constants(path):
    tree = ast.parse(path.read_text(encoding="utf-8"), str(path))
    return {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)}


def test_no_production_module_names_a_removed_key():
    """A key is read through its name as a string constant (os.environ.get(...), a *_SWITCH constant); none is left in
    realtime/, options/ or scripts/ (comments and docstrings that tell the history are not string constants)."""
    found = {}
    for folder in ("realtime", "options", "scripts"):
        for path in sorted((BACKEND / folder).rglob("*.py")):
            names = _string_constants(path) & set(REMOVED)
            if names:
                found[str(path.relative_to(BACKEND))] = sorted(names)
    assert found == {}
    assert not (BACKEND / "realtime" / "read_cache_v2.py").exists()


@pytest.mark.parametrize("value", ["OFF", "DUAL", "RECORD", "garbage"])
def test_a_removed_key_still_set_is_ignored_by_every_reader_that_started_on_it(monkeypatch, value):
    """Compose may still carry the keys when r205 starts (removal and image change in either order): nothing raises
    and nothing turns OFF."""
    from realtime.lineage_head import HOT_MANIFEST_STORED_LIMIT, require_bounded_manifest, stored_manifest_bytes
    from realtime.portal_api_serving import READ_CACHE_V2_POLICY, response_cache_seconds
    from realtime.ticker_repository import TICKER_CHART_CACHE_SIZE, RealtimeTickerWorkspaceRepository

    for key in REMOVED:
        monkeypatch.setenv(key, value)
    repository = RealtimeTickerWorkspaceRepository(lambda: None)
    assert repository._chart_cache._limit == TICKER_CHART_CACHE_SIZE == 320
    assert not hasattr(repository, "_page_split_mode") and not hasattr(repository, "_live_1m_quotes")
    assert READ_CACHE_V2_POLICY and response_cache_seconds("GET", "/api/stocks/market-board", []) == 10.0
    # A: a hot manifest is measured as stored whatever the key says (the canonical 10 KiB bound no longer applies).
    big = dict(pad="x" * 12_000)
    assert stored_manifest_bytes(big) <= HOT_MANIFEST_STORED_LIMIT
    assert require_bounded_manifest(big, name="probe") is big
    with pytest.raises(ValueError, match="as stored"):
        require_bounded_manifest(dict(pad="x" * HOT_MANIFEST_STORED_LIMIT), name="probe")


# ---- W1 / W2 / W3 / W11 RECORD start with the removed keys absent (integrator constraint, Dec 3) -------------------
# r205 touches none of their prerequisites (REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES, REALTIME_V3_O1_O3_ACTIVITY_SHADOW,
# REALTIME_V3_OS_ACTIVITY_INPUT, REALTIME_V3_OPTIONS_SIGNAL_ROUTE, REALTIME_V3_OPTIONS_BROAD_SELECTOR stay switches);
# these pin that their start checks pass in an environment without any removed key.

def _clean(monkeypatch):
    for key in REMOVED + ("REALTIME_V3_P8_STATE_AT_ACTIVATION",):
        monkeypatch.delenv(key, raising=False)


def test_w1_rest_cutoff_mark_record_starts(monkeypatch):
    from realtime.options_rest_cutoff_mark import RestCutoffMarkMode, prepare_rest_cutoff_mark

    _clean(monkeypatch)
    environ = {"REALTIME_V3_REST_CUTOFF_MARK": "RECORD", "REALTIME_V3_OPTIONS_REST_CUTOFF_QUOTES": "RECORD",
               "REALTIME_V3_OS_CHAIN_PRICE": "RECORD", "REALTIME_V3_OS_EXPRESSION_CATALOG": "RECORD"}
    assert prepare_rest_cutoff_mark(environ) is RestCutoffMarkMode.RECORD


def test_w2_rest_activity_record_starts(monkeypatch):
    from realtime.advanced_options_o3_activity_policy import RecordMode, prepare_o3_activity_policy

    _clean(monkeypatch)
    environ = {"REALTIME_V3_O1_O3_REST_ACTIVITY": "RECORD", "REALTIME_V3_O1_O3_ACTIVITY_SHADOW": "RECORD",
               "REALTIME_V3_OS_ACTIVITY_INPUT": "ON"}
    assert prepare_o3_activity_policy(environ) == (RecordMode.RECORD, RecordMode.OFF)


def test_w3_signal_route_kept_record_starts(monkeypatch):
    from realtime.options_signal_route import SignalRouteMode, signal_route_kept_mode, signal_route_mode

    _clean(monkeypatch)
    environ = {"REALTIME_V3_OPTIONS_SIGNAL_ROUTE": "RECORD", "REALTIME_V3_OPTIONS_SIGNAL_ROUTE_KEPT": "RECORD"}
    assert signal_route_mode(environ) is SignalRouteMode.RECORD
    assert signal_route_kept_mode(environ) is SignalRouteMode.RECORD


def test_w11_relative_baseline_record_starts(monkeypatch):
    from realtime import options_relative_baseline as own

    _clean(monkeypatch)
    assert own.relative_baseline_mode({"REALTIME_V3_OPTIONS_RELATIVE_BASELINE": "RECORD",
                                       "REALTIME_V3_OPTIONS_BROAD_SELECTOR": "V2"}) == "RECORD"
    assert own.start_relative_baseline_compare("RECORD") is not None
