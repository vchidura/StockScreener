"""r208 (Dec 4 2026): an O3 lane blocked by Equity context keeps no invocations.

r206 / r207 rebuilt the blocked O3 lane with its invocations, which AdvancedOptionsLaneInputs refuses, so window
assembly raised ValueError instead of blocking the lane (advanced_options_native_loader.py, after _load_o3).
"""
import inspect

import pytest

from realtime import advanced_options_native_loader as loader
from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs


def test_base_shape_raises_with_invocations_kept():
    # the r206 / r207 construction: blocked reasons plus the lane's invocations
    with pytest.raises(ValueError, match="cannot retain invocations"):
        AdvancedOptionsLaneInputs(invocations=(object(),), blocked_reason_codes=("EQUITY_CONTEXT_UNAVAILABLE",))


def test_blocked_lane_drops_invocations_and_merges_reasons():
    lane = AdvancedOptionsLaneInputs(invocations=(object(), object()))
    blocked = loader._block_lane_on_context(lane, ("equity_context_unavailable", "EQUITY_CONTEXT_STALE"))
    assert blocked.invocations == ()
    assert blocked.blocked_reason_codes == ("EQUITY_CONTEXT_STALE", "EQUITY_CONTEXT_UNAVAILABLE")


def test_already_blocked_lane_keeps_its_reasons_sorted_and_deduplicated():
    lane = AdvancedOptionsLaneInputs(blocked_reason_codes=("O3_INPUT_MISSING", "EQUITY_CONTEXT_STALE"))
    blocked = loader._block_lane_on_context(lane, ("EQUITY_CONTEXT_STALE",))
    assert blocked.invocations == ()
    assert blocked.blocked_reason_codes == ("EQUITY_CONTEXT_STALE", "O3_INPUT_MISSING")


def test_loader_uses_the_helper_only_when_context_reasons_exist():
    source = inspect.getsource(loader.load_advanced_options_native_inputs) if hasattr(
        loader, "load_advanced_options_native_inputs") else inspect.getsource(loader)
    assert "o3 = _block_lane_on_context(o3, o3_context_reasons)" in source
    assert "invocations=o3.invocations" not in inspect.getsource(loader)
