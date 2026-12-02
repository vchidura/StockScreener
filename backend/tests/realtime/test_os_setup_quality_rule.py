"""OS setup quality v1: setups, re-arm, the issue gate and the market-wide flag."""
import pytest

from options import os_setup_quality as rule

PRIOR, HALF = 100.0, 1.0  # band 99 to 101


def _setups(closes, slots=None, **options):
    slots = list(range(len(closes))) if slots is None else slots
    return [(item.slot, item.side, item.number, item.gap) for item in rule.setups(closes, slots, PRIOR, HALF, **options)]


def test_one_setup_while_the_stock_stays_outside_and_the_wiggle_is_not_a_second_one():
    # out, a close nearer the prior close but still outside, out further: the live OS2 pattern
    assert _setups([100, 102, 101.5, 103, 104]) == [(1, 1, 1, False)]


def test_a_held_gap_is_a_setup_and_the_edge_is_inside():
    assert _setups([98.5, 98.0]) == [(0, -1, 1, True)]
    assert _setups([101.0, 99.0]) == []


def test_rearm_needs_three_closes_inside_and_then_counts_the_second_setup():
    assert _setups([102, 100, 100, 102]) == [(0, 1, 1, True)]
    assert _setups([102, 100, 100, 100, 102]) == [(0, 1, 1, True), (4, 1, 2, False)]
    assert _setups([102, 100, 102], rearm=1) == [(0, 1, 1, True), (2, 1, 2, False)]


def test_at_most_two_setups_a_direction_and_the_other_direction_is_its_own():
    closes = [102, 100, 100, 100, 102, 100, 100, 100, 102, 98]
    assert _setups(closes) == [(0, 1, 1, True), (4, 1, 2, False), (9, -1, 1, False)]
    assert len(_setups(closes, maximum=None)) == 4


def test_a_missing_bar_is_not_read_across():
    assert _setups([100, 102], slots=[0, 2]) == []                    # the bar before the break is missing
    assert _setups([102, 100, 100, 100, 102], slots=[1, 2, 3, 4, 5]) == [(5, 1, 1, False)]  # no open: armed by re-arming
    assert _setups([100, 100, 100, 102], slots=[0, 1, 3, 4]) == [(4, 1, 1, False)]


def test_issue_gate_and_market_wide():
    assert rule.still_outside(1, 101.5, PRIOR, HALF) and not rule.still_outside(1, 100.9, PRIOR, HALF)
    assert not rule.still_outside(-1, 101.5, PRIOR, HALF)
    assert rule.market_wide([1] * 4 + [0] * 6, 1) == (True, 0.4)
    assert rule.market_wide([1] * 3 + [0] * 7, 1) == (False, 0.3)
    assert rule.market_wide({"A": 1, "B": 1}, 1) == (False, None)    # too few names to say


def test_inputs_are_checked_and_the_policy_is_stamped():
    with pytest.raises(ValueError):
        rule.setups([100], [0, 1], PRIOR, HALF)
    assert len(rule.POLICY_SHA256) == 64 and rule.POLICY_DOCUMENT["version"] == "os_setup_quality_v1"
