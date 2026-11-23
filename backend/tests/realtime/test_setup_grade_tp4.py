"""G102 TP4 (Nov 22): the setup-quality grade counts both sides of the direction vote.
OFF (default) keeps the grade as it was: the ladder on the number of direction reasons, bull and bear together
(Nov 20 close: 193 of 225 setups A/A+, 183 of those with opposing points, all 11 Neutral setups graded).
V2 grades the net vote points of the bias side over the opposing side; a Neutral setup has no grade."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[2]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from equity.plan_switches import (  # noqa: E402
    PLAN_STOPS_BEYOND_ENTRY_SWITCH, SETUP_GRADE_SWITCH, setup_grade_rule, validate_plan_switches,
)
from equity.setup_composition import (  # noqa: E402
    SETUP_GRADE_NONE, DirectionComposition, compose_setup_confluence,
)

# Stored setups of the Nov 20 2026 close publication: (ticker, interval, bias, conviction, bull points, bear points,
# number of reasons, stored grade, V2 grade).
STORED = (
    ("AAPL", "1d", "Bullish", "Moderate", 5, 3, 8, "A+", "B-"),
    ("AAPL", "1h", "Bearish", "Low", 4, 5, 9, "A+", "C"),
    ("AAPL", "1mo", "Bullish", "High", 4, 1, 5, "A", "B"),
    ("CRWD", "30m", "Bearish", "Low", 5, 6, 10, "A+", "C"),
    ("PANW", "1h", "Neutral", "Conflicted", 5, 5, 10, "A+", SETUP_GRADE_NONE),
    ("CVX", "30m", "Neutral", "Conflicted", 3, 3, 6, "A", SETUP_GRADE_NONE),
    ("XLE", "30m", "Bearish", "High", 0, 7, 6, "A", "A+"),
    ("AMZN", "1h", "Bearish", "Moderate", 4, 6, 10, "A+", "B-"),
)


def _direction(bias, conviction, bull, bear, reasons):
    return DirectionComposition(
        direction=bias, conviction=conviction, bull_signals=bull, bear_signals=bear,
        signal_reasons=tuple(f"reason {index}" for index in range(reasons)), support_gaps=(), resistance_gaps=(),
        bull_fvgs=(), bear_fvgs=(), zones=())


def _old_rule(reasons):
    count = len(reasons)
    grade = (
        "A+" if count >= 7
        else "A" if count >= 5
        else "B+" if count >= 4
        else "B" if count >= 3
        else "B-" if count >= 2
        else "C"
    )
    return {"grade": grade, "count": count}


@pytest.mark.parametrize("row", STORED, ids=lambda row: f"{row[0]}-{row[1]}")
def test_off_reproduces_the_stored_grade(row):
    _, _, bias, conviction, bull, bear, reasons, stored, _ = row
    direction = _direction(bias, conviction, bull, bear, reasons)
    expected = {"grade": stored, "count": reasons}
    assert compose_setup_confluence(direction.signal_reasons) == expected
    assert compose_setup_confluence(direction.signal_reasons, direction=direction, grade_rule="OFF") == expected
    assert list(compose_setup_confluence(direction.signal_reasons, direction=direction)) == ["grade", "count"]


def test_off_equals_the_previous_rule_for_every_count():
    for count in range(0, 20):
        reasons = tuple(str(index) for index in range(count))
        assert compose_setup_confluence(reasons) == _old_rule(reasons)
        assert compose_setup_confluence(reasons, direction=None, grade_rule="OFF") == _old_rule(reasons)


@pytest.mark.parametrize("row", STORED, ids=lambda row: f"{row[0]}-{row[1]}")
def test_v2_grades_the_stored_setups_by_net_points(row):
    _, _, bias, conviction, bull, bear, reasons, _, expected = row
    direction = _direction(bias, conviction, bull, bear, reasons)
    result = compose_setup_confluence(direction.signal_reasons, direction=direction, grade_rule="V2")
    assert result["grade"] == expected
    assert result["count"] == reasons  # still the number of listed inputs, as the page words it
    assert result["rule"] == "V2"
    assert (result["supporting"], result["opposing"]) == (max(bull, bear), min(bull, bear))
    assert result["net"] == abs(bull - bear)


@pytest.mark.parametrize("net,grade", [(1, "C"), (2, "B-"), (3, "B"), (4, "B+"), (5, "A"), (6, "A"), (7, "A+"), (11, "A+")])
def test_v2_ladder_on_net_points(net, grade):
    for opposing in (0, 1, 3):
        for bias, bull, bear in (("Bullish", net + opposing, opposing), ("Bearish", opposing, net + opposing)):
            result = compose_setup_confluence(("x",) * 9, direction=_direction(bias, "High", bull, bear, 9), grade_rule="V2")
            assert result["grade"] == grade
            assert result["reason"] is None
            assert result["agreement"] == round((net + opposing) / (net + 2 * opposing), 2)


def test_v2_opposing_evidence_lowers_the_grade():
    def grade(bear):
        direction = _direction("Bullish", "High", 7, bear, 7 + bear)
        return compose_setup_confluence(direction.signal_reasons, direction=direction, grade_rule="V2")["grade"]
    assert [grade(bear) for bear in range(0, 7)] == ["A+", "A", "A", "B+", "B", "B-", "C"]
    # under OFF the same opposing inputs raised the count and kept the top grade
    assert compose_setup_confluence(("x",) * 13)["grade"] == "A+"


def test_v2_neutral_has_no_grade_and_says_why():
    conflicted = compose_setup_confluence(("x",) * 8, direction=_direction("Neutral", "Conflicted", 4, 4, 8), grade_rule="V2")
    assert conflicted == {"grade": "N/A", "count": 8, "rule": "V2", "supporting": 4, "opposing": 4, "net": 0,
                          "agreement": 0.5, "reason": "CONFLICTED"}
    empty = compose_setup_confluence((), direction=_direction("Neutral", "None", 0, 0, 0), grade_rule="V2")
    assert empty == {"grade": "N/A", "count": 0, "rule": "V2", "supporting": 0, "opposing": 0, "net": 0,
                     "agreement": None, "reason": "NO_INPUTS"}
    # the page's "Signal confluence" check reads /^[AB]/ on the grade: no grade does not pass it
    assert SETUP_GRADE_NONE[0] not in "AB"


def test_v2_needs_the_direction_and_an_unknown_rule_is_refused():
    with pytest.raises(ValueError):
        compose_setup_confluence(("x",), grade_rule="V2")
    for bad in ("ON", "v2", "", "V3"):
        with pytest.raises(ValueError):
            compose_setup_confluence(("x",), direction=_direction("Bullish", "High", 3, 1, 1), grade_rule=bad)


def test_switch_values():
    assert setup_grade_rule({}) == "OFF"
    assert setup_grade_rule({SETUP_GRADE_SWITCH: ""}) == "OFF"
    assert setup_grade_rule({SETUP_GRADE_SWITCH: " off "}) == "OFF"
    assert setup_grade_rule({SETUP_GRADE_SWITCH: " v2 "}) == "V2"
    for bad in ("ON", "1", "true", "V3", "V 2"):
        with pytest.raises(ValueError, match=SETUP_GRADE_SWITCH):
            setup_grade_rule({SETUP_GRADE_SWITCH: bad})


def test_switch_reads_the_process_environment(monkeypatch):
    monkeypatch.delenv(SETUP_GRADE_SWITCH, raising=False)
    assert setup_grade_rule() == "OFF"
    monkeypatch.setenv(SETUP_GRADE_SWITCH, "V2")
    assert setup_grade_rule() == "V2"
    monkeypatch.setenv(SETUP_GRADE_SWITCH, "yes")
    with pytest.raises(ValueError):
        setup_grade_rule()


def test_start_validation_covers_the_grade_switch():
    assert validate_plan_switches({}) == {PLAN_STOPS_BEYOND_ENTRY_SWITCH: "OFF"}
    assert validate_plan_switches({SETUP_GRADE_SWITCH: "OFF"}) == {PLAN_STOPS_BEYOND_ENTRY_SWITCH: "OFF"}
    assert validate_plan_switches({SETUP_GRADE_SWITCH: "V2"}) == {
        PLAN_STOPS_BEYOND_ENTRY_SWITCH: "OFF", SETUP_GRADE_SWITCH: "V2"}
    with pytest.raises(ValueError, match=SETUP_GRADE_SWITCH):
        validate_plan_switches({SETUP_GRADE_SWITCH: "ON"})


def test_the_projection_passes_the_switch_once():
    source = (BACKEND_DIR / "equity" / "materialization.py").read_text(encoding="utf-8")
    assert source.count("grade_rule=setup_grade_rule()") == 1
    assert source.count("compose_setup_confluence(") == 1


def test_stored_setups_are_regraded_at_read_without_touching_the_stored_payload():
    # Nov 22: the API with the V2 rule shows the V2 grade on setups published under the old rule.
    from equity.setup_composition import regrade_stored_setups

    stored = {"ticker": "AAPL", "setups": {
        "1h": {"direction": {"bias": "Bearish", "conviction": "Low", "bull_signals": 4, "bear_signals": 5},
               "confluence": {"grade": "A+", "count": 9}, "stops": [1]},
        "1d": {"direction": {"bias": "Neutral", "conviction": "Conflicted", "bull_signals": 4, "bear_signals": 4},
               "confluence": {"grade": "A+", "count": 8}},
        "1wk": {"direction": {"bias": "Bullish", "conviction": "High", "bull_signals": 9, "bear_signals": 1},
                "confluence": {"grade": "B", "count": 3, "rule": "V2", "supporting": 9, "opposing": 1, "net": 8}},
        "1mo": {"direction": {"bias": "Bullish"}, "confluence": {"grade": "A", "count": 5}},
    }}
    before = repr(stored)
    read = regrade_stored_setups(stored)
    assert repr(stored) == before
    assert read["ticker"] == "AAPL" and read["setups"]["1h"]["stops"] == [1]
    assert read["setups"]["1h"]["confluence"] == {
        "grade": "C", "count": 9, "rule": "V2", "supporting": 5, "opposing": 4, "net": 1, "agreement": 0.56,
        "reason": None, "regraded_at_read": True}
    assert read["setups"]["1d"]["confluence"]["grade"] == "N/A"
    assert read["setups"]["1d"]["confluence"]["reason"] == "CONFLICTED"
    # Already V2, or without the points: as stored.
    assert read["setups"]["1wk"] is stored["setups"]["1wk"]
    assert read["setups"]["1mo"] is stored["setups"]["1mo"]
    for other in (None, [], {"setups": None}, {"x": 1}):
        assert regrade_stored_setups(other) is other
