"""r209 OP12 step 1: fake-only RECORD selection by today's open-capture delta."""
from __future__ import annotations

from collections import Counter
from contextlib import redirect_stderr
from dataclasses import replace
from decimal import Decimal
import io
import json

import pytest

from realtime.advanced_options_selection_c6 import OptionSide
from realtime.advanced_options_slot_selection import (
    ZERO_DTE_SELECTION_ANCHOR_RECORD_EVENT,
    ZERO_DTE_SELECTION_ANCHOR_RECORD_FAILED_EVENT,
    ZERO_DTE_SELECTION_ANCHOR_SETTING,
    ZeroDTESelectionAnchorMode,
    prepare_zero_dte_selection_anchor,
    record_zero_dte_selection_anchor,
    zero_dte_selection_anchor_documents,
)
from tests.realtime.test_options_slot_selection_al11 import (
    MONDAY,
    _allocate,
    _executor,
    _raw_capture,
    setup,
)


def _with_delta(rows):
    values = {}
    for row in rows:
        if row.dte_for(MONDAY) != 0:
            values[row.contract_ticker] = row
            continue
        distance = abs(row.strike - Decimal("100"))
        magnitude = Decimal("0.40") + distance / Decimal("100")
        values[row.contract_ticker] = replace(
            row,
            delta=magnitude if row.option_side is OptionSide.CALL else -magnitude,
        )
    return tuple(values[row.contract_ticker] for row in rows)


@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), ("record", "RECORD")])
def test_switch_defaults_off_and_record_is_accepted(raw, expected):
    environ = {} if raw is None else {ZERO_DTE_SELECTION_ANCHOR_SETTING: raw}
    assert prepare_zero_dte_selection_anchor(environ).value == expected


def test_invalid_and_on_are_refused_record_first():
    with pytest.raises(ValueError, match=ZERO_DTE_SELECTION_ANCHOR_SETTING):
        prepare_zero_dte_selection_anchor({ZERO_DTE_SELECTION_ANCHOR_SETTING: "sometimes"})
    with pytest.raises(ValueError, match="RECORD first"):
        prepare_zero_dte_selection_anchor({ZERO_DTE_SELECTION_ANCHOR_SETTING: "ON"})


def test_record_logs_delta_candidates_beside_current_without_changing_allocation(setup):
    _profile, rows, resolution, selected = setup
    rows = _with_delta(rows)
    documents = zero_dte_selection_anchor_documents(
        selected=selected,
        candidates=rows,
        resolution=resolution,
        session_date=MONDAY,
    )
    summary, *names = documents
    assert summary["part"] == "summary" and summary["mode"] == "RECORD" and summary["applied"] is False
    assert summary["current_count"] == summary["delta_anchored_count"] > 0
    spy = next(document for document in names if document["underlying"] == "SPY")
    assert spy["count"] == len(spy["current"]) == len(spy["delta_anchored"])
    assert Counter(row["side"] for row in spy["current"]) == Counter(
        row["side"] for row in spy["delta_anchored"]
    )
    for side in ("CALL", "PUT"):
        chosen = [Decimal(row["abs_delta"]) for row in spy["delta_anchored"] if row["side"] == side]
        assert chosen == sorted(chosen, key=lambda value: abs(value - Decimal("0.400")))

    before = selected.allocation_sha256
    lines = []
    record_zero_dte_selection_anchor(
        ZeroDTESelectionAnchorMode.RECORD,
        selected=selected,
        candidates=rows,
        resolution=resolution,
        session_date=MONDAY,
        emit=lambda event, document: lines.append((event, document)),
    )
    assert selected.allocation_sha256 == before
    assert len(lines) == len(documents)
    assert {event for event, _document in lines} == {ZERO_DTE_SELECTION_ANCHOR_RECORD_EVENT}


def test_off_does_not_inspect_inputs():
    record_zero_dte_selection_anchor(
        ZeroDTESelectionAnchorMode.OFF,
        selected=None,
        candidates=None,
        resolution=None,
        session_date=None,
        emit=lambda *_args: pytest.fail("OFF emitted a line"),
    )


def test_record_failure_logs_one_line_and_never_raises():
    lines = []
    record_zero_dte_selection_anchor(
        ZeroDTESelectionAnchorMode.RECORD,
        selected=None,  # unreadable inputs: the documents raise
        candidates=None,
        resolution=None,
        session_date=MONDAY,
        emit=lambda event, document: lines.append((event, document)),
    )
    assert [event for event, _document in lines] == [ZERO_DTE_SELECTION_ANCHOR_RECORD_FAILED_EVENT]
    assert lines[0][1]["kept"] == "TODAY"


def test_lifecycle_record_logs_after_al11_and_keeps_its_allocation():
    capture = _raw_capture()
    off_allocation = _allocate(_executor(capture), capture)[1]
    executor = _executor(
        capture,
        _zero_dte_selection_anchor=ZeroDTESelectionAnchorMode.RECORD,
    )
    stderr = io.StringIO()
    with redirect_stderr(stderr):
        _filtered, recorded_allocation = _allocate(executor, capture)
    lines = []
    for raw in stderr.getvalue().splitlines():
        event, _, body = raw.partition(" ")
        if event == ZERO_DTE_SELECTION_ANCHOR_RECORD_EVENT:
            lines.append(json.loads(body))
    assert recorded_allocation.allocation_sha256 == off_allocation.allocation_sha256
    assert lines[0]["part"] == "summary" and lines[0]["applied"] is False
    assert any(line.get("underlying") == "SPY" for line in lines[1:])
