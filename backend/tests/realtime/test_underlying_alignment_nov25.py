"""Nov 25: REALTIME_V3_UNDERLYING_ALIGNMENT_RECORD on the Options window - name the stock behind
OPTION_EVENT_UNDERLYING_NOT_ALIGNED.

Options E:19:55 (Nov 24) and E:17:40 (Nov 25) were deferred OPTION_EVENT_UNDERLYING_NOT_ALIGNED to their deadlines and
never ran, and no line said which underlying or which limit. The check now keeps, as diagnostics only, each refused
name with the condition it broke; RECORD prints it once per window and block shape. The check's evidence, codes and
decision are unchanged in every mode.
"""
from __future__ import annotations

import inspect
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from realtime import advanced_options_underlying_alignment as alignment
from realtime.advanced_options_rolling_producer import (
    OPTION_EVENT_UNDERLYING_NOT_ALIGNED,
    AdvancedOptionsRollingPreflightBlocked,
    _result,
)
from realtime.advanced_options_underlying_alignment import (
    UNDERLYING_ALIGNMENT_EVENT,
    UNDERLYING_ALIGNMENT_RECORD_SETTING,
    record_underlying_alignment,
    underlying_alignment_document,
    underlying_alignment_record_mode,
)
from realtime.advanced_options_underlying_snapshot import (
    ALIGNMENT_OPTION_AFTER_DECISION,
    ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT,
    ALIGNMENT_PRICE_AFTER_DECISION,
    ALIGNMENT_PRICE_AGE_ABOVE_LIMIT,
    UnderlyingSnapshotTick,
    alignment_failures,
)
from tests.realtime.test_underlying_degrade_r106_window import _run, _snapshot_plan

UTC = timezone.utc
T0 = datetime(2026, 11, 25, 17, 42, 42, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, raising=False)
    alignment._SEEN.clear()
    yield
    alignment._SEEN.clear()


def _lines(text):
    return [json.loads(line) for line in text.splitlines()
            if line.startswith("{") and f'"{UNDERLYING_ALIGNMENT_EVENT}"' in line]


# --- the switch --------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), ("  ", "OFF"), (" off ", "OFF"),
                                           ("record", "RECORD"), (" RECORD ", "RECORD")))
def test_switch_values(raw, mode):
    assert underlying_alignment_record_mode({} if raw is None else {UNDERLYING_ALIGNMENT_RECORD_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("ON", "YES", "1", "TRUE", "RECORDED"))
def test_switch_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=UNDERLYING_ALIGNMENT_RECORD_SETTING):
        underlying_alignment_record_mode({UNDERLYING_ALIGNMENT_RECORD_SETTING: raw})


def test_the_window_service_checks_the_switch_at_start(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, "ON")
    with pytest.raises(ValueError, match=UNDERLYING_ALIGNMENT_RECORD_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for good in ("OFF", "RECORD"):
        monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, good)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_window_loop_calls_the_record_for_a_blocked_check():
    from realtime import advanced_options_p8_roles as roles

    source = inspect.getsource(roles)
    assert "record_underlying_alignment(window_key, error)" in source
    assert source.index("record_one_name_block(window_key, error)") < source.index(
        "record_underlying_alignment(window_key, error)") < source.index("record_underlying_degrade(window_key, error)")


# --- the conditions (pure), the same four tests as require_usable ------------------------------------------------------


@pytest.mark.parametrize(("price_s", "option_s", "expected"), (
    (-2, -0.1, ()),
    (-300, -0.1, ()),  # exactly at the limit is usable
    (-301, -0.1, (ALIGNMENT_PRICE_AGE_ABOVE_LIMIT, ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT)),
    (-200, -0.1, ()),
    (-2, -302.5, (ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT,)),
    (5, -0.1, (ALIGNMENT_PRICE_AFTER_DECISION,)),
    (-2, 1, (ALIGNMENT_OPTION_AFTER_DECISION,)),
    (-400, -400, (ALIGNMENT_PRICE_AGE_ABOVE_LIMIT,)),
))
def test_alignment_failures_name_what_require_usable_refuses(price_s, option_s, expected):
    price_at, option_at = T0 + timedelta(seconds=price_s), T0 + timedelta(seconds=option_s)
    detail = alignment_failures(price_at, T0, option_at, 300)
    assert detail["conditions"] == expected
    assert detail["maximum_seconds"] == 300 and detail["price_age_seconds"] == round(-price_s, 3)
    assert detail["option_minus_price_seconds"] == round(option_s - price_s, 3)
    assert detail["known_at"] == T0.isoformat()
    # the decision itself: the conditions are empty exactly when require_usable passes
    tick = SimpleTick(price_at)
    try:
        UnderlyingSnapshotTick.require_usable(tick, T0, option_at)
        usable = True
    except ValueError:
        usable = False
    assert usable is (expected == ())


class SimpleTick:
    """What require_usable reads from a tick (its evidence's market time and the limit)."""

    maximum_price_age_seconds = 300

    def __init__(self, market_time):
        self.evidence = type("Evidence", (), {"market_time": market_time})()


# --- the rolling check keeps the names, and nothing else changes -------------------------------------------------------


def _rebound(plan, binding, *, reviewed_before, prices_before):
    """The plan with a binding reviewed `reviewed_before` s before `known_at` and each price `prices_before[name]` s
    before it (others keep theirs). The binding itself requires every price fresh at its own review time, so a price
    can be over the limit only at the window's later `known_at`: the shape of a snapshot reviewed minutes before the
    cutoff."""
    known = plan.known_at
    prices = tuple(
        replace(price, market_time=known - timedelta(seconds=prices_before[price.ticker]))
        if price.ticker in prices_before else price
        for price in binding.prices
    )
    moved = replace(binding, reviewed_at=known - timedelta(seconds=reviewed_before), prices=prices, binding_sha256="")
    return replace(plan, equity_live_head_binding=moved)


def _misaligned(plan, binding, name, seconds_before):
    """`name`'s price `seconds_before` s old at `known_at` (reviewed 150 s before it); the other names' 160 s."""
    others = {price.ticker: 160 for price in binding.prices if price.ticker != name}
    return _rebound(plan, binding, reviewed_before=150, prices_before={**others, name: seconds_before})


def _blocked(plan, rows, contracts, equities):
    state, evidence, diagnostics, _degraded = _run(rows, plan, contracts, equities)
    assert state is None
    return evidence, diagnostics, AdvancedOptionsRollingPreflightBlocked(_result(plan, evidence, None, diagnostics))


def test_a_clean_snapshot_window_has_no_name_and_passes():
    plan, rows, contracts, equities, _names, _binding = _snapshot_plan()
    state, _evidence, diagnostics, _degraded = _run(rows, plan, contracts, equities)
    assert state is not None and diagnostics.not_aligned == ()


def test_a_stale_price_is_named_with_its_age_and_the_window_blocks_as_today():
    plan, rows, contracts, equities, names, binding = _snapshot_plan()
    plan = _misaligned(plan, binding, names[1], 400)
    evidence, diagnostics, error = _blocked(plan, rows, contracts, equities)
    assert OPTION_EVENT_UNDERLYING_NOT_ALIGNED in error.result.reason_codes
    assert evidence[-1].reason_codes == (OPTION_EVENT_UNDERLYING_NOT_ALIGNED,)  # the heads row, as today
    ((ticker, items),) = diagnostics.not_aligned
    detail = dict(items)
    assert ticker == names[1]
    assert detail["conditions"] == (ALIGNMENT_PRICE_AGE_ABOVE_LIMIT, ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT)
    assert detail["price_age_seconds"] == 400.0 and detail["maximum_seconds"] == 300
    # fresh when the binding was reviewed (250 s), over the limit at the cutoff 150 s later
    assert detail["review_to_known_seconds"] == 150.0 and detail["price_age_at_review_seconds"] == 250.0
    assert detail["reviewed_at"] == (plan.known_at - timedelta(seconds=150)).isoformat()
    assert detail["price_contract"] == f"O:{names[1]}261021C00500000"
    assert detail["option_market_time"] == (plan.known_at - timedelta(milliseconds=100)).isoformat()
    hash(diagnostics)  # stays hashable like the rest of the record


def test_the_evidence_does_not_depend_on_the_switch(monkeypatch):
    plan, rows, contracts, equities, names, binding = _snapshot_plan()
    plan = _misaligned(plan, binding, names[0], 350)
    off_evidence, _d, off_error = _blocked(plan, rows, contracts, equities)
    monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, "RECORD")
    record_evidence, _d, record_error = _blocked(plan, rows, contracts, equities)
    assert off_evidence == record_evidence
    assert off_error.result.preflight_sha256 == record_error.result.preflight_sha256
    assert off_error.result.reason_codes == record_error.result.reason_codes


def test_two_names_are_both_named_with_their_own_condition():
    """names[0]: price aged past the limit by `known_at`; names[1]: a fresh price but the name's newest option event
    of the session 400 s older than it (quotes stalled on that name)."""
    plan, rows, contracts, equities, names, binding = _snapshot_plan()
    plan = _rebound(plan, binding, reviewed_before=100, prices_before={names[0]: 320, names[1]: 120})
    stalled = {row["instrument_id"] for row in contracts if row["underlying_security_id"] == f"security-{names[1]}"}
    old = plan.known_at - timedelta(seconds=450)
    rows = tuple({**row, "event_at": old} if row["instrument_id"] in stalled else row for row in rows)
    _evidence, diagnostics, _error = _blocked(plan, rows, contracts, equities)
    found = {ticker: dict(items) for ticker, items in diagnostics.not_aligned}
    assert found[names[0]]["conditions"] == (ALIGNMENT_PRICE_AGE_ABOVE_LIMIT, ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT)
    assert found[names[1]]["conditions"] == (ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT,)
    assert found[names[1]]["option_minus_price_seconds"] == -330.0 and found[names[1]]["price_age_seconds"] == 120.0


# --- the RECORD line ---------------------------------------------------------------------------------------------------


def _stale_error():
    plan, rows, contracts, equities, names, binding = _snapshot_plan()
    plan = _misaligned(plan, binding, names[1], 400)
    return names, _blocked(plan, rows, contracts, equities)[2]


def test_off_prints_nothing(capsys):
    _names, error = _stale_error()
    record_underlying_alignment("w1", error)
    assert _lines(capsys.readouterr().out) == []


def test_record_prints_the_name_once_per_window_and_shape(monkeypatch, capsys):
    names, error = _stale_error()
    monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, "RECORD")
    for _attempt in range(3):  # the retries of one window
        record_underlying_alignment("w1", error)
    record_underlying_alignment("w2", error)  # the next window says it again
    lines = _lines(capsys.readouterr().out)
    assert [line["window_id"] for line in lines] == ["w1", "w2"]
    line = lines[0]
    assert line["names_count"] == 1 and list(line["names"]) == [names[1]]
    assert line["names"][names[1]]["conditions"] == [ALIGNMENT_PRICE_AGE_ABOVE_LIMIT,
                                                     ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT]
    assert line["conditions"] == {ALIGNMENT_OPTION_PRICE_SKEW_ABOVE_LIMIT: 1, ALIGNMENT_PRICE_AGE_ABOVE_LIMIT: 1}
    assert line["other_blockers"] == [] and line["alone"] is True and line["detail_found"] is True
    assert line["check"] == "ROLLING" and line["contract"] == "underlying-alignment-record-v1"


def test_other_blocks_have_no_document():
    from tests.realtime.test_underlying_degrade_r106_window import _amzn_out, _run as run_names

    plan, rows, contracts, equities, _by_name = _amzn_out()
    state, evidence, diagnostics, _degraded = run_names(rows, plan, contracts, equities)
    assert state is None
    error = AdvancedOptionsRollingPreflightBlocked(_result(plan, evidence, None, diagnostics))
    assert underlying_alignment_document("w", error) is None
    assert underlying_alignment_document("w", ValueError("other")) is None


def test_the_record_never_raises(monkeypatch, capsys):
    monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, "RECORD")
    broken = AdvancedOptionsRollingPreflightBlocked.__new__(AdvancedOptionsRollingPreflightBlocked)
    record_underlying_alignment("w", broken)  # no `.result`
    monkeypatch.setenv(UNDERLYING_ALIGNMENT_RECORD_SETTING, "BAD")
    _names, error = _stale_error()
    record_underlying_alignment("w", error)  # an invalid value is refused at start, never here
    assert _lines(capsys.readouterr().out) == []
