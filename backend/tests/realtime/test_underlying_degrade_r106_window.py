"""G102 R106 / A2.2 (Nov 22): REALTIME_V3_UNDERLYING_DEGRADE on the Options window - degrade per underlying.

Nov 20 E:14:35: the provider's AMZN option quotes stopped, 24 of 24 AMZN contracts had no quote of the session, and the
per-name limit of the rolling check (then of the mark check) blocked the window for all 16 names.
OFF / RECORD: every hash and stored document as it is. ON: the names above the limit, within the cap
(max(1, min(2, names // 8))) and not every name, are UNAVAILABLE for the window and the others run; above the cap or
every name: today's block with today's codes; a window with no name above the limit is the same as OFF, hash for hash.
"""
from __future__ import annotations

import inspect
import json
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest

from realtime import advanced_options_mark_producer as mark_module
from realtime import advanced_options_native_loader as loader
from realtime import advanced_options_rolling_producer as rolling_module
from realtime import advanced_options_underlying_degrade as degrade
from realtime.advanced_options_mark_producer import (
    AdvancedOptionsMarkPreflightBlocked,
    AdvancedOptionsMarkStatus,
    assemble_advanced_options_marks_cursor,
)
from realtime.advanced_options_projection import AdvancedOptionsAlertsPagePublication, _run_summary
from realtime.advanced_options_rolling_producer import (
    AdvancedOptionsRollingPreflightBlocked,
    RollingProducerStatus,
    _market_state,
    _result,
    assemble_advanced_options_rolling_state_cursor,
)
from realtime.advanced_options_rolling_repository import decode_advanced_options_rolling_state
from realtime.advanced_options_rolling_state import (
    OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT,
    RollingAvailability,
)
from realtime.advanced_options_underlying_degrade import (
    OPTION_UNDERLYING_UNAVAILABLE,
    OPTION_UNDERLYINGS_DEGRADED,
    UNDERLYING_DEGRADE_EVENT,
    UNDERLYING_DEGRADE_SETTING,
    UNDERLYINGS_DEGRADED_EVENT,
    MemberUnavailable,
    degrade_within_cap,
    maximum_degraded_underlyings,
    record_underlying_degrade,
    report_window_degraded,
    underlying_degrade_document,
    underlying_degrade_mode,
    window_unavailable_underlyers,
)
from realtime.advanced_options_underlying_snapshot import (
    UnderlyingSnapshotBinding,
    UnderlyingSnapshotPrice,
    UnderlyingSnapshotTick,
)
from realtime.contracts import canonical_json
from tests.realtime import test_advanced_options_mark_producer as marks
from tests.realtime import test_advanced_options_rolling_producer as producer
from test_advanced_options_window_tolerance import (
    _five_contracts,
    _mark_rows,
    _rolling as _tolerance_rolling,
    _window_role,
)

LIMIT = OPTION_CONTRACTS_EXCLUDED_ABOVE_LIMIT
INCOMPLETE = "CANONICAL_CURRENT_HEADS_INCOMPLETE"
INVALID = "CANONICAL_CURRENT_HEAD_INVALID"


@pytest.fixture(autouse=True)
def _switch(monkeypatch):
    monkeypatch.delenv(UNDERLYING_DEGRADE_SETTING, raising=False)
    degrade._WINDOW_UNAVAILABLE.clear()
    yield
    degrade._WINDOW_UNAVAILABLE.clear()


def _mode(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(UNDERLYING_DEGRADE_SETTING, raising=False)
    else:
        monkeypatch.setenv(UNDERLYING_DEGRADE_SETTING, value)


def _events(text, event):
    return [json.loads(line) for line in text.splitlines() if line.startswith("{") and f'"{event}"' in line]


# --- the switch, the cap, the typed outcome ----------------------------------------------------------------------------


@pytest.mark.parametrize(("raw", "mode"), ((None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                           (" ON ", "ON")))
def test_switch_values(raw, mode):
    assert underlying_degrade_mode({} if raw is None else {UNDERLYING_DEGRADE_SETTING: raw}) == mode


@pytest.mark.parametrize("raw", ("YES", "1", "TRUE", "ENABLED", "RECORDED"))
def test_switch_refuses_anything_else(raw):
    with pytest.raises(ValueError, match=UNDERLYING_DEGRADE_SETTING):
        underlying_degrade_mode({UNDERLYING_DEGRADE_SETTING: raw})


def test_the_window_service_checks_the_switch_at_start(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(UNDERLYING_DEGRADE_SETTING, "YES")
    with pytest.raises(ValueError, match=UNDERLYING_DEGRADE_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    for good in ("OFF", "RECORD", "ON"):
        monkeypatch.setenv(UNDERLYING_DEGRADE_SETTING, good)
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


@pytest.mark.parametrize(("names", "cap"), ((1, 1), (2, 1), (8, 1), (9, 1), (15, 1), (16, 2), (25, 2), (45, 2), (400, 2)))
def test_the_cap_is_two_of_sixteen_and_one_below(names, cap):
    assert maximum_degraded_underlyings(names) == cap


def test_within_the_cap_never_every_name():
    assert degrade_within_cap(1, 16) and degrade_within_cap(2, 16)
    assert not degrade_within_cap(3, 16) and not degrade_within_cap(0, 16)
    assert degrade_within_cap(1, 2) and not degrade_within_cap(2, 2)
    assert not degrade_within_cap(1, 1)  # the one name is every name
    assert not degrade_within_cap(2, 9)


def test_member_unavailable_is_typed_and_needs_a_code():
    error = MemberUnavailable((OPTION_UNDERLYING_UNAVAILABLE, LIMIT), {"member": "AMZN", "excluded": 24})
    assert error.reason_codes == (OPTION_UNDERLYING_UNAVAILABLE, LIMIT) and error.details["member"] == "AMZN"
    assert not isinstance(error, ValueError)  # a loop that catches it catches nothing else
    with pytest.raises(ValueError):
        MemberUnavailable(())


# --- the rolling check --------------------------------------------------------------------------------------------------


def _names(count, per=5):
    """`count` underlyings with `per` contracts each, on the tolerance fixture's plan (equity heads from the stream)."""
    plan, equity_rows, option_rows, _contracts, _equities, ids = _five_contracts()
    one_option = tuple(row for row in option_rows if row["instrument_id"] == ids[0])
    rows, contracts, equities, by_name = [], [], [], {}
    for index in range(count):
        security_id, ticker, equity_id = f"security-{index:02d}", f"N{index:02d}", 900_000 + index
        rows.extend({**row, "instrument_id": equity_id} for row in equity_rows)
        equities.append({"instrument_id": equity_id, "security_id": security_id, "ticker": ticker})
        by_name[ticker] = tuple(500_000 + index * 100 + position for position in range(per))
        for instrument_id in by_name[ticker]:
            rows.extend({**row, "instrument_id": instrument_id} for row in one_option)
            contracts.append({"instrument_id": instrument_id, "underlying_security_id": security_id})
    return plan, tuple(rows), tuple(contracts), tuple(equities), by_name


def _without_quotes(rows, instrument_ids):
    gone = set(instrument_ids)
    return tuple(row for row in rows if not (row["instrument_id"] in gone and row["kind"] == "Q"))


def _run(rows, plan, contracts, equities):
    evidence, diagnostics, degraded = [], [], []
    state = _market_state(producer._HeadCursor(rows), plan, contracts, equities, evidence, diagnostics=diagnostics,
                          degraded_out=degraded)
    return state, evidence, diagnostics[0], degraded


def _amzn_out(count=16, out=5):
    plan, rows, contracts, equities, by_name = _names(count)
    return plan, _without_quotes(rows, by_name["N00"][:out]), contracts, equities, by_name


@pytest.mark.parametrize("mode", ("OFF", "RECORD"))
def test_off_and_record_block_as_today_with_the_same_evidence(monkeypatch, mode):
    plan, rows, contracts, equities, _by_name = _amzn_out()
    _mode(monkeypatch, None)
    unset_state, unset_evidence, unset_names, unset_degraded = _run(rows, plan, contracts, equities)
    _mode(monkeypatch, mode)
    state, evidence, names, degraded = _run(rows, plan, contracts, equities)

    assert unset_state is None and state is None and degraded == [] and unset_degraded == []
    assert evidence == unset_evidence  # every evidence row, so every hash
    assert _result(plan, evidence, None).preflight_sha256 == _result(plan, unset_evidence, None).preflight_sha256
    assert LIMIT in evidence[-1].reason_codes and INCOMPLETE in evidence[-1].reason_codes
    assert names.over_limit == ("N00",) and names.underlyings == 16
    assert unset_names.degrade_preview is None
    assert names.degrade_preview is (True if mode == "RECORD" else None)  # RECORD: the tick step would pass


def test_on_sets_the_name_aside_and_the_others_run(monkeypatch):
    plan, rows, contracts, equities, by_name = _amzn_out()
    _mode(monkeypatch, "ON")
    state, evidence, names, degraded = _run(rows, plan, contracts, equities)

    assert state is not None
    ticks, _digest = state
    assert sorted(tick.ticker for tick in ticks) == sorted(row["ticker"] for row in equities)  # the name keeps its tick
    assert all(tick.availability is RollingAvailability.READY for tick in ticks)
    assert degraded == [("N00", 5, 5, ((INCOMPLETE, 5),))]
    heads = evidence[-1]
    assert heads.member_kind == "MARKET_STATE_HEADS" and heads.availability is RollingAvailability.READY
    (member,) = [row for row in evidence if row.member_kind == "DEGRADED_UNDERLYING"]
    assert member.member_key == "N00" and member.availability is RollingAvailability.READY
    assert set(member.reason_codes) == {OPTION_UNDERLYINGS_DEGRADED, OPTION_UNDERLYING_UNAVAILABLE, LIMIT, INCOMPLETE}
    excluded = [row for row in evidence if row.member_kind == "EXCLUDED_CONTRACT"]
    assert [row.member_key for row in excluded] == [str(value) for value in by_name["N00"]]
    assert _result(plan, evidence, None).reason_codes == ()  # nothing blocks
    assert names.over_limit == ("N00",) and names.ticks_judged is True


def test_on_a_name_with_no_contract_left_takes_its_price_clock(monkeypatch):
    plan, rows, contracts, equities, _by_name = _amzn_out()
    _mode(monkeypatch, "ON")
    (ticks, _digest), _evidence, _names_, _degraded = _run(rows, plan, contracts, equities)
    tick = next(row for row in ticks if row.ticker == "N00")
    assert tick.option_market_time == max(tick.quote.event_at, tick.trade.event_at)
    assert tick.option_spot_skew_ms == 0


def test_on_thirteen_of_twenty_four_is_the_whole_name(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(16, per=24)
    rows = _without_quotes(rows, by_name["N03"][:13])
    _mode(monkeypatch, "ON")
    state, evidence, _names_, degraded = _run(rows, plan, contracts, equities)
    assert state is not None and degraded == [("N03", 13, 24, ((INCOMPLETE, 13),))]
    assert len([row for row in evidence if row.member_kind == "EXCLUDED_CONTRACT"]) == 13


def test_on_twelve_of_twenty_four_is_not_above_the_limit(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(16, per=24)
    rows = _without_quotes(rows, by_name["N03"][:12])
    _mode(monkeypatch, None)
    off_state, off_evidence, _n, _d = _run(rows, plan, contracts, equities)
    _mode(monkeypatch, "ON")
    on_state, on_evidence, _n, degraded = _run(rows, plan, contracts, equities)
    assert off_state is not None and on_state == off_state and on_evidence == off_evidence and degraded == []


def test_on_two_names_of_sixteen_are_within_the_cap_three_are_not(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(16)
    two = _without_quotes(rows, (*by_name["N00"], *by_name["N07"][:3]))
    three = _without_quotes(two, by_name["N11"])
    _mode(monkeypatch, "ON")
    state, _evidence, _n, degraded = _run(two, plan, contracts, equities)
    assert state is not None and [row[:3] for row in degraded] == [("N00", 5, 5), ("N07", 3, 5)]

    blocked_state, blocked_evidence, names, degraded = _run(three, plan, contracts, equities)
    _mode(monkeypatch, None)
    off_state, off_evidence, _n, _d = _run(three, plan, contracts, equities)
    assert blocked_state is None and off_state is None and degraded == []
    assert blocked_evidence == off_evidence  # above the cap: today's block, today's codes, today's hashes
    assert LIMIT in blocked_evidence[-1].reason_codes and names.over_limit == ("N00", "N07", "N11")


def test_on_below_sixteen_names_the_cap_is_one(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(8)
    _mode(monkeypatch, "ON")
    one, _e, _n, degraded = _run(_without_quotes(rows, by_name["N02"]), plan, contracts, equities)
    assert one is not None and [row[0] for row in degraded] == ["N02"]
    two_rows = _without_quotes(rows, (*by_name["N02"], *by_name["N05"]))
    two, evidence, _n, degraded = _run(two_rows, plan, contracts, equities)
    _mode(monkeypatch, None)
    _off, off_evidence, _n, _d = _run(two_rows, plan, contracts, equities)
    assert two is None and degraded == [] and evidence == off_evidence


def test_on_every_name_out_blocks_as_today(monkeypatch):
    plan, equity_rows, option_rows, contracts, equities, ids = _five_contracts()  # one underlying
    rows = (*equity_rows, *_without_quotes(option_rows, ids))
    _mode(monkeypatch, None)
    _off, off_evidence, _n, _d = _run(rows, plan, contracts, equities)
    _mode(monkeypatch, "ON")
    state, evidence, _n, degraded = _run(rows, plan, contracts, equities)
    assert state is None and degraded == [] and evidence == off_evidence
    assert LIMIT in evidence[-1].reason_codes


def test_on_with_no_name_above_the_limit_equals_off_hash_for_hash(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(16)
    for spoiled in ((), by_name["N00"][:1], (*by_name["N00"][:2], *by_name["N09"][:2])):
        scenario = _without_quotes(rows, spoiled)
        _mode(monkeypatch, None)
        off_state, off_evidence, _n, _d = _run(scenario, plan, contracts, equities)
        _mode(monkeypatch, "ON")
        on_state, on_evidence, _n, degraded = _run(scenario, plan, contracts, equities)
        assert off_state is not None and on_state == off_state  # the ticks and the heads digest
        assert on_evidence == off_evidence and degraded == []
        assert _result(plan, on_evidence, None).preflight_sha256 == _result(plan, off_evidence, None).preflight_sha256


def test_on_another_heads_reason_still_blocks_as_today(monkeypatch):
    plan, rows, contracts, equities, by_name = _amzn_out()
    equity_id = equities[4]["instrument_id"]
    rows = tuple({**row, "quality": "CROSSED"} if row["instrument_id"] == equity_id and row["kind"] == "Q" else row
                 for row in rows)
    _mode(monkeypatch, None)
    _off, off_evidence, _n, _d = _run(rows, plan, contracts, equities)
    _mode(monkeypatch, "ON")
    state, evidence, _n, degraded = _run(rows, plan, contracts, equities)
    assert state is None and degraded == [] and evidence == off_evidence
    assert {LIMIT, INVALID} <= set(evidence[-1].reason_codes)


def test_on_a_tick_that_blocks_keeps_the_limit_codes_beside_its_own(monkeypatch):
    plan, rows, contracts, equities, by_name = _amzn_out()
    equity_id = equities[4]["instrument_id"]
    stale = plan.known_at - timedelta(seconds=30)  # N04's stock quote and print are too old for its tick
    rows = tuple({**row, "event_at": stale, "received_at": stale} if row["instrument_id"] == equity_id else row
                 for row in rows)
    _mode(monkeypatch, "ON")
    state, evidence, _n, degraded = _run(rows, plan, contracts, equities)
    assert state is None and degraded == []
    assert not [row for row in evidence if row.member_kind == "DEGRADED_UNDERLYING"]
    reasons = set(evidence[-1].reason_codes)
    assert LIMIT in reasons and reasons - {LIMIT, INCOMPLETE}  # the tick's own reason is there too


def test_record_preview_says_when_the_tick_step_would_not_pass(monkeypatch):
    plan, rows, contracts, equities, _by_name = _amzn_out()
    equity_id = equities[4]["instrument_id"]
    stale = plan.known_at - timedelta(seconds=30)
    rows = tuple({**row, "event_at": stale, "received_at": stale} if row["instrument_id"] == equity_id else row
                 for row in rows)
    _mode(monkeypatch, "RECORD")
    _state, _evidence, names, _degraded = _run(rows, plan, contracts, equities)
    assert names.degrade_preview is False


def _snapshot_plan():
    """The V3 path: underlying prices from the chain snapshot, two names (the universe of the fixture)."""
    original = producer._plan()
    control = original.control_plane
    names = ("QQQ", "SPY")  # `_market_state` judges the names it is given (the plan's own check is not part of it)
    binding = UnderlyingSnapshotBinding(
        selection_sha256="a" * 64, source_snapshot_sha256="b" * 64,
        reviewed_at=original.known_at - timedelta(seconds=1), valid_until=original.known_at + timedelta(minutes=4),
        prices=tuple(
            UnderlyingSnapshotPrice(
                ticker=name, session_date=control.session_date, price=Decimal("500") + index,
                market_time=original.known_at - timedelta(seconds=2 + index), timeframe="REAL-TIME",
                selected_contract_ticker=f"O:{name}261021C00500000", selected_contract_source_sha256="8" * 64,
                underlying_payload_sha256="c" * 64,
            )
            for index, name in enumerate(names)
        ),
    )
    plan = producer.replace(original, equity_live_head_binding=binding, market_state_committed_offset=10)
    at = original.known_at - timedelta(milliseconds=100)
    rows, contracts, equities = [], [], []
    for index, name in enumerate(names):
        security_id = f"security-{name}"
        equities.append({"instrument_id": 800_000 + index, "security_id": security_id, "ticker": name})
        for position in range(4):
            instrument_id = 600_000 + index * 100 + position
            contracts.append({"instrument_id": instrument_id, "underlying_security_id": security_id})
            for kind in ("Q", "T"):
                rows.append(producer._head(kind, instrument_id, plan.source_flow.journal_generation,
                                           plan.source_flow.stream_session_ids[0], at))
    return plan, tuple(rows), tuple(contracts), tuple(equities), names, binding


def test_on_the_snapshot_path_keeps_the_tick_dated_by_its_price(monkeypatch):
    plan, rows, contracts, equities, names, binding = _snapshot_plan()
    assert len(names) == 2  # the cap is 1 and one name is not every name
    out = [row["instrument_id"] for row in contracts if row["underlying_security_id"] == f"security-{names[1]}"]
    rows = _without_quotes(rows, out)
    _mode(monkeypatch, None)
    off_state, off_evidence, _n, _d = _run(rows, plan, contracts, equities)
    assert off_state is None and LIMIT in off_evidence[-1].reason_codes
    _mode(monkeypatch, "ON")
    state, evidence, _n, degraded = _run(rows, plan, contracts, equities)
    assert state is not None and [row[:3] for row in degraded] == [(names[1], 4, 4)]
    ticks = {tick.ticker: tick for tick in state[0]}
    assert set(ticks) == set(names) and all(isinstance(tick, UnderlyingSnapshotTick) for tick in ticks.values())
    assert ticks[names[1]].option_market_time == binding.price_for(names[1]).market_time
    assert ticks[names[0]].option_market_time == plan.known_at - timedelta(milliseconds=100)


# --- the assembly and the stored state ---------------------------------------------------------------------------------


def _assemble(monkeypatch, plan, rows, contracts, equities):
    """The real assembly with every other step answered from a fixture state of this plan's cohort."""
    from advanced_options_rolling_support import rolling_state

    base = rolling_state(cohort_id=plan.control_plane.cohort_id, journal_generation=plan.source_flow.journal_generation,
                         session_date=plan.control_plane.session_date, committed_offset=plan.flow_committed_offset,
                         committed_at=plan.known_at, owner_epoch=plan.owner_epoch)
    monkeypatch.setattr(rolling_module, "_validate_plan", lambda _plan: None)
    monkeypatch.setattr(rolling_module, "_active_scope", lambda *_a: (contracts, equities))
    for name in ("_reference", "_source_flow", "_equity_live_head_source"):
        monkeypatch.setattr(rolling_module, name, lambda *_a: None)
    monkeypatch.setattr(rolling_module, "_source_watermarks", lambda *_a: "1" * 64)
    monkeypatch.setattr(rolling_module, "_gaps", lambda *_a: "2" * 64)
    monkeypatch.setattr(rolling_module, "_checkpoints", lambda *_a: ("3" * 64, "4" * 64))
    monkeypatch.setattr(rolling_module, "_volumes", lambda *_a: (base.contract_volumes, "5" * 64))
    monkeypatch.setattr(rolling_module, "_order_windows", lambda *_a: base.order_windows)
    return assemble_advanced_options_rolling_state_cursor(producer._HeadCursor(rows), plan)


def test_the_state_names_the_degraded_name_and_round_trips(monkeypatch):
    plan, rows, contracts, equities, _by_name = _amzn_out()
    _mode(monkeypatch, "ON")
    result = _assemble(monkeypatch, plan, rows, contracts, equities)

    assert result.status is RollingProducerStatus.READY
    state = result.state
    assert state.degraded_underlyings == (("N00", 5, 5, ((INCOMPLETE, 5),)),)
    assert OPTION_UNDERLYINGS_DEGRADED in state.degraded_reason_codes
    assert len(state.underlying_ticks) == 16 and len(state.excluded_contracts) == 5
    document = json.loads(canonical_json(state.identity))
    assert document["degraded_underlyings"] == [["N00", 5, 5, [[INCOMPLETE, 5]]]]
    decoded = decode_advanced_options_rolling_state(state_id=state.state_id, state_sha256=state.state_sha256,
                                                    document=document)
    assert decoded.degraded_underlyings == state.degraded_underlyings and decoded.state_sha256 == state.state_sha256


@pytest.mark.parametrize("mode", (None, "RECORD"))
def test_off_and_record_assemble_the_blocked_result_of_today(monkeypatch, mode):
    plan, rows, contracts, equities, _by_name = _amzn_out()
    _mode(monkeypatch, None)
    unset = _assemble(monkeypatch, plan, rows, contracts, equities)
    _mode(monkeypatch, mode)
    result = _assemble(monkeypatch, plan, rows, contracts, equities)
    assert result.status is RollingProducerStatus.BLOCKED and result.state is None
    assert result.preflight_sha256 == unset.preflight_sha256 and result.evidence == unset.evidence


def test_a_state_with_no_degraded_name_keeps_its_identity_in_every_mode(monkeypatch):
    plan, rows, contracts, equities, by_name = _names(16)
    rows = _without_quotes(rows, by_name["N00"][:1])
    hashes = set()
    for mode in (None, "OFF", "RECORD", "ON"):
        _mode(monkeypatch, mode)
        result = _assemble(monkeypatch, plan, rows, contracts, equities)
        assert result.status is RollingProducerStatus.READY
        assert "degraded_underlyings" not in result.state.identity and result.state.degraded_underlyings == ()
        hashes.add((result.state.state_sha256, result.preflight_sha256))
    assert len(hashes) == 1


def test_the_new_identity_key_is_absent_when_empty_and_changes_the_hash_when_not():
    state, clean = _tolerance_rolling()
    _state, degraded = _tolerance_rolling(degraded_underlyings=(("AMZN", 24, 24, ((INCOMPLETE, 24),)),))
    assert "degraded_underlyings" not in clean.identity and clean.state_sha256 == state.state_sha256
    assert degraded.state_sha256 != clean.state_sha256 and degraded.state_id != clean.state_id
    old_document = json.loads(canonical_json(clean.identity))
    assert decode_advanced_options_rolling_state(state_id=clean.state_id, state_sha256=clean.state_sha256,
                                                 document=old_document).degraded_underlyings == ()


# --- the mark check ------------------------------------------------------------------------------------------------------


class _MarkPlan:
    """The mark fixture's plan with `count` underlyers of `per` contracts each and a tick for every one."""

    def __init__(self, plan, count, per, degraded=()):
        self._plan = plan
        base = plan.enrollment.activity_selection.contracts[0]
        tick = plan.rolling_state.underlying_ticks[0]
        self.names = tuple(f"M{index:02d}" for index in range(count))
        self.enrollment = SimpleNamespace(activity_selection=SimpleNamespace(contracts=tuple(
            SimpleNamespace(
                instrument_id=base.instrument_id + index * 100 + position,
                catalog_version_id=base.catalog_version_id + index * 100 + position,
                contract_id=base.contract_id + index * 100 + position,
                contract_ticker=f"O:{name}261120C{position:08d}", underlyer=name,
            )
            for index, name in enumerate(self.names) for position in range(per)
        )))
        rolling = plan.rolling_state
        self.rolling_state = SimpleNamespace(
            underlying_ticks=tuple(
                SimpleNamespace(ticker=name, availability=tick.availability, quote=tick.quote, trade=tick.trade)
                for name in self.names
            ),
            committed_offset=rolling.committed_offset,
            market_state_checkpoint_sha256=rolling.market_state_checkpoint_sha256,
            state_id=rolling.state_id, state_sha256=rolling.state_sha256,
            degraded_underlyings=tuple(degraded),
        )

    def __getattr__(self, name):
        return getattr(self._plan, name)


def _mark_fixture(monkeypatch, count=16, per=4, degraded=()):
    monkeypatch.setattr(mark_module, "_validate_plan", lambda _plan: {})
    sequence = iter(range(100_000))  # the fixture's random security id per row is hashed by a blocked row: fix it
    monkeypatch.setattr(marks, "uuid4", lambda: uuid5(NAMESPACE_URL, f"degrade:{next(sequence)}"))
    plan = _MarkPlan(marks._plan(), count, per, degraded)
    return plan, _mark_rows(plan)


def _spoil_name(plan, rows, name, how_many, **changes):
    targets = [row.instrument_id for row in plan.enrollment.activity_selection.contracts if row.underlyer == name]
    targets = set(targets[:how_many])
    return tuple({**row, **changes} if row["instrument_id"] in targets else row for row in rows)


def _marks(plan, rows):
    return assemble_advanced_options_marks_cursor(marks._QuoteCursor(rows), plan)


@pytest.mark.parametrize("mode", (None, "OFF", "RECORD"))
def test_marks_off_and_record_block_as_today(monkeypatch, mode):
    plan, rows = _mark_fixture(monkeypatch)
    rows = _spoil_name(plan, rows, "M00", 3, quality="CROSSED")
    _mode(monkeypatch, None)
    unset = _marks(plan, rows)
    _mode(monkeypatch, mode)
    result = _marks(plan, rows)
    assert result.status is AdvancedOptionsMarkStatus.BLOCKED and result.marks == ()
    assert LIMIT in result.reason_codes and result.degraded_underlyings == ()
    assert (result.preflight_sha256, result.marks_sha256, result.evidence) == (
        unset.preflight_sha256, unset.marks_sha256, unset.evidence)
    assert result.excluded_by_underlying.over_limit == ("M00",) and result.excluded_by_underlying.underlyings == 16


def test_marks_on_drop_only_the_name_above_the_limit(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch)
    rows = _spoil_name(plan, rows, "M00", 3, quality="CROSSED")
    _mode(monkeypatch, "ON")
    result = _marks(plan, rows)

    assert result.status is AdvancedOptionsMarkStatus.READY and result.reason_codes == ()
    underlyer = {row.instrument_id: row.underlyer for row in plan.enrollment.activity_selection.contracts}
    assert len(result.marks) == 60 and "M00" not in {underlyer[mark.instrument_id] for mark in result.marks}
    own = [row for row in result.evidence if underlyer[row.instrument_id] == "M00"]
    assert len(own) == 4 and all(row.status is AdvancedOptionsMarkStatus.BLOCKED for row in own)
    assert all(OPTION_UNDERLYING_UNAVAILABLE in row.reason_codes for row in own)
    assert sum(LIMIT in row.reason_codes for row in own) == 3  # the broken ones, as today's rows name them
    others = [row for row in result.evidence if underlyer[row.instrument_id] != "M00"]
    assert all(row.status is AdvancedOptionsMarkStatus.READY for row in others)
    assert result.degraded_underlyings == (
        ("M00", 3, 4, (("OPTION_NBBO_CROSSED_OR_NONPOSITIVE", 3),), "MARKS"),)


def test_marks_on_give_a_rolling_degraded_name_no_mark_even_with_good_quotes(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch, degraded=(("M05", 13, 24, ((INCOMPLETE, 13),)),))
    _mode(monkeypatch, "ON")
    result = _marks(plan, rows)
    underlyer = {row.instrument_id: row.underlyer for row in plan.enrollment.activity_selection.contracts}
    assert result.status is AdvancedOptionsMarkStatus.READY and len(result.marks) == 60
    assert "M05" not in {underlyer[mark.instrument_id] for mark in result.marks}
    own = [row for row in result.evidence if underlyer[row.instrument_id] == "M05"]
    assert all(row.reason_codes == (OPTION_UNDERLYING_UNAVAILABLE,) for row in own)
    assert result.degraded_underlyings == (("M05", 0, 4, (), "ROLLING_HEADS"),)


def test_marks_on_count_the_rolling_name_toward_the_cap(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch, degraded=(("M05", 4, 4, ()), ("M06", 4, 4, ())))
    rows = _spoil_name(plan, rows, "M00", 3, quality="CROSSED")  # a third name, above the cap of 2
    _mode(monkeypatch, "ON")
    result = _marks(plan, rows)
    assert result.status is AdvancedOptionsMarkStatus.BLOCKED and result.marks == ()
    assert LIMIT in result.reason_codes and OPTION_UNDERLYING_UNAVAILABLE not in result.reason_codes
    assert result.degraded_underlyings == ()


def test_marks_on_every_name_blocks_as_today(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch, count=1, per=5)
    rows = _spoil_name(plan, rows, "M00", 3, quality="CROSSED")
    _mode(monkeypatch, None)
    off = _marks(plan, rows)
    _mode(monkeypatch, "ON")
    on = _marks(plan, rows)
    assert on.status is AdvancedOptionsMarkStatus.BLOCKED
    assert (on.preflight_sha256, on.evidence) == (off.preflight_sha256, off.evidence)


def test_marks_on_with_no_name_above_the_limit_equal_off_hash_for_hash(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch)
    for scenario in (rows, _spoil_name(plan, rows, "M00", 2, quality="CROSSED"),
                     _spoil_name(plan, rows, "M03", 4, event_at=marks.NOW - timedelta(seconds=30),
                                 received_at=marks.NOW - timedelta(seconds=30))):  # a quiet name is not a broken one
        _mode(monkeypatch, None)
        off = _marks(plan, scenario)
        _mode(monkeypatch, "ON")
        on = _marks(plan, scenario)
        assert off.status is AdvancedOptionsMarkStatus.READY
        assert (on.preflight_sha256, on.marks_sha256, on.marks, on.evidence) == (
            off.preflight_sha256, off.marks_sha256, off.marks, off.evidence)
        assert on.degraded_underlyings == ()


# --- the window: its report, the loop's record ---------------------------------------------------------------------------


def test_the_window_reports_the_names_once_and_notes_them_for_the_alerts_read(capsys):
    cohort, cutoff = uuid4(), marks.NOW
    rolling = SimpleNamespace(degraded_underlyings=(("AMZN", 24, 24, ((INCOMPLETE, 4),)),))
    preflight = SimpleNamespace(degraded_underlyings=(("AMZN", 24, 24, (("OPTION_NBBO_ABSENT", 24),), "ROLLING_HEADS"),
                                                      ("NFLX", 13, 24, (("OPTION_NBBO_ABSENT", 13),), "MARKS")))
    document = report_window_degraded("w1", cutoff, rolling, preflight, cohort_id=cohort)
    captured = capsys.readouterr()
    (line,) = _events(captured.out, UNDERLYINGS_DEGRADED_EVENT)
    assert line == json.loads(json.dumps(document, default=str))
    assert line["names"] == ["AMZN", "NFLX"] and line["reason_code"] == OPTION_UNDERLYINGS_DEGRADED
    assert [(row["member"], row["rule"], row["excluded"], row["contracts"]) for row in line["members"]] == [
        ("AMZN", "ROLLING_HEADS", 24, 24), ("NFLX", "MARKS", 13, 24)]
    assert all(row["outcome"] == "UNAVAILABLE" and OPTION_UNDERLYING_UNAVAILABLE in row["reason_codes"]
               for row in line["members"])
    (fault,) = [json.loads(text[len("FAULT "):]) for text in captured.err.splitlines() if text.startswith("FAULT ")]
    assert (fault["kind"], fault["severity"], fault["action"]) == ("ITEM_REJECTED", "DEGRADED", "UNDERLYING_UNAVAILABLE")
    assert set(window_unavailable_underlyers(cohort, cutoff)) == {"AMZN", "NFLX"}
    assert window_unavailable_underlyers(cohort, cutoff + timedelta(minutes=5)) == {}
    assert window_unavailable_underlyers(uuid4(), cutoff) == {}


def test_a_window_with_no_name_set_aside_reports_nothing_and_clears_its_note(capsys):
    cohort, cutoff = uuid4(), marks.NOW
    degrade.note_window_unavailable(cohort, cutoff, [{"member": "AMZN", "reason_codes": [LIMIT]}])
    clean = SimpleNamespace(degraded_underlyings=())
    assert report_window_degraded("w1", cutoff, clean, clean, cohort_id=cohort) is None
    assert report_window_degraded("w1", cutoff, object(), object(), cohort_id=cohort) is None  # states of today
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""
    assert window_unavailable_underlyers(cohort, cutoff) == {}  # a retry that degrades nothing shows nothing


def test_the_window_calls_the_report_after_the_marks():
    from realtime import advanced_options_p8_window as window

    source = inspect.getsource(window.build_and_run_p8_serial_window)
    assert "report_window_degraded(binding.window_id, cutoff, rolling, mark_preflight, cohort_id=control.cohort_id)" \
        in source
    assert source.index("unmarked_instrument_ids = tuple(sorted(") < source.index("report_window_degraded(")


def _blocked_rolling(monkeypatch, count=16, out_names=("N00",)):
    plan, rows, contracts, equities, by_name = _names(count)
    rows = _without_quotes(rows, [value for name in out_names for value in by_name[name]])
    evidence, diagnostics = [], []
    assert _market_state(producer._HeadCursor(rows), plan, contracts, equities, evidence, diagnostics=diagnostics) is None
    return AdvancedOptionsRollingPreflightBlocked(_result(plan, evidence, None, diagnostics[0]))


def test_record_line_says_what_on_would_do(monkeypatch, capsys):
    _mode(monkeypatch, "RECORD")
    record_underlying_degrade("w", _blocked_rolling(monkeypatch))
    (line,) = _events(capsys.readouterr().out, UNDERLYING_DEGRADE_EVENT)
    assert line["check"] == "ROLLING" and line["action"] == "WOULD_DEGRADE" and line["within_cap"] is True
    assert line["underlyings"] == 16 and line["cap"] == 2 and line["tick_step_passes"] is True
    assert line["over_limit"] == {"N00": {"excluded": 5, "contracts": 5, "reasons": {INCOMPLETE: 5}}}
    assert line["other_blockers"] == []


def test_record_line_above_the_cap_would_block(monkeypatch):
    _mode(monkeypatch, "RECORD")
    document = underlying_degrade_document("w", _blocked_rolling(monkeypatch, out_names=("N00", "N01", "N02")))
    assert document["action"] == "WOULD_BLOCK" and document["within_cap"] is False
    assert document["tick_step_passes"] is None and sorted(document["over_limit"]) == ["N00", "N01", "N02"]


def test_record_line_for_the_mark_check(monkeypatch):
    plan, rows = _mark_fixture(monkeypatch)
    _mode(monkeypatch, "RECORD")
    error = AdvancedOptionsMarkPreflightBlocked(_marks(plan, _spoil_name(plan, rows, "M00", 3, quality="CROSSED")))
    document = underlying_degrade_document("w", error)
    assert document["check"] == "MARKS" and document["action"] == "WOULD_DEGRADE"
    assert document["tick_step_passes"] is None and list(document["over_limit"]) == ["M00"]


def test_off_and_on_log_no_record_line_and_the_record_never_raises(monkeypatch, capsys):
    error = _blocked_rolling(monkeypatch)
    for mode in (None, "OFF", "ON"):
        record_underlying_degrade("w", error, environ={} if mode is None else {UNDERLYING_DEGRADE_SETTING: mode})
    record_underlying_degrade("w", error, environ={UNDERLYING_DEGRADE_SETTING: "YES"})  # refused at start only
    record_underlying_degrade("w", object(), environ={UNDERLYING_DEGRADE_SETTING: "RECORD"})
    record_underlying_degrade("w", ValueError("x"), environ={UNDERLYING_DEGRADE_SETTING: "RECORD"})
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("mode", (None, "RECORD", "ON"))
def test_the_window_loop_defers_a_block_as_today_in_every_mode(monkeypatch, capsys, mode):
    """What reaches the loop is a block (under ON: above the cap). The result and the attempt line are today's."""
    import threading

    error = _blocked_rolling(monkeypatch, out_names=("N00", "N01", "N02"))
    _mode(monkeypatch, mode)
    stopped = threading.Event()

    def serial(**_kwargs):
        stopped.set()
        raise error

    result = _window_role(monkeypatch, serial)(stopped)
    assert next(iter(result["windows"].values())) == {"status": "DEFERRED",
                                                      "reason_codes": list(error.result.reason_codes)}
    out = capsys.readouterr().out
    (attempt,) = _events(out, "advanced_options_window_attempt")
    assert attempt["excluded_above_limit"] == {"N00": "5/5", "N01": "5/5", "N02": "5/5"}
    lines = _events(out, UNDERLYING_DEGRADE_EVENT)
    assert len(lines) == (1 if mode == "RECORD" else 0)
    if lines:
        assert lines[0]["action"] == "WOULD_BLOCK"


def test_the_loop_records_before_r102_and_r105():
    from realtime import advanced_options_p8_roles as roles_module

    source = inspect.getsource(roles_module._run_window)
    assert (source.index("record_underlying_degrade(window_key, error)")
            < source.index("checkpoint_ahead_ends_window(error)")
            < source.index("excluded_at_barrier_ends_window("))


# --- O3: a degraded name's judged leg ------------------------------------------------------------------------------------


class _O3Cursor:
    """Answers the O3 lane's reads: the stored marks, then no accepted input and no NO_INPUT row."""

    def __init__(self, mark_rows):
        self.mark_rows = mark_rows
        self.sql = ""
        self.mark_params = None

    def execute(self, sql, params=None):
        self.sql = sql
        if "rt.option_mark_evidence" in sql:
            self.mark_params = params

    def fetchall(self):
        return list(self.mark_rows) if "rt.option_mark_evidence" in self.sql else []


def _o3_plan(*, degraded, unmarked, generation, session):
    members = tuple(SimpleNamespace(instrument_id=value) for value in (11, 12, 21, 22))
    contracts = (SimpleNamespace(instrument_id=11, underlyer="AAPL"), SimpleNamespace(instrument_id=12, underlyer="AAPL"),
                 SimpleNamespace(instrument_id=21, underlyer="AMZN"), SimpleNamespace(instrument_id=22, underlyer="AMZN"))
    return SimpleNamespace(
        control_plane=SimpleNamespace(cohort_id=uuid4(), slot_set=SimpleNamespace(members=members)),
        cutoff=marks.NOW, unmarked_instrument_ids=tuple(unmarked),
        source_flow=SimpleNamespace(journal_generation=generation, stream_session_ids=(session,)),
        rolling_state=SimpleNamespace(degraded_underlyings=tuple(degraded)),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=contracts)),
    )


def _o3_mark(instrument_id, generation, session):
    return {"evidence_id": str(uuid4()), "instrument_id": instrument_id, "contract_id": instrument_id,
            "catalog_version_id": 1, "journal_generation": str(generation), "stream_session_id": str(session),
            "source_offset": 1, "market_time": marks.NOW, "observed_time": marks.NOW, "mark": Decimal("1"),
            "payload_sha256": "a" * 64}


def test_o3_a_degraded_names_older_mark_cannot_raise_or_block_the_lane(monkeypatch):
    # O3 inputs are permanent since r189 (was REALTIME_V3_O3_INPUTS=ON): the lane judges the legs of the packages its
    # accepted inputs name. These four contracts stand for those legs, so the mark rule below runs as intended.
    monkeypatch.setattr(loader, "_o3_judged_instrument_ids", lambda _cursor, _plan: (11, 12, 21, 22))
    generation, session, yesterday = uuid4(), uuid4(), uuid4()
    stored = [_o3_mark(11, generation, session), _o3_mark(12, generation, session),
              _o3_mark(21, yesterday, uuid4())]  # AMZN: one contract's only mark is an earlier session's, one has none

    # Today (no name set aside): the older generation's mark raises.
    today = _o3_plan(degraded=(), unmarked=(21, 22), generation=generation, session=session)
    with pytest.raises(ValueError, match="native O3 mark source generation changed"):
        loader._load_o3(_O3Cursor(stored + [_o3_mark(22, yesterday, uuid4())]), today, [])

    plan = _o3_plan(degraded=(("AMZN", 2, 2, ()),), unmarked=(21, 22), generation=generation, session=session)
    cursor, evidence = _O3Cursor(stored), []
    lane, _identity, accepted_unavailable = loader._load_o3(cursor, plan, evidence)
    # Past the marks check without raising: the lane ends where a window with no O3 input ends today.
    assert lane.blocked_reason_codes == ("O3_ACCEPTED_INPUT_EVIDENCE_ABSENT",) and accepted_unavailable
    assert "CANONICAL_MARKS" not in [row.member_key for row in evidence]
    assert cursor.mark_params[0] == [11, 12, 21, 22]  # the read itself is today's


def test_o3_the_mark_rule_name_is_covered_through_the_windows_note(monkeypatch):
    # O3 inputs are permanent since r189 (was REALTIME_V3_O3_INPUTS=ON): the lane judges the legs of the packages its
    # accepted inputs name. These four contracts stand for those legs, so the mark rule below runs as intended.
    monkeypatch.setattr(loader, "_o3_judged_instrument_ids", lambda _cursor, _plan: (11, 12, 21, 22))
    generation, session = uuid4(), uuid4()
    plan = _o3_plan(degraded=(), unmarked=(21, 22), generation=generation, session=session)
    degrade.note_window_unavailable(plan.control_plane.cohort_id, plan.cutoff,
                                    [{"member": "AMZN", "reason_codes": [OPTION_UNDERLYING_UNAVAILABLE]}])
    stored = [_o3_mark(11, generation, session), _o3_mark(12, generation, session), _o3_mark(21, uuid4(), uuid4())]
    lane, _identity, _accepted = loader._load_o3(_O3Cursor(stored), plan, [])
    assert lane.blocked_reason_codes == ("O3_ACCEPTED_INPUT_EVIDENCE_ABSENT",)


def test_o3_only_the_degraded_names_unmarked_contracts_are_set_aside():
    generation, session = uuid4(), uuid4()
    plan = _o3_plan(degraded=(("AMZN", 2, 2, ()),), unmarked=(12, 21), generation=generation, session=session)
    assert loader._degraded_underlying_instrument_ids(plan) == frozenset({21})  # 12 is AAPL's, 22 has a mark
    assert loader._degraded_underlying_instrument_ids(
        _o3_plan(degraded=(), unmarked=(21, 22), generation=generation, session=session)) == frozenset()
    assert loader._degraded_underlying_instrument_ids(SimpleNamespace()) == frozenset()  # never raises


def test_o3_another_names_missing_mark_still_blocks_the_lane_as_today(monkeypatch):
    # O3 inputs are permanent since r189 (was REALTIME_V3_O3_INPUTS=ON): the lane judges the legs of the packages its
    # accepted inputs name. These four contracts stand for those legs, so the mark rule below runs as intended.
    monkeypatch.setattr(loader, "_o3_judged_instrument_ids", lambda _cursor, _plan: (11, 12, 21, 22))
    generation, session = uuid4(), uuid4()
    plan = _o3_plan(degraded=(("AMZN", 2, 2, ()),), unmarked=(12, 21, 22), generation=generation, session=session)
    evidence = []
    lane, _identity, accepted_unavailable = loader._load_o3(_O3Cursor([_o3_mark(11, generation, session)]), plan,
                                                           evidence)
    assert lane.blocked_reason_codes == ("CANONICAL_MARKS_UNAVAILABLE",) and accepted_unavailable


# --- the Alerts read ------------------------------------------------------------------------------------------------------


def _cycle(names):
    return SimpleNamespace(dataset_id=uuid4(), evaluations=tuple(
        SimpleNamespace(underlyer=name, selection_status="NOT_SELECTED", observed_at=marks.NOW) for name in names))


def test_run_summary_is_todays_without_a_degraded_name():
    cycle = _cycle(("AAPL", "MSFT"))
    summary = _run_summary(cycle, marks.NOW)
    assert summary == _run_summary(cycle, marks.NOW, unavailable={}, underlyers=("AAPL", "AMZN", "MSFT"))
    assert summary == _run_summary(cycle, marks.NOW, unavailable=None)
    assert summary["coverage_status"] == "COMPLETE" and summary["unavailable_underlyers"] == {}
    assert summary["expected_underlyings"] == summary["covered_underlyings"] == 2


def test_run_summary_names_the_degraded_name():
    universe = tuple(f"N{index:02d}" for index in range(15)) + ("AMZN",)
    cycle = _cycle(universe[:6])
    today = _run_summary(cycle, marks.NOW)
    summary = _run_summary(cycle, marks.NOW, unavailable={"AMZN": [LIMIT, OPTION_UNDERLYING_UNAVAILABLE]},
                           underlyers=universe)
    assert summary["coverage_status"] == "PARTIAL"
    assert summary["unavailable_underlyers"] == {"AMZN": [LIMIT, OPTION_UNDERLYING_UNAVAILABLE]}
    assert (summary["covered_underlyings"], summary["expected_underlyings"]) == (15, 16)
    changed = {key for key in summary if summary[key] != today[key]}
    assert changed == {"coverage_status", "unavailable_underlyers", "covered_underlyings", "expected_underlyings"}
    assert list(summary) == list(today)  # the same fields in the same order


def _detector_runs(run):
    stored = {"alert_rows": [], "evaluation_rows": [], "run": run, "published_at": marks.NOW.isoformat(),
              "session_date": marks.NOW.date().isoformat()}
    publication = SimpleNamespace(dataset_id="dataset", _stored=lambda identity: stored,
                                  _envelope=lambda stored, *, available, reason=None, data=None: data)
    request = SimpleNamespace(dataset_id="dataset", detector=None, underlyer=None, scope="LATEST", sort_order="desc",
                              sort_by="triggered_at", offset=0, limit=50)
    return AdvancedOptionsAlertsPagePublication.detector_runs(publication, request)


def test_the_alerts_read_is_partial_only_for_a_run_stored_with_a_degraded_name():
    cycle = _cycle(("AAPL",))
    assert _detector_runs(_run_summary(cycle, marks.NOW))["status"] == "COMPLETE"
    partial = _detector_runs(_run_summary(cycle, marks.NOW, unavailable={"AMZN": [LIMIT]}, underlyers=("AAPL", "AMZN")))
    assert partial["status"] == "PARTIAL"
    # What the page's notice reads (frontend/src/pages/OptionsAlertsPage.tsx: status PARTIAL and run).
    assert partial["run"]["covered_underlyings"] == 1 and partial["run"]["expected_underlyings"] == 2
    assert list(partial["run"]["unavailable_underlyers"]) == ["AMZN"]
    # A stored run that says PARTIAL without names (never written by this code) stays COMPLETE on read.
    assert _detector_runs({**_run_summary(cycle, marks.NOW), "coverage_status": "PARTIAL"})["status"] == "COMPLETE"


def test_the_projection_takes_the_names_from_the_windows_note_only():
    from realtime import advanced_options_projection as projection

    source = inspect.getsource(projection._build_advanced_options_page_payloads)
    assert "window_unavailable_underlyers(control_plane.cohort_id, generated_at)" in source
    assert "else _run_summary(cycle, generated_at)" in source  # no name set aside: today's call
