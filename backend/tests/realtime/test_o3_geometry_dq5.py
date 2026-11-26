"""G106 DQ5 (Nov 21): REALTIME_V3_O3_GEOMETRY OFF / RECORD on the O3 input producer.

The review's case (G106_DETECTOR_QUALITY_REVIEW_20261121, DQ5): QR2's refill can only reach the first 8 adjacent pairs
by credit/width. Fixture `spy_deep`: SPY puts 586-599 (every strike), structural stop 590. The 8 highest credit/width
adjacent pairs (599/598 ... 592/591) all have their short inside the invalidation, so today and QR2 find nothing; the
geometry builds shorts at or below 590 first and finds 590/589 (adjacent, old position 10) and 590/588 (non-adjacent,
never built today), which pass every existing O3 check. Risk bounds are unchanged (DTE 7-30, width <= 2% of spot, leg
floors, credit > 0, O3's own structural test). OFF and RECORD keep today's outputs byte for byte."""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from realtime import advanced_options_o3_geometry as geo
from realtime import advanced_options_o3_producer as producer
from realtime.advanced_options_o3_inputs import LegQuote, O3InputPolicy
from realtime.advanced_options_o3_producer import ValuationInput, refill_savepoint
from realtime.advanced_options_o3_refill import O3RefillMode

from test_o3_refill_g106 import (
    CUTOFF,
    EXPIRY,
    HEAD_DIGESTS,
    NOW,
    SCENARIOS,
    SESSION,
    STRUCTURAL,
    FakeProvider,
    RecordingCursor,
    aapl,
    contract,
    digest,
    levels_factory,
    mark,
    run,
    source,
    stock_factory,
    uid,
)

RECORD = geo.O3GeometryMode.RECORD
DEEP_STRIKES = tuple(str(value) for value in range(586, 600))


def deep_mid(strike: str) -> Decimal:
    step = Decimal(strike) - 586
    return Decimal("1.00") + Decimal("0.15") * step + Decimal("0.01") * step * step


def spy_deep(stop="590", **changes):
    rows = [contract("SPY", 40 + index, 400 + index, strike) for index, strike in enumerate(DEEP_STRIKES)]
    marks = {row.instrument_id: mark(row, str(deep_mid(strike) - Decimal("0.05")),
                                     str(deep_mid(strike) + Decimal("0.05")))
             for row, strike in zip(rows, DEEP_STRIKES)}
    quotes = {row.instrument_id: LegQuote(row.instrument_id, marks[row.instrument_id].bid, marks[row.instrument_id].ask,
                                          marks[row.instrument_id].market_time, 3000, 1000) for row in rows}
    values = dict(contracts=tuple(rows), quotes=quotes, marks=marks,
                  activity_sources=tuple(source(row, "SPY") for row in rows),
                  spot_by_underlying={"SPY": (Decimal("600"), CUTOFF - timedelta(minutes=1))},
                  valuation_inputs={("SPY", EXPIRY): ValuationInput(Decimal("0.04"), Decimal("0.013"), "bsm-v1")},
                  stock_evidence=stock_factory(590, 0.05), structural_levels=levels_factory(stop, "620"))
    values.update(changes)
    return values


def legs(rows):
    return [row["legs"] for row in rows]


def geometry(build):
    document = build.geometry
    line = geo.render_geometry_line(document)
    assert line.startswith("O3_GEOMETRY_RECORD {") and json.loads(line.split(" ", 1)[1]) == document
    return document


# --- the switch and the start ------------------------------------------------------------------------------------------

def test_switch_values_and_refusals():
    assert geo.o3_geometry_mode({}) is geo.O3GeometryMode.OFF
    assert geo.o3_geometry_mode({geo.O3_GEOMETRY_SETTING: "  "}) is geo.O3GeometryMode.OFF
    assert geo.o3_geometry_mode({geo.O3_GEOMETRY_SETTING: " record "}) is RECORD
    for bad in ("ON", "YES", "1"):
        with pytest.raises(ValueError, match=geo.O3_GEOMETRY_SETTING):
            geo.o3_geometry_mode({geo.O3_GEOMETRY_SETTING: bad})


def test_policy_hash_is_pinned_and_keeps_the_risk_bounds():
    policy = geo.O3_GEOMETRY_POLICY
    assert policy.sha256 == "65f6c6c7e571d5220fb8bcf881d204629606658bba6296796b1621e8d1cf1d3d"
    assert (policy.keep_confirmed_per_underlying, policy.old_oversample_per_underlying, policy.budget_ms) == (2, 8, 2000)
    assert policy.checks == "EVERY_EXISTING_O3_PRODUCER_CHECK" and policy.execution_permission is False
    # The geometry uses the producer's own input policy: DTE 7-30, width <= 2% of spot, leg OI 500 / volume 50.
    assert producer.o3_input_policy() == O3InputPolicy(7, 30, 500, 50, Decimal("0.02"), 2)


def test_window_service_refuses_an_invalid_value_and_logs_the_setting(monkeypatch, capsys):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(geo.O3_GEOMETRY_SETTING, "ON")
    with pytest.raises(ValueError, match=geo.O3_GEOMETRY_SETTING):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    for good in ("RECORD", "OFF"):
        monkeypatch.setenv(geo.O3_GEOMETRY_SETTING, good)
        capsys.readouterr()
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
        lines = [line for line in capsys.readouterr().err.splitlines()
                 if line.startswith(geo.O3_GEOMETRY_SETTING_EVENT + " ")]
        setting = json.loads(lines[0].split(" ", 1)[1])
        assert len(lines) == 1 and setting["mode"] == good
        assert setting["policy_sha256"] == geo.O3_GEOMETRY_POLICY.sha256 and setting["budget_ms"] == 2000


# --- OFF and RECORD keep today's outputs ------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_record_keeps_todays_outputs_byte_for_byte(name):
    assert run(name).geometry is None
    assert digest(run(name, geometry_mode=RECORD)) == HEAD_DIGESTS[name]
    assert digest(run(name, geometry_mode=RECORD, refill_mode=O3RefillMode.RECORD)) == HEAD_DIGESTS[name]
    on = run(name, refill_mode=O3RefillMode.ON)
    assert digest(run(name, refill_mode=O3RefillMode.ON, geometry_mode=RECORD)) == digest(on)


def test_record_on_the_deep_fixture_keeps_todays_outputs():
    off = run("spy_deep", spy_deep())
    assert off.records == () and dict(off.rejections) == {STRUCTURAL: 2, "O3_CANDIDATE_BOUND": 11}
    assert digest(run("spy_deep", spy_deep(), geometry_mode=RECORD)) == digest(off)


# --- the review's case: a valid pair beyond the old oversample ------------------------------------------------------------

def test_the_old_oversample_cannot_reach_a_valid_pair():
    build = run("spy_deep", spy_deep(), refill_mode=O3RefillMode.RECORD)
    (entry,) = build.refill["names"]
    assert (entry["available"], entry["tried"], entry["unwalked"]) == (8, 8, 0)
    assert entry["refill_confirmed"] == [] and all(row["reasons"] == [STRUCTURAL] for row in entry["failed"])
    assert legs(entry["failed"])[0] == "P 599/598 2026-10-16" and legs(entry["failed"])[-1] == "P 592/591 2026-10-16"


def test_geometry_finds_the_pairs_beyond_the_old_oversample():
    from options.credit_detection import assess_o3_credit  # noqa: F401  (evaluate is the judge; see below)

    build = run("spy_deep", spy_deep(), geometry_mode=RECORD)
    document = geometry(build)
    assert document["status"] == "RECORDED" and document["applied"] is False and document["budget_hit"] is False
    assert document["changed"] == ["SPY"] and document["underlyings_gained"] == 1
    (entry,) = document["names"]
    assert entry["invalidation"] == ["P:590"] and entry["screen"] == {"OK": 90}
    assert legs(entry["passed"]) == ["P 590/589 2026-10-16", "P 590/588 2026-10-16"]
    first, second = entry["passed"]
    assert (first["old_pos"], first["adjacent"], first["beyond_old_oversample"]) == (10, True, True)
    assert (second["old_pos"], second["adjacent"], second["beyond_old_oversample"]) == (None, False, True)
    assert (first["credit"], first["cw"], first["exec_credit"], first["width"]) == ("0.22", "0.2200", "0.12", "1")
    assert (second["credit"], second["cw"], second["exec_credit"], second["width"]) == ("0.42", "0.2100", "0.32", "2")
    assert (entry["candidates"], entry["tried"], entry["evaluated"], entry["reused"], entry["unwalked"]) == (
        10, 2, 2, 0, 8)
    assert (entry["lost_before_oversample"], entry["lost_after_oversample"]) == (10, 8)
    totals = document["totals"]
    assert (totals["passed"], totals["passed_beyond_old_oversample"], totals["passed_non_adjacent"]) == (2, 2, 1)
    assert (totals["today_confirmed"], totals["structural_mismatch"]) == (0, 0)
    stages = document["stages"]
    assert (stages["shorts"], stages["pairs"], stages["width_over_bound"], stages["priced"]) == (14, 90, 1, 90)
    assert (stages["inside_invalidation"], stages["shorts_beyond_invalidation"]) == (80, 4)  # 586 has no wing
    assert document["screen"] == {"OK": 90} and document["old_top_screen"] == {"OK": 8}


def test_the_direction_comes_first_and_no_levels_are_computed_without_it():
    calls = []

    def levels(underlyer, stock):
        calls.append(underlyer)
        return levels_factory("98", "110")(underlyer, stock)

    build = run("aapl_falling_trend", aapl(stock_evidence=stock_factory(100, -0.05), structural_levels=levels),
                geometry_mode=RECORD)
    assert digest(build) == HEAD_DIGESTS["aapl_falling_trend"]
    document = geometry(build)
    assert calls == []  # a bearish trend never confirms the put credit: no levels, no invalidation
    assert document["screen"] == {"DIRECTION_NOT_CONFIRMED": 1}
    assert document["old_top_screen"] == {"DIRECTION_NOT_CONFIRMED": 1}
    assert document["totals"]["candidates"] == 0 and document["changed"] == []


def test_the_geometry_picks_pass_o3_itself_when_stored():
    """The same verticals, given to today's producer as its only watched contracts, are stored by O3 unchanged."""
    from options.credit_detection import assess_o3_credit
    from realtime.advanced_options_native_adapters import decode_advanced_o3_invocation_document

    values = spy_deep()
    keep = {"590", "589", "588"}
    rows = tuple(row for row in values["contracts"] if str(row.strike) in keep)
    build = run("spy_deep_590", {**values, "contracts": rows})
    assert sorted((str(row.parts.candidate.legs[0].strike), str(row.parts.candidate.legs[1].strike))
                  for row in build.records) == [("589", "588"), ("590", "589")]
    for record in build.records:
        decoded = decode_advanced_o3_invocation_document(record.document, package=record.parts.package)
        observation = assess_o3_credit(
            decoded.candidate, decoded.decision, activity_contract_id=decoded.activity_contract_id,
            snapshots=decoded.snapshots, structural_invalidation=decoded.structural_invalidation,
            scheduled_cycle=decoded.scheduled_cycle)
        assert observation.structural_invalidation == Decimal("590")


def test_spy_593_geometry_adds_the_wider_wing_and_reuses_the_refill():
    build = run("spy_593", refill_mode=O3RefillMode.ON, geometry_mode=RECORD)
    document = geometry(build)
    (entry,) = document["names"]
    assert legs(entry["passed"]) == ["P 591/588 2026-10-16", "P 591/585 2026-10-16"]
    assert [row["adjacent"] for row in entry["passed"]] == [True, False]
    assert (entry["evaluated"], entry["reused"], entry["candidates"]) == (1, 1, 3)  # 591/588 judged by the refill
    assert len(entry["today"]) == 2 and entry["changed"] is True
    assert document["totals"]["today_confirmed_not_geometry_passed"] == 1  # 588/585: keep reached before it


def test_executable_credit_and_activity_are_required():
    values = spy_deep()
    rows = [row for row in values["contracts"] if str(row.strike) in ("590", "589")]
    short, long = sorted(rows, key=lambda row: row.strike, reverse=True)
    quotes = dict(values["quotes"])
    built, stages = geo.geometry_pairs(rows, quotes, underlying="SPY", direction=1, spot=Decimal("600"),
                                       session_date=SESSION, cutoff=CUTOFF, input_policy=producer.o3_input_policy(),
                                       activity_contract_ids=frozenset())
    assert built == [] and stages["no_activity_source"] == 1
    wide = replace(quotes[short.instrument_id], bid=Decimal("1.50"), ask=Decimal("2.02"))  # mid 1.76, bid 1.50
    quotes[short.instrument_id] = wide
    built, stages = geo.geometry_pairs(rows, quotes, underlying="SPY", direction=1, spot=Decimal("600"),
                                       session_date=SESSION, cutoff=CUTOFF, input_policy=producer.o3_input_policy(),
                                       activity_contract_ids=frozenset({short.contract_id}))
    assert built == [] and stages["executable_credit_not_positive"] == 1 and stages["pairs"] == 1


def test_width_and_dte_bounds_are_todays():
    values = spy_deep()
    built, stages = geo.geometry_pairs(values["contracts"], values["quotes"], underlying="SPY", direction=1,
                                       spot=Decimal("600"), session_date=SESSION, cutoff=CUTOFF,
                                       input_policy=producer.o3_input_policy(),
                                       activity_contract_ids=frozenset(row.contract_id for row in values["contracts"]))
    assert max(row.width for row in built) == Decimal("12")  # 2% of 600
    assert stages["width_over_bound"] == 1
    late = replace(producer.o3_input_policy(), maximum_entry_dte=27)
    built, stages = geo.geometry_pairs(values["contracts"], values["quotes"], underlying="SPY", direction=1,
                                       spot=Decimal("600"), session_date=SESSION, cutoff=CUTOFF, input_policy=late,
                                       activity_contract_ids=frozenset(row.contract_id for row in values["contracts"]))
    assert built == [] and stages["dte_outside_policy"] == 14


# --- budget, failures, the line ------------------------------------------------------------------------------------------

def test_the_budget_stops_the_walk_and_says_so():
    ticks = iter(index * 0.01 for index in range(10_000))
    build = run("spy_deep", spy_deep(), geometry_mode=RECORD, geometry_policy=geo.O3GeometryPolicy(budget_ms=5),
                clock=lambda: next(ticks))
    document = geometry(build)
    (entry,) = document["names"]
    assert document["budget_hit"] is True and entry["budget_hit"] is True
    # One screen fits the 5 ms budget (each clock read is 10 ms); every later pair and old pick is BUDGET, and the
    # one candidate (587/586) is not evaluated.
    assert entry["screen"] == {"BUDGET": 89, "OK": 1} and document["old_top_screen"] == {"BUDGET": 8}
    assert entry["candidates"] == 1 and entry["passed"] == [] and entry["unwalked"] == 1 and entry["evaluated"] == 0
    assert digest(build) == digest(run("spy_deep", spy_deep()))


def test_a_failed_read_rolls_back_its_savepoint_and_is_the_lines_reason():
    def boom(underlyer, required_window):
        raise RuntimeError("bars read failed")

    cursor = RecordingCursor()
    scenario = aapl(valuation_inputs={}, stock_evidence=boom)  # today's pass stops before the stock read
    build = run("aapl_no_valuation", scenario, geometry_mode=RECORD,
                geometry_guard=lambda: refill_savepoint(cursor, geo.SAVEPOINT_NAME))
    assert digest(build) == HEAD_DIGESTS["aapl_no_valuation"]
    assert build.geometry["status"] == "RECORD_FAILED" and build.geometry["reason"] == "RuntimeError: bars read failed"
    assert cursor.sql == ["SAVEPOINT o3_geometry_record", "ROLLBACK TO SAVEPOINT o3_geometry_record"]
    assert geo.render_geometry_line(build.geometry).startswith("O3_GEOMETRY_RECORD_FAILED {")


def test_a_long_line_is_trimmed_under_the_docker_limit_keeping_changed_names():
    row = {"legs": "P 591/588 2026-10-16", "credit": "0.70", "cw": "0.2333", "id": "a" * 16, "pos": 3,
           "old_pos": 12, "adjacent": True, "beyond_old_oversample": True, "exec_credit": "0.60", "width": "3"}
    names = [{"underlying": f"U{index:03d}", "invalidation": {"P": "590", "C": "620"}, "candidates": 40, "tried": 9,
              "evaluated": 9, "reused": 0, "passed": [row, row],
              "failed": [{**row, "reasons": ["O3_DECISION:" + "X" * 80]}] * 4,
              "failed_reasons": {"O3_DECISION:" + "X" * 80: 7}, "today": ["b" * 16], "lost_before_oversample": 30,
              "lost_after_oversample": 6, "changed": index == 7, "budget_hit": False, "unwalked": 0}
             for index in range(60)]
    document = {"contract": geo.RECORD_CONTRACT, "status": "RECORDED", "changed": ["U007"], "totals": {"passed": 120},
                "names": names}
    line = geo.render_geometry_line(document)
    assert len(line.encode("utf-8")) <= 15000 and line.startswith("O3_GEOMETRY_RECORD {")
    trimmed = json.loads(line.split(" ", 1)[1])
    assert trimmed["truncated"] is True and trimmed["totals"] == {"passed": 120}
    assert [value["underlying"] for value in trimmed["names"] if value.get("changed")] == ["U007"]


# --- the producer and the cursor entry ------------------------------------------------------------------------------------

def _produce(monkeypatch, capsys, mode, fail=False):
    from realtime.contracts import canonical_sha256

    monkeypatch.delenv("REALTIME_V3_O3_REFILL", raising=False)
    if mode is None:
        monkeypatch.delenv(geo.O3_GEOMETRY_SETTING, raising=False)
    else:
        monkeypatch.setenv(geo.O3_GEOMETRY_SETTING, mode)
    writes, calls = [], []

    def build(cursor, plan, *, decision_at, **modes):
        calls.append(sorted(modes))
        if fail:
            raise RuntimeError("read failed")
        geometry_mode = modes.get("geometry_mode", geo.O3GeometryMode.OFF)
        extra = {} if geometry_mode is geo.O3GeometryMode.OFF else {
            "geometry_mode": geometry_mode, "geometry_guard": lambda: refill_savepoint(cursor, geo.SAVEPOINT_NAME)}
        return replace(run("spy_593", **extra), stock_instruments=(("SPY", 7),))

    def persist(cursor, record, **values):
        writes.append(("record", str(record.parts.event_id), canonical_sha256(record.document)))
        return True

    def no_input(cursor, outcome, **values):
        writes.append(("no_input", outcome, sorted(values.items())))
        return True

    monkeypatch.setattr(producer, "build_o3_inputs_cursor", build)
    monkeypatch.setattr(producer, "ensure_o3_input_detector_version_cursor", lambda cursor: "f" * 64)
    monkeypatch.setattr(producer, "persist_o3_input_record_cursor", persist)
    monkeypatch.setattr(producer, "persist_o3_no_input_cursor", no_input)
    provider = FakeProvider()
    plan = SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(cohort_id=uid("cohort")),
                           equity_input_receipt=None)
    capsys.readouterr()
    result = producer.produce_o3_inputs(provider, plan, role="app")
    return result, writes, provider.cursor.sql, capsys.readouterr().err.splitlines(), calls


def _today_line(lines):
    (line,) = [row for row in lines if '"advanced_options_o3_inputs"' in row]
    value = json.loads(line)
    value.pop("timings")
    return value


def test_record_writes_exactly_what_off_writes_and_adds_one_line(monkeypatch, capsys):
    off, off_writes, off_sql, off_lines, off_calls = _produce(monkeypatch, capsys, None)
    rec, rec_writes, rec_sql, rec_lines, rec_calls = _produce(monkeypatch, capsys, "RECORD")
    # the O3 refill is ON permanently since r189 (was REALTIME_V3_O3_REFILL=ON), so every build gets its mode
    assert off_calls == [["refill_mode"]] and rec_calls == [["geometry_mode", "refill_mode"]]
    assert off.status == rec.status == "COMPLETE" and rec_writes == off_writes
    assert off_sql == [] and rec_sql == ["SAVEPOINT o3_geometry_record", "RELEASE SAVEPOINT o3_geometry_record"]
    assert _today_line(rec_lines) == _today_line(off_lines)
    assert not any(row.startswith("O3_GEOMETRY") for row in off_lines)
    lines = [row for row in rec_lines if row.startswith("O3_GEOMETRY")]
    assert len(lines) == 1 and lines[0].startswith("O3_GEOMETRY_RECORD {")


def test_a_producer_failure_still_gives_one_failed_geometry_line(monkeypatch, capsys):
    result, writes, _sql, lines, _calls = _produce(monkeypatch, capsys, "RECORD", fail=True)
    assert result.status == "UNAVAILABLE" and writes == []
    geometry_lines = [row for row in lines if row.startswith("O3_GEOMETRY")]
    assert len(geometry_lines) == 1 and geometry_lines[0].startswith("O3_GEOMETRY_RECORD_FAILED {")
    off, _writes, _sql, off_lines, _calls = _produce(monkeypatch, capsys, None, fail=True)
    assert off.status == "UNAVAILABLE" and not any(row.startswith("O3_GEOMETRY") for row in off_lines)


def test_build_cursor_passes_the_mode_and_its_savepoint_only_under_record(monkeypatch):
    from realtime import advanced_options_native_loader as loader

    seen = {}

    def assemble(**values):
        seen.clear()
        seen.update(values)
        return producer.O3InputBuild((), (), 0, ())

    monkeypatch.setattr(producer, "load_watched_contracts_cursor", lambda cursor, plan: ())
    monkeypatch.setattr(producer, "load_leg_marks_cursor", lambda cursor, ids, cutoff: {})
    monkeypatch.setattr(producer, "leg_quotes_from_plan", lambda plan, contracts, marks: {})
    monkeypatch.setattr(producer, "load_stock_instruments_cursor", lambda cursor, securities: ())
    monkeypatch.setattr(producer, "load_spots_cursor", lambda cursor, instruments, **values: {})
    monkeypatch.setattr(producer, "valuation_inputs_from_plan", lambda plan: {})
    monkeypatch.setattr(producer, "assemble_o3_inputs", assemble)
    monkeypatch.setattr(loader, "_load_o1", lambda cursor, plan, evidence: (SimpleNamespace(invocations=()), None))
    plan = SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(session_date=SESSION, cohort_id=uid("c")),
                           rolling_state=SimpleNamespace(state_id=uid("s")),
                           source_flow=SimpleNamespace(source_flow_id=uid("f")))
    cursor = RecordingCursor()
    producer.build_o3_inputs_cursor(cursor, plan, decision_at=NOW)
    assert "geometry_mode" not in seen and "geometry_guard" not in seen
    producer.build_o3_inputs_cursor(cursor, plan, decision_at=NOW, geometry_mode=RECORD)
    assert seen["geometry_mode"] is RECORD and seen["refill_guard"] is None
    with seen["geometry_guard"]():
        pass
    assert cursor.sql == ["SAVEPOINT o3_geometry_record", "RELEASE SAVEPOINT o3_geometry_record"]
