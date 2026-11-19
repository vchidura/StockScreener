"""G106 O3 refill (Nov 19): REALTIME_V3_O3_REFILL OFF / RECORD / ON on the O3 input producer.

The review's case (G106_DETECTOR_QUALITY_REVIEW_20261118 section 3): SPY puts 585/588/591/594/597, structural
invalidation 593. Today the two highest credit/width verticals (597/594, 594/591) take both slots and both fail; the
refill walks on to 591/588 and 588/585, which pass. OFF and RECORD keep today's outputs byte for byte (digests pinned
from HEAD 38c890f on the existing O3 fixtures, ids deterministic); RECORD only adds one line; ON stores the refill."""
from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from options.dual_origin import ActivitySource
from realtime import advanced_options_o3_producer as producer
from realtime.advanced_options_o3_inputs import LegQuote, WatchedContract
from realtime.advanced_options_o3_producer import LegMark, ValuationInput, assemble_o3_inputs, refill_savepoint
from realtime.advanced_options_o3_refill import (
    O3_REFILL_POLICY,
    O3_REFILL_SETTING,
    O3RefillMode,
    O3RefillPolicy,
    refill_walk,
    render_refill_line,
)

UTC = timezone.utc
NOW = datetime(2026, 9, 18, 15, 20, tzinfo=UTC)
MARKET = NOW - timedelta(minutes=20)
CUTOFF = NOW - timedelta(minutes=15)
SESSION = MARKET.date()
EXPIRY = date(2026, 10, 16)  # 28 DTE


def uid(name):
    return uuid5(NAMESPACE_URL, f"o3-parity:{name}")


SECURITY = uid("security")


def contract(underlying, instrument_id, contract_id, strike, side="P"):
    ticker = f"O:{underlying}261016{side}{int(Decimal(strike) * 1000):08d}"
    return WatchedContract(instrument_id=instrument_id, contract_id=contract_id, catalog_version_id=contract_id + 1000,
                           contract_ticker=ticker, underlying=underlying, call_put=side, strike=Decimal(strike),
                           expiration=EXPIRY, multiplier=100)


def mark(row, bid, ask):
    bid, ask = Decimal(bid), Decimal(ask)
    return LegMark(evidence_id=uid(f"mark:{row.instrument_id}"), instrument_id=row.instrument_id, bid=bid, ask=ask,
                   mark=(bid + ask) / 2, market_time=CUTOFF - timedelta(minutes=1),
                   observed_time=CUTOFF - timedelta(seconds=55), payload_sha256="d" * 64)


def source(row, underlyer):
    return ActivitySource(
        security_id=SECURITY, underlyer=underlyer, contract_id=row.contract_id, contract_ticker=row.contract_ticker,
        contract_type="PUT" if row.call_put == "P" else "CALL", expiration_date=EXPIRY,
        expiration_cutoff=NOW + timedelta(days=28), snapshot_id=uid(f"snap:{row.contract_id}"),
        snapshot_payload_sha256="a" * 64, batch_id=uid("batch"), matrix_id=uid("matrix-src"),
        configuration_sha256="b" * 64, market_policy_sha256="c" * 64, volume_session=SESSION, day_volume=600,
        open_interest=200, oi_settlement_session=SESSION - timedelta(days=1), oi_observed_at=NOW - timedelta(minutes=3),
        market_time=MARKET, observed_at=NOW - timedelta(minutes=3), recorded_at=NOW - timedelta(minutes=2),
        received_at=NOW - timedelta(minutes=1))


def trend_rows(end, base, step, count=202):
    rows = []
    for index in range(count):
        bar_end = end - timedelta(minutes=30 * (count - 1 - index))
        close = base + step * index
        rows.append(dict(bar_revision_id=uid(f"bar:{index}"), bar_end=bar_end, session_date=bar_end.date(),
                         high_price=close + 0.2, low_price=close - 0.2, close_price=close, volume=1000,
                         created_at=bar_end + timedelta(seconds=30), system_observed_at=bar_end + timedelta(seconds=20)))
    return rows


def daily_rows(close, count=22):
    return [dict(bar_revision_id=uid(f"day:{index}"), bar_end=datetime.combine(SESSION - timedelta(days=count - index),
                 datetime.min.time(), UTC) + timedelta(hours=20), session_date=SESSION - timedelta(days=count - index),
                 high_price=close + 1, low_price=close - 1, close_price=close, volume=1_000_000,
                 created_at=NOW - timedelta(days=1), system_observed_at=NOW - timedelta(days=1)) for index in range(count)]


def stock_factory(base, step, calls=None):
    from options.intraday_participation import build_canonical_trend_evidence

    def stock(underlyer, required_window):
        if calls is not None:
            calls.append((underlyer, required_window))
        return build_canonical_trend_evidence(
            security_id=SECURITY, underlyer=underlyer, session_date=SESSION, required_window=required_window,
            trend_bars=trend_rows(required_window, base, step), daily_bars=daily_rows(base), split_clear=True,
            received_at=NOW - timedelta(seconds=30), session_close=NOW + timedelta(hours=4))

    return stock


def levels_factory(stop, target):
    def levels(underlyer, stock):
        return ({"interval": "30m", "market_time": stock.required_window, "computed_at": NOW,
                 "bar_revision_ids": (uid("levels-bar"),),
                 "levels": {1: {"stops": [{"price": stop, "source": "Price Action"}],
                                "targets": [{"price": target, "source": "Price Action"}], "atr": "1.5"},
                            -1: {"stops": [{"price": target, "source": "Price Action"}],
                                 "targets": [{"price": stop, "source": "Price Action"}], "atr": "1.5"}}},
                SimpleNamespace(security_id=SECURITY, ticker=underlyer))

    return levels


def aapl(**changes):
    """The fixture of test_o3_producer_nov13 (AAPL 97/96 put credit vertical), with deterministic ids."""
    short, long = contract("AAPL", 11, 101, "97"), contract("AAPL", 12, 102, "96")
    marks = {11: mark(short, "1.15", "1.25"), 12: mark(long, "0.85", "0.95")}
    quotes = {row.instrument_id: LegQuote(row.instrument_id, marks[row.instrument_id].bid, marks[row.instrument_id].ask,
                                          marks[row.instrument_id].market_time, 600, 1000) for row in (short, long)}
    values = dict(contracts=(short, long), quotes=quotes, marks=marks, activity_sources=(source(short, "AAPL"),),
                  spot_by_underlying={"AAPL": (Decimal("100"), CUTOFF - timedelta(minutes=1))},
                  valuation_inputs={("AAPL", EXPIRY): ValuationInput(Decimal("0.04"), Decimal("0.005"), "bsm-v1")},
                  stock_evidence=stock_factory(100, 0.05), structural_levels=levels_factory("98", "110"))
    values.update(changes)
    return values


SPY_STRIKES = ("585", "588", "591", "594", "597")
SPY_MARKS = ("1.00", "1.50", "2.20", "3.10", "4.20")  # the review's reproducer


def spy(stop="593", **changes):
    rows = [contract("SPY", 20 + index, 200 + index, strike) for index, strike in enumerate(SPY_STRIKES)]
    marks = {row.instrument_id: mark(row, str(Decimal(value) - Decimal("0.05")), str(Decimal(value) + Decimal("0.05")))
             for row, value in zip(rows, SPY_MARKS)}
    quotes = {row.instrument_id: LegQuote(row.instrument_id, marks[row.instrument_id].bid, marks[row.instrument_id].ask,
                                          marks[row.instrument_id].market_time, 3000, 1000) for row in rows}
    values = dict(contracts=tuple(rows), quotes=quotes, marks=marks,
                  activity_sources=tuple(source(row, "SPY") for row in rows),
                  spot_by_underlying={"SPY": (Decimal("600"), CUTOFF - timedelta(minutes=1))},
                  valuation_inputs={("SPY", EXPIRY): ValuationInput(Decimal("0.04"), Decimal("0.013"), "bsm-v1")},
                  stock_evidence=stock_factory(590, 0.05), structural_levels=levels_factory(stop, "620"))
    values.update(changes)
    return values


SCENARIOS = {
    "aapl_confirmed": lambda: aapl(),
    "aapl_no_activity": lambda: aapl(activity_sources=(source(contract("AAPL", 14, 104, "90"), "AAPL"),)),
    "aapl_falling_trend": lambda: aapl(stock_evidence=stock_factory(100, -0.05)),
    "aapl_inside_invalidation": lambda: aapl(structural_levels=levels_factory("96.5", "110")),
    "aapl_no_levels": lambda: aapl(structural_levels=lambda underlyer, stock: None),
    "aapl_no_valuation": lambda: aapl(valuation_inputs={}),
    "spy_593": lambda: spy("593"),
    "spy_595": lambda: spy("595"),
}

# The producer's outputs at HEAD 38c890f (image r143, before this change) for each scenario: records (event id,
# candidate id, rank, activity, invalidation, retained document), rejections, considered and outcomes.
HEAD_DIGESTS = {
    "aapl_confirmed": "0fb079ad1a5dab3b6d2affd608f8c4eb0a40bd5dfde0e2e6b3684f3401341f1d",
    "aapl_no_activity": "f435ba33c706385ebc6ccd8a2eeaef0aa0e9ed95b9d2f1b2c8fb799c3ce3ad45",
    "aapl_falling_trend": "8f472cf2768f9a9867297452adfb930554b2e97aeb64649cdd248a6fe5b356eb",
    "aapl_inside_invalidation": "1cd744f6f088e37561ccebc5c63d0c432fe084dd50c51d57ddad352a3f7808f8",
    "aapl_no_levels": "895c79ec2642bc5aa170381b730e540fc33781e0f0b31bf4a22545576123205d",
    "aapl_no_valuation": "1201862d1b8e43ccac7f8aeef58aa23a74ae5e63dca431aa2b34ebe645c52ebe",
    "spy_593": "cf86aa4a419ba124c9ae123eb5ba6435dd801d56612455852408413b5512e144",
    "spy_595": "66c903b62ed1ecead9a5cc880962ac79261f0923ca20eb50effca9dd2b91cfdb",
}
STRUCTURAL = "O3_ASSESSMENT:Value error, O3 short strike is inside structural invalidation"


def run(name, scenario=None, **extra):
    return assemble_o3_inputs(**(scenario or SCENARIOS[name]()), cohort_id=uid("cohort"), matrix_id=uid("matrix"),
                              session_date=SESSION, cutoff=CUTOFF, decision_at=NOW,
                              session_close=NOW + timedelta(hours=4), batch_id=uid("batch-id"), **extra)


def digest(build) -> str:
    value = {
        "records": [{"event_id": str(row.parts.event_id), "candidate_id": str(row.parts.candidate.candidate_id),
                     "rank": row.parts.candidate.rank, "activity": row.activity_contract_id,
                     "invalidation": str(row.structural_invalidation), "document": row.document}
                    for row in build.records],
        "rejections": [list(row) for row in build.rejections],
        "considered": build.candidates_considered,
        "outcomes": [[row.underlying, row.considered, row.confirmed, [list(item) for item in row.rejections]]
                     for row in build.outcomes],
        "stock_instruments": [list(row) for row in build.stock_instruments],
    }
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def legs(rows):
    return [row["legs"] for row in rows]


def shorts(build):
    return [(row.parts.candidate.legs[0].strike, row.parts.candidate.rank) for row in build.records]


# --- the switch and the policy ---------------------------------------------------------------------------------------

def test_switch_values_and_invalid_value_raises():
    from realtime.advanced_options_o3_refill import o3_refill_mode

    assert o3_refill_mode({}) is O3RefillMode.OFF
    assert o3_refill_mode({O3_REFILL_SETTING: " "}) is O3RefillMode.OFF
    assert o3_refill_mode({O3_REFILL_SETTING: "record"}) is O3RefillMode.RECORD
    assert o3_refill_mode({O3_REFILL_SETTING: " On "}) is O3RefillMode.ON
    for bad in ("1", "TRUE", "RECORDING", "enabled"):
        with pytest.raises(ValueError, match=O3_REFILL_SETTING):
            o3_refill_mode({O3_REFILL_SETTING: bad})


def test_producer_reads_an_invalid_value_as_off_and_never_raises(monkeypatch):
    from realtime.advanced_options_o3_refill import o3_refill_mode_or_off

    monkeypatch.setenv(O3_REFILL_SETTING, "bogus")
    assert o3_refill_mode_or_off() is O3RefillMode.OFF
    monkeypatch.setenv(O3_REFILL_SETTING, "RECORD")
    assert o3_refill_mode_or_off() is O3RefillMode.RECORD


def test_window_service_start_checks_the_switch():
    source_text = (Path(producer.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source_text.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    assert "o3_refill_mode()" in source_text[start:source_text.index("provider = None", start)]


def test_policy_is_pinned():
    policy = O3_REFILL_POLICY
    assert (policy.oversample_per_underlying, policy.keep_confirmed_per_underlying, policy.refill_budget_ms) == (8, 2, 2000)
    assert policy.execution_permission is False
    assert policy.sha256 == "80b0d3f837c6c11371fc938256e20b1b869207363ada3c015ab8d51b9ec644b6"


# --- OFF and RECORD keep today byte for byte ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_off_is_head_byte_for_byte(name):
    build = run(name)
    assert digest(build) == HEAD_DIGESTS[name]
    assert build.refill is None
    explicit = run(name, refill_mode=O3RefillMode.OFF)
    assert digest(explicit) == HEAD_DIGESTS[name] and explicit.refill is None


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_record_keeps_todays_outputs_and_adds_only_the_document(name):
    build = run(name, refill_mode=O3RefillMode.RECORD)
    assert digest(build) == HEAD_DIGESTS[name]
    assert build.refill["status"] == "RECORDED" and build.refill["applied"] is False
    assert build.refill["policy_sha256"] == O3_REFILL_POLICY.sha256


# --- the review's case ---------------------------------------------------------------------------------------------------

def test_spy_585_597_off_keeps_the_two_failing_picks():
    build = run("spy_593")
    assert build.records == () and build.candidates_considered == 2
    assert dict(build.rejections) == {STRUCTURAL: 2, "O3_CANDIDATE_BOUND": 2}


def test_spy_585_597_record_logs_the_two_that_pass_and_stores_nothing_new():
    build = run("spy_593", refill_mode=O3RefillMode.RECORD)
    assert build.records == ()  # today's two picks fail; RECORD stores nothing new
    document = build.refill
    assert document["changed"] == ["SPY"] and document["budget_hit"] is False
    assert (document["today_confirmed"], document["refill_confirmed"]) == (0, 2)
    (entry,) = document["names"]
    assert entry["underlying"] == "SPY" and entry["available"] == 4
    assert (entry["tried"], entry["evaluated"], entry["unwalked"]) == (4, 2, 0)  # today's two reused, not evaluated again
    assert entry["today_confirmed"] == []
    assert legs(entry["refill_confirmed"]) == ["P 591/588 2026-10-16", "P 588/585 2026-10-16"]
    assert [row["pos"] for row in entry["refill_confirmed"]] == [3, 4]
    assert [(row["credit"], row["cw"]) for row in entry["refill_confirmed"]] == [("0.70", "0.2333"), ("0.50", "0.1667")]
    assert legs(entry["failed"]) == ["P 597/594 2026-10-16", "P 594/591 2026-10-16"]
    assert all(row["reasons"] == [STRUCTURAL] for row in entry["failed"])
    line = render_refill_line(document)
    assert line.startswith("O3_REFILL_RECORD {") and json.loads(line.split(" ", 1)[1]) == document


def test_spy_585_597_on_returns_the_two_that_pass_ranked_in_walk_order():
    from options.credit_detection import assess_o3_credit
    from realtime.advanced_options_native_adapters import decode_advanced_o3_invocation_document

    build = run("spy_593", refill_mode=O3RefillMode.ON)
    assert shorts(build) == [(Decimal("591"), 1), (Decimal("588"), 2)]
    assert dict(build.rejections) == {STRUCTURAL: 2}
    assert build.candidates_considered == 4
    (outcome,) = build.outcomes
    assert (outcome.underlying, outcome.considered, outcome.confirmed) == ("SPY", 4, 2)
    assert build.refill["status"] == "APPLIED" and build.refill["applied"] is True
    for record in build.records:
        decoded = decode_advanced_o3_invocation_document(record.document, package=record.parts.package)
        observation = assess_o3_credit(
            decoded.candidate, decoded.decision, activity_contract_id=decoded.activity_contract_id,
            snapshots=decoded.snapshots, structural_invalidation=decoded.structural_invalidation,
            scheduled_cycle=decoded.scheduled_cycle)
        assert observation.structural_invalidation == Decimal("593")
        assert observation.candidate_rank == record.parts.candidate.rank


def test_one_failing_pick_is_replaced_and_the_walk_stops_at_two():
    record = run("spy_595", refill_mode=O3RefillMode.RECORD)
    assert shorts(record) == [(Decimal("594"), 2)]  # today: 597/594 fails, 594/591 passes at rank 2
    (entry,) = record.refill["names"]
    assert legs(entry["today_confirmed"]) == ["P 594/591 2026-10-16"]
    assert legs(entry["refill_confirmed"]) == ["P 594/591 2026-10-16", "P 591/588 2026-10-16"]
    assert (entry["tried"], entry["evaluated"], entry["unwalked"]) == (3, 1, 1)
    on = run("spy_595", refill_mode=O3RefillMode.ON)
    assert shorts(on) == [(Decimal("594"), 1), (Decimal("591"), 2)]
    assert dict(on.rejections) == {STRUCTURAL: 1, "O3_CANDIDATE_BOUND": 1}
    # The same vertical has the same event and candidate identity as today's record (rank is not part of either).
    assert on.records[0].parts.event_id == record.records[0].parts.event_id


def test_the_walk_shares_the_stock_cache():
    calls = []
    run("spy_593", scenario=spy("593", stock_evidence=stock_factory(590, 0.05, calls)), refill_mode=O3RefillMode.RECORD)
    assert len(calls) == 1  # one (underlying, window) key for today's pass and the walk


# --- the budget --------------------------------------------------------------------------------------------------------

class SteppingClock:
    def __init__(self, step):
        self.now, self.step = 0.0, step

    def __call__(self):
        self.now += self.step
        return self.now


def test_budget_hit_is_recorded_and_does_not_raise():
    tight = O3RefillPolicy(refill_budget_ms=1000)
    record = run("spy_593", refill_mode=O3RefillMode.RECORD, refill_policy=tight, clock=SteppingClock(5.0))
    assert digest(record) == HEAD_DIGESTS["spy_593"]
    document = record.refill
    assert document["budget_hit"] is True and document["status"] == "RECORDED"
    (entry,) = document["names"]
    assert entry["budget_hit"] is True and entry["unwalked"] == 1
    assert legs(entry["refill_confirmed"]) == ["P 591/588 2026-10-16"]
    on = run("spy_593", refill_mode=O3RefillMode.ON, refill_policy=tight, clock=SteppingClock(5.0))
    assert shorts(on) == [(Decimal("591"), 1)]
    assert dict(on.rejections) == {STRUCTURAL: 2, "O3_REFILL_BUDGET": 1}


@dataclass(frozen=True)
class FakeVertical:
    underlying: str
    position: int
    identity_sha256: str
    rank: int = 0


def test_budget_spans_the_window_and_todays_picks_are_never_budgeted():
    ordered = {name: [FakeVertical(name, index, f"{name}{index}") for index in range(1, 5)] for name in ("AAA", "BBB")}
    seen = []

    def evaluate(row):
        seen.append((row.underlying, row.position, row.rank))
        return ("FAIL",) if row.position <= 2 else object()

    walk = refill_walk(ordered, evaluate=evaluate, policy=O3RefillPolicy(refill_budget_ms=1), today_bound=2,
                       clock=SteppingClock(1.0))
    # AAA: 1, 2 (today's), 3 (budgeted, spends the budget), 4 not tried; BBB: 1, 2 (today's) only.
    assert seen == [("AAA", 1, 1), ("AAA", 2, 1), ("AAA", 3, 1), ("BBB", 1, 1), ("BBB", 2, 1)]
    first, second = walk.underlyings
    assert walk.budget_hit and first.budget_hit and second.budget_hit
    assert (first.tried, first.unwalked_budget, len(first.confirmed)) == (3, 1, 1)
    assert (second.tried, second.unwalked_budget, len(second.confirmed)) == (2, 2, 0)


def test_reused_outcomes_are_not_evaluated_again():
    ordered = {"AAA": [FakeVertical("AAA", index, f"A{index}") for index in range(1, 5)]}
    seen = []
    walk = refill_walk(ordered, evaluate=lambda row: seen.append(row.position) or object(), policy=O3_REFILL_POLICY,
                       today_bound=2, reuse={"A1": ("FAIL",), "A2": object()})
    (entry,) = walk.underlyings
    assert seen == [3] and (entry.tried, entry.evaluated, entry.unwalked_keep) == (3, 1, 1)
    assert [position for position, _row in entry.today_confirmed] == [2]


# --- RECORD never raises and never writes ------------------------------------------------------------------------------

class RaisingAfter(dict):
    """A valuation mapping that fails on the n-th read (today's pass reads it 4 times for the two picks)."""

    def __init__(self, values, after):
        super().__init__(values)
        self.reads, self.after = 0, after

    def get(self, key, default=None):
        self.reads += 1
        if self.reads > self.after:
            raise RuntimeError("synthetic read failure")
        return super().get(key, default)


def test_a_failure_in_the_walk_is_a_failed_line_and_today_is_unchanged():
    scenario = spy("593")
    scenario["valuation_inputs"] = RaisingAfter(scenario["valuation_inputs"], after=4)
    build = run("spy_593", scenario=scenario, refill_mode=O3RefillMode.RECORD)
    assert digest(build) == HEAD_DIGESTS["spy_593"]
    assert build.refill["status"] == "RECORD_FAILED" and "synthetic read failure" in build.refill["reason"]
    assert render_refill_line(build.refill).startswith("O3_REFILL_RECORD_FAILED {")


def test_a_failing_guard_is_a_failed_line():
    @contextmanager
    def guard():
        raise RuntimeError("savepoint refused")
        yield  # pragma: no cover

    build = run("spy_595", refill_mode=O3RefillMode.RECORD, refill_guard=guard)
    assert digest(build) == HEAD_DIGESTS["spy_595"]
    assert build.refill["status"] == "RECORD_FAILED" and "savepoint refused" in build.refill["reason"]


class RecordingCursor:
    def __init__(self):
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append(sql)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


def test_refill_savepoint_releases_on_success_and_rolls_back_on_error():
    cursor = RecordingCursor()
    with refill_savepoint(cursor):
        pass
    assert cursor.sql == ["SAVEPOINT o3_refill_record", "RELEASE SAVEPOINT o3_refill_record"]
    cursor = RecordingCursor()
    with pytest.raises(RuntimeError):
        with refill_savepoint(cursor):
            raise RuntimeError("read failed")
    assert cursor.sql == ["SAVEPOINT o3_refill_record", "ROLLBACK TO SAVEPOINT o3_refill_record"]


class FakeProvider:
    def __init__(self):
        self.cursor = RecordingCursor()

    @contextmanager
    def transaction(self, role, *, read_only, isolation_level):
        assert read_only is False and isolation_level == "REPEATABLE READ"
        cursor = self.cursor
        yield SimpleNamespace(connection=SimpleNamespace(cursor=lambda cursor_factory=None: cursor))


def _produce(monkeypatch, capsys, mode, name="spy_595", fail=False):
    from realtime.contracts import canonical_sha256

    if mode is None:
        monkeypatch.delenv(O3_REFILL_SETTING, raising=False)
    else:
        monkeypatch.setenv(O3_REFILL_SETTING, mode)
    writes = []

    def build(cursor, plan, *, decision_at, refill_mode=O3RefillMode.OFF):
        if fail:
            raise RuntimeError("read failed")
        built = run(name, refill_mode=refill_mode,
                    refill_guard=(lambda: refill_savepoint(cursor)) if refill_mode is O3RefillMode.RECORD else None)
        return replace(built, stock_instruments=(("SPY", 7),))

    def persist(cursor, record, **values):
        writes.append(("record", str(record.parts.event_id), canonical_sha256(record.document), sorted(values.items())))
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
    lines = capsys.readouterr().err.splitlines()
    return result, writes, provider.cursor.sql, lines


def _today_line(lines):
    (line,) = [row for row in lines if row.startswith('{"considered"') or '"advanced_options_o3_inputs"' in row]
    value = json.loads(line)
    value.pop("timings")
    return value


@pytest.mark.parametrize("name", ["spy_593", "spy_595", "aapl_confirmed"])
def test_record_writes_exactly_what_off_writes(monkeypatch, capsys, name):
    off, off_writes, off_sql, off_lines = _produce(monkeypatch, capsys, None, name)
    rec, rec_writes, rec_sql, rec_lines = _produce(monkeypatch, capsys, "RECORD", name)
    assert off.status == rec.status == "COMPLETE"
    assert rec_writes == off_writes and (rec.written, rec.records) == (off.written, off.records)
    assert off_sql == [] and rec_sql == ["SAVEPOINT o3_refill_record", "RELEASE SAVEPOINT o3_refill_record"]
    assert _today_line(rec_lines) == _today_line(off_lines)
    assert not any(row.startswith("O3_REFILL") for row in off_lines)
    refill_lines = [row for row in rec_lines if row.startswith("O3_REFILL")]
    assert len(refill_lines) == 1 and refill_lines[0].startswith("O3_REFILL_RECORD {")


def test_on_writes_the_refill_records(monkeypatch, capsys):
    off, off_writes, _sql, _lines = _produce(monkeypatch, capsys, None, "spy_593")
    on, on_writes, on_sql, on_lines = _produce(monkeypatch, capsys, "ON", "spy_593")
    assert [row[0] for row in off_writes] == ["no_input"] and off.written == 0
    assert [row[0] for row in on_writes] == ["record", "record"] and on.written == 2 and on_sql == []
    assert sum(row.startswith("O3_REFILL_RECORD {") for row in on_lines) == 1


def test_a_producer_failure_still_gives_one_failed_refill_line(monkeypatch, capsys):
    result, writes, _sql, lines = _produce(monkeypatch, capsys, "RECORD", fail=True)
    assert result.status == "UNAVAILABLE" and writes == []
    refill_lines = [row for row in lines if row.startswith("O3_REFILL")]
    assert len(refill_lines) == 1 and refill_lines[0].startswith("O3_REFILL_RECORD_FAILED {")
    off, _writes, _sql, off_lines = _produce(monkeypatch, capsys, None, fail=True)
    assert off.status == "UNAVAILABLE" and not any(row.startswith("O3_REFILL") for row in off_lines)


def test_build_cursor_passes_the_mode_and_the_savepoint(monkeypatch):
    from realtime import advanced_options_native_loader as loader

    seen = {}

    def assemble(**values):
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
    assert seen["refill_mode"] is O3RefillMode.OFF and seen["refill_guard"] is None
    producer.build_o3_inputs_cursor(cursor, plan, decision_at=NOW, refill_mode=O3RefillMode.RECORD)
    assert seen["refill_mode"] is O3RefillMode.RECORD
    with seen["refill_guard"]():
        pass
    assert cursor.sql == ["SAVEPOINT o3_refill_record", "RELEASE SAVEPOINT o3_refill_record"]
    producer.build_o3_inputs_cursor(cursor, plan, decision_at=NOW, refill_mode=O3RefillMode.ON)
    assert seen["refill_mode"] is O3RefillMode.ON and seen["refill_guard"] is None


# --- the line ------------------------------------------------------------------------------------------------------------

def test_a_long_line_is_trimmed_under_the_docker_limit_keeping_changed_names():
    row = {"legs": "P 591/588 2026-10-16", "credit": "0.70", "cw": "0.2333", "id": "a" * 16, "pos": 3}
    names = [{"underlying": f"U{index:03d}", "available": 8, "tried": 8, "evaluated": 6, "changed": index == 7,
              "today_confirmed": [row, row], "refill_confirmed": [row, row],
              "failed": [{**row, "reasons": ["O3_DECISION:" + "X" * 80]}] * 6, "budget_hit": False, "unwalked": 0}
             for index in range(60)]
    document = {"contract": "o3-refill-record-v1", "status": "RECORDED", "changed": ["U007"], "names": names}
    line = render_refill_line(document)
    assert len(line.encode("utf-8")) <= 15000 and line.startswith("O3_REFILL_RECORD {")
    trimmed = json.loads(line.split(" ", 1)[1])
    assert trimmed["truncated"] is True and trimmed["changed"] == ["U007"]
    assert [row["underlying"] for row in trimmed["names"] if row.get("changed")] == ["U007"]
