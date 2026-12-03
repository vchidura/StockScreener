"""r206 row 8 (G106 W5 follow-up, Dec 4 2026): O3 on the REST broad-scan route's relative-activity rule, RECORD only.

Switch REALTIME_V3_O3_RELATIVE_ACTIVITY (OFF / RECORD; ON refused at start). OFF = the producer as at 7f84322c (no
plan, no read, no walk, no line); RECORD = one extra walk (variant kind RELATIVE of run_variants) and its own line,
changing no record, count, reason or write. The verdict is the broad selector's own relative test on its own bucket."""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

import realtime.advanced_options_o3_activity_policy as w2
import realtime.advanced_options_o3_relative_activity as rel
from realtime.advanced_options_o3_relative_activity import (
    EVENT,
    SETTING,
    RecordMode,
    RelativeInputs,
    RelativeJudge,
    RelativeVerdict,
    emit_relative_line,
    policy_from_document,
    prepare_o3_relative_activity,
    read_relative_inputs_cursor,
    relative_activity_mode,
    relative_finding,
    relative_verdict,
    trail_points,
    trailing_from_points,
)
from realtime.advanced_options_o3_inputs import O3InputPolicy
from realtime.options_broad_selector import Baseline, Trailing, relative_test, selector_policy, slot_of
from test_o3_activity_policy_dec2 import _activity_row, _assemble, _records, _request, _rest_sources
from test_o3_producer_nov13 import CONTRACTS, CUTOFF, LONG, NOW, SESSION, SHORT, _source, _stock_factory

UTC = timezone.utc
W2_SETTINGS = (w2.REST_SETTING, w2.REVIEW_SETTING, "REALTIME_V3_O1_O3_ACTIVITY_SHADOW", "REALTIME_V3_OS_ACTIVITY_INPUT")
COLUMNS = ["underlying", "contract_type", "slot", "dte_group", "mny_bin", "sessions", "n", "volume", "v15_median",
           "v15_p95", "v15_p99", "p15_p99", "p15_median", "p15_p95"]


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for key in (SETTING, *W2_SETTINGS):
        monkeypatch.delenv(key, raising=False)
    yield


def _baseline(p99=500.0, sessions=12, underlying="AAPL"):
    """A one-row MONEYNESS table: AAPL puts, the 10:30 slot (CUTOFF 11:05 ET, 15-minute trail midpoint 10:57:30), 28 DTE
    group, OTM3-7% (strike 97 / 96 at spot 100)."""
    from realtime.options_broad_scan import dte_group

    row = [underlying, "PUT", "10:30", dte_group(28), "OTM3-7%", sessions, 30, 1.0, p99 / 5, p99 / 2, p99, 0.0, 0.0,
           0.0]
    empty = {"columns": COLUMNS, "key": COLUMNS[:5], "rows": []}
    return Baseline({"buckets_moneyness": {"columns": COLUMNS, "key": COLUMNS[:5], "rows": [row]},
                     "buckets_delta": empty, "pooled_by_profile": empty}, file_sha256="f" * 64)


def _inputs(volume=1000.0, *, state="OK", seconds=900.0, tickers=(SHORT.contract_ticker, LONG.contract_ticker),
            status="OK"):
    trailing = {ticker: Trailing(state, seconds, volume if state == "OK" else None) for ticker in tickers}
    return RelativeInputs(policy=rel.load_policy(), session_date=SESSION, cutoff=CUTOFF, now_at=CUTOFF,
                          trailing=trailing, status=status)


@pytest.fixture()
def synthetic(monkeypatch):
    holder = {"baseline": _baseline()}
    monkeypatch.setattr(rel, "selector_parts", lambda policy: (selector_policy(), holder["baseline"]))
    return holder


def _relative_request(inputs, *, rest=(), names=()):
    return _request(set(names), rest=rest, relative=inputs)


# ---- the switch, the policy, the plan -------------------------------------------------------------------------------

def test_the_switch_parses_off_and_record_and_refuses_on_and_anything_else():
    assert relative_activity_mode({}) is RecordMode.OFF
    assert relative_activity_mode({SETTING: " "}) is RecordMode.OFF
    assert relative_activity_mode({SETTING: "off"}) is RecordMode.OFF
    assert relative_activity_mode({SETTING: "record"}) is RecordMode.RECORD
    with pytest.raises(ValueError, match="o3_options_first_credit_v3"):
        relative_activity_mode({SETTING: "ON"})
    with pytest.raises(ValueError):
        relative_activity_mode({SETTING: "SHADOW"})
    assert rel.relative_activity_on({SETTING: "ON"}) is False  # a window never fails on it (refused at start)
    with pytest.raises(ValueError):
        prepare_o3_relative_activity({SETTING: "ON"})
    assert prepare_o3_relative_activity({}) is RecordMode.OFF
    assert prepare_o3_relative_activity({SETTING: "RECORD"}) is RecordMode.RECORD


def test_the_policy_is_record_only_at_7_30_dte_and_pins_the_selectors_baseline():
    policy = rel.load_policy()
    assert policy.document["applied"] is False and policy.document["execution_permission"] is False
    (variant,) = policy.variants
    assert (variant.name, variant.band, variant.sources, variant.activity) == (
        "O3_RELATIVE_ACTIVITY_7_30", (7, 30), "O1_REST", "RELATIVE")
    selector, _baseline = rel.selector_parts(policy)
    assert selector.baseline_file == policy.baseline_file and selector.baseline_file_sha256 == policy.baseline_sha256
    assert policy.minimum_sessions == selector.minimum_sessions == 10
    for change in ({"applied": True}, {"test": "P95"}, {"delta": "PASSED"}, {"variants": []},
                   {"baseline": {"file": "x.json"}}, {"budget_ms": 0}):
        with pytest.raises(ValueError):
            policy_from_document({**policy.document, **change})
    with pytest.raises(ValueError, match="not the broad selector"):
        rel.selector_parts(replace(policy, baseline_sha256="0" * 64))


def test_off_leaves_the_producer_plan_as_today():
    assert w2.activity_plan({}) is None                                   # everything OFF: no plan (today)
    review_only = w2.activity_plan({w2.REVIEW_SETTING: "RECORD"})
    assert review_only.relative is None and review_only == w2.ActivityPlan(
        policy=w2.load_policy(), variants=w2.active_variants(w2.load_policy(), rest=False, review=True),
        rest_line=False, review_line=True)
    assert review_only.reads is True
    relative_only = w2.activity_plan({SETTING: "RECORD"})
    assert relative_only.variants == () and relative_only.relative == rel.load_policy()
    assert relative_only.reads is True                                    # its variant reads O1 + REST sources
    assert w2.ReviewRequest(variants=(), policy=w2.load_policy()).relative is None
    assert w2.Variant("X", 1, 2, "O1", "REVIEW").activity == "RATIO"


def test_canonical_trend_without_activity_is_unchanged_and_takes_a_precomputed_finding():
    from options.dual_origin import assess_options_credit_canonical_trend
    from options.intraday_participation import assess_canonical_trend, latest_completed_30m_window

    source = _source()
    stock = _stock_factory()("AAPL", latest_completed_30m_window(min(CUTOFF, source.market_time)))
    today = assess_canonical_trend(source, stock, direction=1, market_cutoff=CUTOFF, decision_at=NOW)
    again = assess_canonical_trend(source, stock, direction=1, market_cutoff=CUTOFF, decision_at=NOW, activity=None)
    assert today == again and today[1] == "UNMATCHED"                     # a put leg on a bullish thesis
    assert assess_options_credit_canonical_trend(source, stock, direction=1, market_cutoff=CUTOFF,
                                                 decision_at=NOW).disposition == "CONFIRMED"
    finding = SimpleNamespace(disposition="NOT_DETECTED", reasons=("RELATIVE_ACTIVITY_BELOW_P99",),
                              valid_until=today[4])
    taken = assess_canonical_trend(source, stock, direction=1, market_cutoff=CUTOFF, decision_at=NOW, activity=finding)
    assert taken[0] is finding and taken[1] == "NOT_DETECTED" and "RELATIVE_ACTIVITY_BELOW_P99" in taken[2]


# ---- the trailing window, the verdict, the finding -----------------------------------------------------------------

def test_trailing_volumes_follow_the_selectors_trailing_window():
    ticker = SHORT.contract_ticker
    history = [(CUTOFF - timedelta(seconds=1200), {ticker: 100}), (CUTOFF - timedelta(seconds=900), {ticker: 400}),
               (CUTOFF - timedelta(seconds=600), {ticker: 500}), (CUTOFF, {ticker: 1300, "O:OTHER": 5}),
               (CUTOFF + timedelta(seconds=300), {ticker: 9999})]           # after the window: never read
    points = trail_points(history, tickers=[ticker], now_at=CUTOFF)
    assert [point.volume for point in points[ticker]] == [100, 400, 500, 1300] and "O:OTHER" not in points
    trailing = trailing_from_points(points, session_date=SESSION)[ticker]
    assert (trailing.state, trailing.seconds, trailing.volume) == ("OK", 900.0, 900.0)
    sparse = trailing_from_points(trail_points([history[0], history[3]], tickers=[ticker], now_at=CUTOFF),
                                  session_date=SESSION)[ticker]
    assert sparse.state == "INTERVAL_UNAVAILABLE"                         # 1,200 s back is outside 780-1,020 s
    unknown = trailing_from_points(trail_points([(CUTOFF - timedelta(seconds=900), {ticker: None}),
                                                 (CUTOFF, {ticker: 50})], tickers=[ticker], now_at=CUTOFF),
                                   session_date=SESSION)[ticker]
    assert unknown.state == "VOLUME_UNKNOWN"
    opening = datetime(2026, 9, 18, 13, 40, tzinfo=UTC)                   # 09:40 ET: the first 15 minutes
    first = trailing_from_points(trail_points([(opening - timedelta(seconds=900), {ticker: 0}), (opening, {ticker: 9})],
                                              tickers=[ticker], now_at=opening), session_date=SESSION)[ticker]
    assert first.state == "FIRST_15_MINUTES"


def test_the_verdict_is_the_routes_relative_test_on_its_bucket(synthetic):
    from realtime.options_broad_scan import dte_group

    selector, baseline = rel.selector_parts(rel.load_policy())
    source = _source()
    verdict = relative_verdict(source, inputs=_inputs(1000.0), strike=SHORT.strike, spot=Decimal("100"),
                               selector=selector, baseline=baseline)
    bucket = baseline.bucket(underlying="AAPL", instrument_class="STOCK", profile="STOCK_OTHER", contract_type="PUT",
                             slot=slot_of(CUTOFF - timedelta(seconds=450)), group=dte_group(28),
                             delta=None, strike=SHORT.strike, underlying_price=Decimal("100"),
                             lookup=selector.lookup, minimum_sessions=10)
    assert bucket is not None and relative_test(1000.0, None, "UNAVAILABLE", bucket, selector)[0] is True
    assert (verdict.state, verdict.reason, verdict.level, verdict.ratio) == ("PASS", "BUCKET_MONEYNESS", 500.0, 2.0)
    below = relative_verdict(source, inputs=_inputs(499.0), strike=SHORT.strike, spot=Decimal("100"),
                             selector=selector, baseline=baseline)
    assert below.state == "FAIL" and relative_test(499.0, None, "UNAVAILABLE", bucket, selector)[0] is False
    nearer = relative_verdict(source, inputs=_inputs(1000.0), strike=Decimal("99.5"), spot=Decimal("100"),
                              selector=selector, baseline=baseline)
    assert (nearer.state, nearer.reason) == ("UNAVAILABLE", "BASELINE_UNAVAILABLE")   # ATM: no row in this table
    synthetic["baseline"] = _baseline(sessions=9)
    thin = relative_verdict(source, inputs=_inputs(1000.0), strike=SHORT.strike, spot=Decimal("100"),
                            selector=selector, baseline=synthetic["baseline"])
    assert thin.reason == "BASELINE_UNAVAILABLE"                          # < 10 sessions: unavailable, never zero
    assert relative_verdict(source, inputs=_inputs(state="INTERVAL_UNAVAILABLE"), strike=SHORT.strike,
                            spot=Decimal("100"), selector=selector, baseline=baseline).reason == "TRAIL_INTERVAL_UNAVAILABLE"
    assert relative_verdict(source, inputs=_inputs(tickers=()), strike=SHORT.strike, spot=Decimal("100"),
                            selector=selector, baseline=baseline).reason == "TRAIL_NONE"
    assert relative_verdict(source, inputs=_inputs(status="READ_FAILED:X"), strike=None, spot=None).reason == "NO_INPUTS"


def test_the_finding_keeps_o1s_other_checks_and_replaces_only_the_x3_reason():
    policy = rel.load_policy()
    low = _source(day_volume=300)                                         # 1.5x prior OI: x3 says NOT_DETECTED
    passed = relative_finding(low, RelativeVerdict("PASS", "BUCKET_MONEYNESS"), market_cutoff=CUTOFF,
                              decision_at=NOW, policy=policy)
    assert (passed.disposition, passed.reasons) == ("DETECTED", ()) and passed.volume_oi_ratio == Decimal("1.5")
    assert passed.detector_policy_sha256 == policy.sha256
    failed = relative_finding(low, RelativeVerdict("FAIL", "BUCKET_MONEYNESS"), market_cutoff=CUTOFF,
                              decision_at=NOW, policy=policy)
    assert (failed.disposition, failed.reasons) == ("NOT_DETECTED", ("RELATIVE_ACTIVITY_BELOW_P99",))
    missing = relative_finding(low, RelativeVerdict("UNAVAILABLE", "BASELINE_UNAVAILABLE"), market_cutoff=CUTOFF,
                               decision_at=NOW, policy=policy)
    assert (missing.disposition, missing.reasons) == ("UNAVAILABLE", ("RELATIVE_BASELINE_UNAVAILABLE",))
    undated = relative_finding(_source(oi_settlement_session=SESSION - timedelta(days=5)),
                               RelativeVerdict("PASS", "BUCKET_MONEYNESS"), market_cutoff=CUTOFF, decision_at=NOW,
                               policy=policy)
    assert undated.disposition == "UNAVAILABLE" and undated.reasons == ("DATED_OPEN_INTEREST_UNAVAILABLE",)


# ---- the producer: OFF parity, RECORD adds a document only ------------------------------------------------------------

def test_off_is_today_and_record_changes_no_record_count_or_reason(synthetic):
    today = _assemble(sources=(_source(),))
    assert today.relative is None and today.review is None
    recorded = _assemble(sources=(_source(),), review=_relative_request(_inputs()))
    assert _records(recorded) == _records(today)
    assert recorded.rejections == today.rejections and recorded.outcomes == today.outcomes
    assert recorded.candidates_considered == today.candidates_considered
    assert recorded.review is None                                        # no W2 / W5 variant ran
    assert recorded.relative["status"] == "RECORDED" and recorded.relative["contract"] == rel.VERSION
    (variant,) = recorded.relative["variants"]
    assert variant["name"] == "O3_RELATIVE_ACTIVITY_7_30" and variant["totals"]["would_select"] == 1


def test_a_rest_leg_below_x3_but_above_its_p99_is_would_select_under_the_relative_rule(synthetic):
    rest, _state = _rest_sources({SHORT.contract_ticker: _activity_row(volume=300)})   # REST source, 1.5x prior OI
    build = _assemble(sources=(), review=_relative_request(_inputs(1000.0), rest=rest, names={"POLICY_O1_REST"}))
    assert build.records == ()
    (ratio,) = build.review["variants"]                                   # W2's x3 variant: screened out
    assert ratio["totals"].get("would_select", 0) == 0 and ratio["screen"] == {"PARTICIPATION_NOT_DETECTED": 1}
    (variant,) = build.relative["variants"]
    assert variant["totals"]["would_select"] == 1 and variant["totals"]["source_REST"] == 1
    (item,) = build.relative["items"]
    assert item["kind"] == "RECORD" and item["dte"] == 28 and item["activity"] == SHORT.contract_ticker
    assert item["activity_leg"] == "SHORT" and item["relative"]["state"] == "PASS" and item["relative"]["ratio"] == 2.0
    assert build.relative["verdicts"] == {"PASS:BUCKET_MONEYNESS": 1}
    assert build.relative["trail"]["status"] == "OK"


def test_a_leg_below_its_p99_is_screened_out_and_a_missing_input_is_said(synthetic):
    rest, _state = _rest_sources({SHORT.contract_ticker: _activity_row(volume=300)})
    below = _assemble(sources=(), review=_relative_request(_inputs(400.0), rest=rest))
    (variant,) = below.relative["variants"]
    assert variant["totals"].get("would_select", 0) == 0 and variant["screen"] == {"PARTICIPATION_NOT_DETECTED": 1}
    assert below.relative["verdicts"] == {"FAIL:BUCKET_MONEYNESS": 1}
    unread = _assemble(sources=(), review=_relative_request(_inputs(status="READ_FAILED:Timeout"), rest=rest))
    assert unread.relative["verdicts"] == {"UNAVAILABLE:NO_INPUTS": 1}
    assert unread.relative["trail"]["status"] == "READ_FAILED:Timeout"
    results = w2.run_variants(rel.load_policy().variants, contracts=CONTRACTS, quotes={}, spots={},
                              session_date=SESSION, cutoff=CUTOFF, input_policy=O3InputPolicy(), o1_sources=(),
                              rest_sources=(),
                              screen=None, evaluate=None, seed={}, today={}, policy=w2.load_policy())
    assert [result.status for result in results] == ["RELATIVE_INPUTS_UNAVAILABLE"]


def test_an_o1_source_above_x3_is_still_judged_by_the_relative_rule(synthetic):
    build = _assemble(sources=(_source(),), review=_relative_request(_inputs(100.0)))
    assert len(build.records) == 1                                        # today's x3 record stays
    (variant,) = build.relative["variants"]
    assert variant["totals"].get("would_select", 0) == 0                  # trailing 100 < P99 500: not selected


# ---- the read and the line -------------------------------------------------------------------------------------------

class _Cursor:
    def __init__(self, rows=(), fail=False):
        self.rows, self.fail, self.statements = list(rows), fail, []
        self._last = None

    def execute(self, statement, params=None):
        self.statements.append((statement, params))
        if self.fail and statement.startswith("SELECT state_id"):
            raise RuntimeError("canceling statement due to statement timeout")
        self._last = statement

    def fetchone(self):
        return {"statement_timeout": "0"} if self._last == "SHOW statement_timeout" else {"set_config": "x"}

    def fetchall(self):
        return self.rows


def _plan(state_id):
    volumes = [SimpleNamespace(checkpoint=SimpleNamespace(contract_ticker=SHORT.contract_ticker, cumulative_volume=1300))]
    return SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(session_date=SESSION, cohort_id=uuid4()),
                           rolling_state=SimpleNamespace(state_id=state_id, contract_volumes=volumes))


def test_the_read_takes_the_windows_own_state_and_the_earlier_checkpoints_in_a_savepoint():
    state = uuid4()
    rows = [{"state_id": str(uuid4()), "committed_at": CUTOFF - timedelta(seconds=900),
             "volumes": json.dumps([{"checkpoint": {"contract_ticker": SHORT.contract_ticker, "cumulative_volume": 400}}])},
            {"state_id": str(state), "committed_at": CUTOFF - timedelta(seconds=1),          # the window's own: skipped
             "volumes": [{"checkpoint": {"contract_ticker": SHORT.contract_ticker, "cumulative_volume": 1}}]}]
    cursor = _Cursor(rows)
    inputs = read_relative_inputs_cursor(cursor, _plan(state), tickers=[SHORT.contract_ticker], policy=rel.load_policy())
    assert inputs.status == "OK" and inputs.checkpoints == 2 and inputs.now_at == CUTOFF
    trailing = inputs.trailing[SHORT.contract_ticker]
    assert (trailing.state, trailing.volume) == ("OK", 900.0)
    statements = [statement for statement, _params in cursor.statements]
    assert statements[0] == "SAVEPOINT o3_relative_activity" and statements[-1] == "RELEASE SAVEPOINT o3_relative_activity"
    query = next(params for statement, params in cursor.statements if statement.startswith("SELECT state_id"))
    assert query[2] == CUTOFF - timedelta(seconds=1080) and query[3] == CUTOFF
    failed = _Cursor(fail=True)
    out = read_relative_inputs_cursor(failed, _plan(state), tickers=[SHORT.contract_ticker], policy=rel.load_policy())
    assert out.status == "READ_FAILED:RuntimeError" and out.trailing == {}
    assert ("ROLLBACK TO SAVEPOINT o3_relative_activity", None) in failed.statements


def test_the_line_hides_instrument_ids_and_stays_under_the_docker_limit(synthetic):
    rest, _state = _rest_sources({SHORT.contract_ticker: _activity_row(volume=300)})
    document = _assemble(sources=(), review=_relative_request(_inputs(), rest=rest)).relative
    seen = []
    assert emit_relative_line(document, listed=12, emit=lambda event, body: seen.append((event, body)))
    (event, body), = seen
    assert event == EVENT and "short_instrument" not in body["items"][0]
    big = {**document, "items": [dict(document["items"][0], legs="x" * 400) for _ in range(200)]}
    line = w2.render_line(EVENT, big)
    assert len(line.encode()) <= w2.LINE_BYTE_LIMIT
    assert emit_relative_line(None, listed=12) is False


def test_the_window_service_runs_the_start_check_and_logs_the_setting():
    text = (Path(__file__).resolve().parents[2] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    assert "prepare_o3_relative_activity()" in text and "log_o3_relative_activity_setting(o3_relative_activity)" in text
    lines = []
    rel.log_o3_relative_activity_setting(RecordMode.RECORD, emit=lambda event, body: lines.append((event, body)))
    assert lines[0][0] == "O3_RELATIVE_ACTIVITY_SETTING" and lines[0][1]["applied"] is False
    rel.log_o3_relative_activity_setting(RecordMode.OFF, emit=lambda event, body: lines.append((event, body)))
    assert len(lines) == 1


def test_the_judge_caches_per_source_and_never_raises_from_detected(synthetic):
    judge = RelativeJudge(_inputs(), contracts=CONTRACTS, spots={"AAPL": Decimal("100")}, decision_at=NOW)
    source = _source(day_volume=300)
    assert judge.detected(source, cutoff=CUTOFF) is True and judge.detected(source, cutoff=CUTOFF) is True
    assert judge.counts == {"PASS:BUCKET_MONEYNESS": 1}
    broken = SimpleNamespace(contract_ticker=SHORT.contract_ticker, contract_id=SHORT.contract_id, underlyer="AAPL")
    assert judge.detected(broken, cutoff=CUTOFF) is False


def test_the_relative_walk_never_reuses_a_screen_made_under_the_x3_rule(synthetic):
    """Live order: today's pass, DQ5 geometry (RECORD live, x3 screens cached per source), then this walk. The W5
    replay shared that cache across rules and lost O1-source pairs (Dec 1: 3 distinct there, 5 here, the 3 REST ones
    identical); the screen key carries the decision rule, so the relative walk judges the source itself."""
    from realtime.advanced_options_o3_geometry import O3GeometryMode
    from realtime.advanced_options_o3_producer import assemble_o3_inputs
    from test_o3_activity_policy_dec2 import BATCH, COHORT, MATRIX
    from test_o3_producer_nov13 import MARKS, QUOTES, SPOTS, VALUATION, _levels

    low = _source(day_volume=300)                                         # an O1 event source at 1.5x prior OI
    build = assemble_o3_inputs(
        contracts=CONTRACTS, quotes=QUOTES, marks=MARKS, activity_sources=(low,), spot_by_underlying=SPOTS,
        valuation_inputs=VALUATION, stock_evidence=_stock_factory(), structural_levels=_levels(), cohort_id=COHORT,
        matrix_id=MATRIX, session_date=SESSION, cutoff=CUTOFF, decision_at=NOW, session_close=NOW + timedelta(hours=4),
        batch_id=BATCH, geometry_mode=O3GeometryMode.RECORD, review=_relative_request(_inputs(1000.0)))
    assert build.records == () and build.geometry is not None
    (variant,) = build.relative["variants"]
    assert variant["totals"]["would_select"] == 1 and variant["totals"]["source_O1"] == 1
