"""G106 DQ6 (Nov 21 2026): executable outcome labels beside the AO1 / W1-C model-mark series
(realtime/options_alert_execution.py and `scripts/options_alert_outcomes.py --execution`). No database."""
from __future__ import annotations

import json
from dataclasses import replace

import pytest

from realtime import options_alert_execution as oae
from realtime import options_alert_outcomes as oao
from scripts import options_alert_outcomes as cli
from test_options_alert_outcomes_w1c import C1, C2, POLICY, _write_inputs, alert, chain, clock, leg, mark, t

FREE = oae.ExecutionPolicy(fee_per_contract=0.0)
DEFAULT = oae.ExecutionPolicy()


def _run(item, quotes, policy=DEFAULT, outcome_policy=POLICY):
    book = oao.QuoteBook(quotes)
    record = oao.outcome_record(item, book, clock(), outcome_policy)
    (with_block,) = oae.add_execution([record], [item], book, clock(), outcome_policy, policy)
    return record, with_block


def test_policy_identity_and_validation():
    assert DEFAULT.fee_per_contract == 0.65 and DEFAULT.slippage_spread_fraction == 0.0
    assert DEFAULT.identity()["version"] == "options-alert-execution-v1"
    assert DEFAULT.sha256 != oae.ExecutionPolicy(fee_per_contract=0.5).sha256
    for bad in ({"fee_per_contract": -0.01}, {"slippage_spread_fraction": -0.1}, {"slippage_spread_fraction": 1.5}):
        with pytest.raises(ValueError):
            oae.ExecutionPolicy(**bad)


def test_long_call_ask_in_bid_out_with_fees_and_the_model_series_unchanged():
    item = alert([leg(C1, mark=2.0)], trig="15:00:00")
    quotes = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("15:15:00"), 2.4, 2.6), mark(C1, t("20:58:00"), 2.4, 2.6)]
    record, out = _run(item, quotes)
    assert {k: v for k, v in out.items() if k != "execution"} == record  # AO1 fields untouched
    assert record["close"]["return_mid_pct"] == pytest.approx(25.0)  # model: (2.5 - 2.0) / 2.0
    block = out["execution"]
    entry = block["entry"]
    assert entry["status"] == "OK" and entry["cash"] == pytest.approx(-210.0) and entry["fees"] == pytest.approx(0.65)
    assert entry["debit"] == pytest.approx(210.0) and entry["vs_model_entry_dollars"] == pytest.approx(10.0)
    assert entry["lag_s"] == 0 and entry["quote_age_s"] == 0
    assert block["capital_at_risk"] == pytest.approx(211.3) and block["capital_basis"] == "LONG_OPTION"
    close = block["points"]["close"]
    assert close["exit_cash"] == pytest.approx(240.0) and close["fees"] == pytest.approx(1.3)
    assert close["pnl_dollars"] == pytest.approx(28.7)
    assert close["return_on_risk_pct"] == pytest.approx(28.7 / 211.3 * 100, abs=1e-3)
    assert close["return_on_debit_pct"] == pytest.approx(28.7 / 210 * 100, abs=1e-3)
    assert block["points"]["+15"]["pnl_dollars"] == pytest.approx(28.7)


def test_slippage_moves_both_fills_against_the_trade():
    item = alert([leg(C1, mark=2.0)])
    quotes = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("20:58:00"), 2.4, 2.6)]
    _, out = _run(item, quotes, oae.ExecutionPolicy(fee_per_contract=0.0, slippage_spread_fraction=0.5))
    block = out["execution"]
    assert block["entry"]["cash"] == pytest.approx(-220.0)  # ask 2.1 + 0.5 x 0.2
    assert block["points"]["close"]["exit_cash"] == pytest.approx(230.0)  # bid 2.4 - 0.5 x 0.2
    assert block["points"]["close"]["pnl_dollars"] == pytest.approx(10.0)
    # A bid can never go below zero by slippage.
    _, out = _run(item, [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("20:58:00"), 0.0, 0.4)],
                  oae.ExecutionPolicy(fee_per_contract=0.0, slippage_spread_fraction=1.0))
    assert out["execution"]["points"]["close"]["exit_cash"] == 0.0


def test_debit_vertical_capital_is_the_debit_plus_round_trip_fees():
    item = alert([leg(C1, "BUY", mark=2.9), leg(C2, "SELL", mark=1.9)])
    quotes = [mark(C1, t("15:00:00"), 2.8, 3.0), mark(C2, t("15:00:00"), 1.8, 2.0),
              mark(C1, t("20:58:00"), 3.6, 3.8), mark(C2, t("20:58:00"), 2.2, 2.4)]
    _, out = _run(item, quotes)
    block = out["execution"]
    assert block["entry"]["cash"] == pytest.approx(-120.0)  # -300 + 180
    assert block["capital_basis"] == "DEBIT_MAX_LOSS" and block["capital_at_risk"] == pytest.approx(122.6)
    close = block["points"]["close"]
    assert close["exit_cash"] == pytest.approx(360.0 - 240.0)  # sell C1 at bid 3.6, buy C2 back at ask 2.4
    assert close["pnl_dollars"] == pytest.approx(120.0 - 120.0 - 2.6)
    assert close["return_on_risk_pct"] == pytest.approx(-2.6 / 122.6 * 100, abs=1e-3)


def test_credit_vertical_returns_on_the_maximum_loss_not_on_the_premium():
    item = alert([leg(C1, "SELL", mark=2.9), leg(C2, "BUY", mark=1.9)], direction=-1)
    quotes = [mark(C1, t("15:00:00"), 2.9, 3.1), mark(C2, t("15:00:00"), 1.8, 2.0),
              mark(C1, t("20:58:00"), 1.0, 1.2), mark(C2, t("20:58:00"), 0.3, 0.5)]
    record, out = _run(item, quotes)
    block = out["execution"]
    assert record["economics"] == "CREDIT" and block["entry"]["cash"] == pytest.approx(90.0)  # +290 - 200
    assert block["entry"]["debit"] is None
    assert block["capital_basis"] == "CREDIT_MAX_LOSS"
    assert block["capital_at_risk"] == pytest.approx(250.0 - 90.0 + 2.6)  # width 2.5 x 100 - credit + fees
    close = block["points"]["close"]
    assert close["exit_cash"] == pytest.approx(-120.0 + 30.0)  # buy C1 back at 1.2, sell C2 at 0.3
    assert close["pnl_dollars"] == pytest.approx(90.0 - 90.0 - 2.6)
    assert close["return_on_debit_pct"] is None
    assert close["return_on_risk_pct"] == pytest.approx(-2.6 / 162.6 * 100, abs=1e-3)


def test_unbounded_and_multi_expiry_packages_have_no_capital_but_keep_dollars():
    short_call = alert([leg(C1, "SELL", mark=2.0)], direction=-1)
    quotes = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("20:58:00"), 1.0, 1.2)]
    _, out = _run(short_call, quotes, FREE)
    block = out["execution"]
    assert block["capital_at_risk"] is None and block["capital_basis"] == oae.UNBOUNDED
    assert block["points"]["close"]["pnl_dollars"] == pytest.approx(190.0 - 120.0)
    assert block["points"]["close"]["return_on_risk_pct"] is None
    later = "O:NVDA261127C00160000"
    calendar = alert([leg(C1, "SELL", mark=2.0), leg(later, "BUY", mark=3.0)])
    quotes = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(later, t("15:00:00"), 2.9, 3.1),
              mark(C1, t("20:58:00"), 1.9, 2.1), mark(later, t("20:58:00"), 2.9, 3.1)]
    _, out = _run(calendar, quotes, FREE)
    assert out["execution"]["capital_basis"] == oae.MULTI_EXPIRY and out["execution"]["capital_at_risk"] is None


def test_no_executable_entry_leaves_every_point_missing_and_the_model_series_as_it_was():
    item = alert([leg(C1, mark=2.0)], trig="15:00:00")
    quotes = [mark(C1, t("15:30:00"), 2.4, 2.6), mark(C1, t("20:58:00"), 2.4, 2.6)]  # nothing within 300 s of t0
    record, out = _run(item, quotes)
    block = out["execution"]
    assert block["entry"]["status"] == "MISSING" and block["entry"]["reason"] in (oao.NO_QUOTE, oao.STALE)
    assert block["capital_at_risk"] is None
    assert all(point["status"] == "MISSING" and point["reason"] == oae.NO_EXECUTABLE_ENTRY
               for point in block["points"].values())
    assert record["close"]["status"] == "OK"  # the model series still values the close from the mark


def test_a_missing_ao1_point_stays_missing_with_its_reason():
    item = alert([leg(C1, mark=2.0)], trig="20:30:00")
    quotes = [mark(C1, t("20:30:00"), 1.9, 2.1), mark(C1, t("20:45:00"), 2.0, 2.2), mark(C1, t("20:58:00"), 2.0, 2.2)]
    record, out = _run(item, quotes)
    assert record["horizons"]["+60"]["reason"] == oao.AFTER_CLOSE
    sixty = out["execution"]["points"]["+60"]
    assert sixty["status"] == "MISSING" and sixty["reason"] == oao.AFTER_CLOSE and sixty["pnl_dollars"] is None
    assert out["execution"]["points"]["+15"]["status"] == "OK"


def test_chain_quotes_report_their_nbbo_age_and_distance_from_target():
    item = alert([leg(C1, mark=2.0)], trig="15:00:00")
    quotes = [chain(C1, t("15:00:30"), 1.9, 2.1, quote_age_s=40), chain(C1, t("15:16:00"), 2.4, 2.6, quote_age_s=25),
              chain(C1, t("20:56:00"), 2.4, 2.6, quote_age_s=5)]
    _, out = _run(item, quotes)
    block = out["execution"]
    assert block["entry"]["source"] == oao.SOURCE_CHAIN and block["entry"]["lag_s"] == 30
    assert block["entry"]["quote_age_s"] == 40
    assert block["points"]["+15"]["quote_age_s"] == 25 and block["points"]["+15"]["distance_from_target_s"] == 60
    assert block["points"]["close"]["distance_from_target_s"] == 240


def test_setups_count_once_and_coverage_counts_every_alert():
    first = alert([leg(C1, mark=2.0)], trig="15:00:00", alert_id="a-1")
    repeat = alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-2")  # the same setup (O1 NVDA bullish)
    other = alert([leg(C2, mark=1.0)], trig="15:00:00", alert_id="a-3", underlyer="AMD")
    quotes = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("15:20:00"), 2.1, 2.3), mark(C1, t("20:58:00"), 2.4, 2.6),
              mark(C2, t("15:00:00"), 0.9, 1.1)]
    book = oao.QuoteBook(quotes)
    records = oao.compute_outcomes([first, repeat, other], book, clock(), POLICY)
    records = oae.add_execution(records, [first, repeat, other], book, clock(), POLICY, FREE)
    summary = oae.execution_summary(records, POLICY)
    assert summary["entry"]["valued"] == 3 and summary["coverage"]["close"]["valued"] == 2
    assert sum(summary["coverage"]["close"]["missing"].values()) == 1  # AMD has no close quote: it stays missing
    o1 = summary["by_detector_setups"]["O1"]
    assert o1["setups"] == 2 and o1["alerts"] == 3
    nvda = next(s for s in summary["setups"] if s["underlyer"] == "NVDA")
    assert nvda["alerts"] == 2
    assert nvda["first_alert_return_on_risk_pct"]["close"] == pytest.approx((240 - 210) / 210 * 100, abs=1e-3)
    assert nvda["mean_return_on_risk_pct"]["close"] == pytest.approx(
        ((240 - 210) / 210 * 100 + (240 - 230) / 230 * 100) / 2, abs=1e-3)
    text = oae.render_execution_markdown(records, POLICY, FREE)
    for heading in ("## Execution labels (DQ6", "### Coverage and quote quality per outcome",
                    "### By detector: model mark vs executable, per alert", "### By detector: one sample per setup"):
        assert heading in text


def test_cli_without_execution_writes_exactly_what_it_did_and_with_it_adds_the_labels(tmp_path):
    paths = _write_inputs(tmp_path)
    base = ["--session-date", "2026-11-19", "--alerts-file", str(paths["alerts"]), "--marks-file", str(paths["marks"]),
            "--no-calendar"]
    plain, labelled = tmp_path / "plain", tmp_path / "labelled"
    assert cli.main([*base, "--out-dir", str(plain)]) == 0
    assert cli.main([*base, "--out-dir", str(labelled), "--execution", "--fee-per-contract", "0.5",
                     "--slippage-spread-fraction", "0.25"]) == 0
    plain_records = [json.loads(line) for line in (plain / "outcomes.jsonl").read_text(encoding="utf-8").splitlines()]
    labelled_records = [json.loads(line) for line in
                        (labelled / "outcomes.jsonl").read_text(encoding="utf-8").splitlines()]
    assert all("execution" not in r for r in plain_records)
    assert [{k: v for k, v in r.items() if k != "execution"} for r in labelled_records] == plain_records
    assert all(r["execution"]["fee_per_contract"] == 0.5 and r["execution"]["slippage_spread_fraction"] == 0.25
               for r in labelled_records)
    plain_summary = json.loads((plain / "summary.json").read_text(encoding="utf-8"))
    labelled_summary = json.loads((labelled / "summary.json").read_text(encoding="utf-8"))
    assert "execution" not in plain_summary and "execution_policy" not in plain_summary
    assert labelled_summary["execution"]["policy"] == "options-alert-execution-v1"
    assert labelled_summary["execution_policy_sha256"] == oae.ExecutionPolicy(0.5, 0.25).sha256
    assert "## Execution labels (DQ6" not in (plain / "summary.md").read_text(encoding="utf-8")
    assert "## Execution labels (DQ6" in (labelled / "summary.md").read_text(encoding="utf-8")
    run = json.loads((plain / "run.json").read_text(encoding="utf-8"))
    assert "execution_policy" not in run
    # Without --execution the markdown is the AO1 one, byte for byte, apart from its generation stamp.
    strip = lambda text: "\n".join(line for line in text.splitlines() if not line.startswith("Generated "))  # noqa: E731
    assert strip((plain / "summary.md").read_text(encoding="utf-8")) == strip(
        (labelled / "summary.md").read_text(encoding="utf-8").split("\n## Execution labels (DQ6")[0].rstrip("\n"))


def test_alert_replace_keeps_t0_basis_alignment():
    item = alert([leg(C1, mark=2.0)], trig="15:00:00", mdt="15:01:00")
    quotes = [mark(C1, t("15:00:00"), 1.8, 2.0), mark(C1, t("15:01:00"), 1.9, 2.1), mark(C1, t("20:58:00"), 2.4, 2.6)]
    trigger = replace(POLICY, t0_basis=oao.T0_TRIGGER)
    _, out = _run(item, quotes, FREE, trigger)
    assert out["execution"]["entry"]["at"] == t("15:00:00").isoformat()
    _, out = _run(item, quotes, FREE)
    assert out["execution"]["entry"]["at"] == t("15:01:00").isoformat()
