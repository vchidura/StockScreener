"""G106 DQ6b (Nov 21 2026): signal / episode ids on Option alert outcome records (`--signal-ids`), one sample per
signal beside the setup clusters, and per-signal pairing (`pair_by_signal`). Offline; no database."""
from __future__ import annotations

import csv
import json
from dataclasses import replace

import pytest

from realtime import options_alert_execution as oae
from realtime import options_alert_outcomes as oao
from scripts import options_alert_outcomes as cli
from test_options_alert_outcomes_w1c import (
    C1,
    C2,
    POLICY,
    SESSION,
    ScriptedCursor,
    _db_tables,
    _write_inputs,
    alert,
    clock,
    leg,
    mark,
    projection,
    t,
)

FREE = oae.ExecutionPolicy(fee_per_contract=0.0)
OS_OBSERVATION = {"signal": {"signal_id": "sig-1", "market_time": "2026-11-19T18:15:00Z", "stop": "659.61"},
                  "decision": {"contract": "O:QQQ261119P00672000"}, "detector_id": "OS1"}
O1_OBSERVATION = {"episode_id": "ep-1", "base_finding": {"episode_id": "base-1"}, "detector_id": "O1"}
F0DTE_OBSERVATION = {"contract_ticker": "o:avgo261120c00335000", "window_start": "2026-11-20T14:54:19+00:00"}
O3_OBSERVATION = {"activity_episode_id": "act-3", "candidate_id": "c-3"}


# --- identity ----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("detector,observation,expected", [
    ("OS1", OS_OBSERVATION, {"kind": "OS_SIGNAL", "id": "sig-1", "at": "2026-11-19T18:15:00Z"}),
    ("OS2", OS_OBSERVATION, {"kind": "OS_SIGNAL", "id": "sig-1", "at": "2026-11-19T18:15:00Z"}),
    ("O1", O1_OBSERVATION, {"kind": "O1_ACTIVITY_EPISODE", "id": "ep-1", "at": None}),
    ("O3", O3_OBSERVATION, {"kind": "O3_ACTIVITY_EPISODE", "id": "act-3", "at": None}),
    ("F0DTE", F0DTE_OBSERVATION, {"kind": "F0DTE_WINDOW", "id": "O:AVGO261120C00335000@2026-11-20T14:54:19+00:00",
                                  "at": "2026-11-20T14:54:19+00:00"}),
    ("OS1", {}, {"kind": "UNIDENTIFIED", "id": None, "at": None}),
    ("O1", OS_OBSERVATION, {"kind": "UNIDENTIFIED", "id": None, "at": None}),  # an O1 alert has no stock signal id
    ("F0DTE", {"contract_ticker": "O:X"}, {"kind": "UNIDENTIFIED", "id": None, "at": None}),
])
def test_signal_identity_per_detector(detector, observation, expected):
    assert oao.signal_identity(detector, oao.signal_ids_from_observation(observation)) == expected
    assert expected["kind"] in oao.SIGNAL_KINDS


def test_the_sql_extracts_only_the_id_paths_beside_the_same_columns():
    base = " ".join(oao.ALERTS_SQL.split())
    ids = " ".join(oao.ALERTS_SIGNAL_IDS_SQL.split())
    assert "projection - 'observation' AS projection" in ids and "AS signal_ids" in ids
    for path in ("{observation,signal,signal_id}", "{observation,signal,market_time}", "{observation,episode_id}",
                 "{observation,activity_episode_id}", "{observation,contract_ticker}", "{observation,window_start}"):
        assert f"projection #>> '{path}'" in ids
    assert base.split(" FROM ")[1] == ids.split(" FROM ")[1]  # same rows, same order
    assert set(oao.signal_ids_from_observation({})) == {"signal_id", "signal_market_time", "episode_id",
                                                        "activity_episode_id", "contract_ticker", "window_start"}


def test_reader_with_signal_ids_uses_the_id_query_and_carries_the_identity():
    tables = _db_tables()
    tables["alerts"][0]["signal_ids"] = {"episode_id": "ep-db", "signal_id": None}
    cursor = ScriptedCursor(tables)
    alerts, _quotes, _counts = oao.read_session_from_cursor(cursor, SESSION, clock(), signal_ids=True)
    assert "AS signal_ids" in cursor.statements[0][0]
    assert alerts[0].signal == {"kind": "O1_ACTIVITY_EPISODE", "id": "ep-db", "at": None}
    plain_cursor = ScriptedCursor(_db_tables())
    plain, _q, _c = oao.read_session_from_cursor(plain_cursor, SESSION, clock())
    assert "signal_ids" not in plain_cursor.statements[0][0] and plain[0].signal is None


def test_rows_give_ids_from_the_query_column_or_the_observation_and_only_when_asked():
    proj = projection([leg(C1, mark=1.0)], detector="OS1", underlyer="QQQ")
    rows = [{"alert_id": "a-1", "event_id": "e-1", "lifecycle": "OPEN", "projection": {**proj, "observation": OS_OBSERVATION}},
            {"alert_id": "a-2", "event_id": "e-2", "lifecycle": "OPEN", "projection": proj,
             "signal_ids": json.dumps({"signal_id": "sig-2"})}]
    with_ids = oao.alerts_from_rows(rows, signal_ids=True)
    assert [a.signal["id"] for a in with_ids] == ["sig-1", "sig-2"]
    assert all(a.signal is None for a in oao.alerts_from_rows(rows))
    book = oao.QuoteBook([mark(C1, t("15:00:00"), 0.9, 1.1)])
    plain = oao.outcome_record(oao.alerts_from_rows(rows)[0], book, clock(), POLICY)
    labelled = oao.outcome_record(with_ids[0], book, clock(), POLICY)
    assert "signal" not in plain and labelled["signal"]["id"] == "sig-1"
    assert {k: v for k, v in labelled.items() if k != "signal"} == plain


# --- per-signal reporting beside the clusters ------------------------------------------------------------------------------

def _records(items, quotes):
    book = oao.QuoteBook(quotes)
    records = oao.compute_outcomes(items, book, clock(), POLICY)
    return oae.add_execution(records, items, book, clock(), POLICY, FREE)


def _signal(item, signal_id, kind="O1_ACTIVITY_EPISODE"):
    return replace(item, signal={"kind": kind, "id": signal_id, "at": None})


QUOTES = [mark(C1, t("15:00:00"), 1.9, 2.1), mark(C1, t("15:20:00"), 2.1, 2.3), mark(C1, t("20:58:00"), 2.4, 2.6)]


def test_one_cluster_two_signals_one_sample_each_and_the_cluster_kept():
    first = _signal(alert([leg(C1, mark=2.0)], trig="15:00:00", alert_id="a-1"), "ep-A")
    repeat = _signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-2"), "ep-A")  # the same episode again
    other = _signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-3"), "ep-B")  # a new episode, same setup
    summary = oae.execution_summary(_records([first, repeat, other], QUOTES), POLICY)
    (setup,) = summary["setups"]
    assert setup["alerts"] == 3 and setup["signals"] == 2 and setup["unidentified_alerts"] == 0
    o1 = summary["by_detector_signals"]["O1"]
    assert (o1["signals"], o1["alerts"], o1["setups"], o1["unidentified_alerts"]) == (2, 3, 1, 0)
    by_id = {row["signal_id"]: row for row in summary["signals"]}
    assert by_id["ep-A"]["alerts"] == 2 and by_id["ep-B"]["alerts"] == 1
    assert by_id["ep-A"]["first_alert_return_on_risk_pct"]["close"] == pytest.approx((240 - 210) / 210 * 100, abs=1e-3)
    assert by_id["ep-B"]["first_alert_return_on_risk_pct"]["close"] == pytest.approx((240 - 230) / 230 * 100, abs=1e-3)
    assert summary["by_detector_setups"]["O1"]["setups"] == 1  # the cluster reporting is unchanged beside it
    text = oae.render_execution_markdown(_records([first, repeat, other], QUOTES), POLICY, FREE)
    assert "### By detector: one sample per signal (signal / episode id)" in text
    assert "### By detector: one sample per setup" in text


def test_without_signal_ids_the_summary_is_exactly_the_dq6_one():
    items = [alert([leg(C1, mark=2.0)], trig="15:00:00", alert_id="a-1"),
             alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-2")]
    summary = oae.execution_summary(_records(items, QUOTES), POLICY)
    assert "by_detector_signals" not in summary and "signals" not in summary
    assert all("signals" not in row for row in summary["setups"])
    assert "one sample per signal" not in oae.render_execution_markdown(_records(items, QUOTES), POLICY, FREE)


def test_unidentified_alerts_are_counted_never_merged():
    known = _signal(alert([leg(C1, mark=2.0)], trig="15:00:00", alert_id="a-1"), "ep-A")
    unknown = replace(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-2"),
                      signal={"kind": "UNIDENTIFIED", "id": None, "at": None})
    summary = oae.execution_summary(_records([known, unknown], QUOTES), POLICY)
    o1 = summary["by_detector_signals"]["O1"]
    assert (o1["signals"], o1["alerts"], o1["unidentified_alerts"]) == (1, 1, 1)
    assert summary["setups"][0]["signals"] == 1 and summary["setups"][0]["unidentified_alerts"] == 1


def test_pair_by_signal_pairs_first_alerts_and_counts_the_rest():
    arm_a = _records([_signal(alert([leg(C1, mark=2.0)], trig="15:00:00", alert_id="a-1"), "s-1", "OS_SIGNAL"),
                      _signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-2"), "s-1", "OS_SIGNAL"),
                      _signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="a-3"), "s-2", "OS_SIGNAL")],
                     QUOTES)
    arm_b = _records([_signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="b-1"), "s-1", "OS_SIGNAL"),
                      _signal(alert([leg(C1, mark=2.2)], trig="15:20:00", alert_id="b-3"), "s-3", "OS_SIGNAL")],
                     QUOTES)
    paired = oae.pair_by_signal(arm_a, arm_b, point="close")
    assert (paired["pairs"], paired["a_only"], paired["b_only"]) == (1, 1, 1)
    (row,) = paired["rows"]
    assert row["signal_id"] == "s-1"
    assert row["a"] == pytest.approx((240 - 210) / 210 * 100, abs=1e-3)  # arm a's FIRST alert of s-1 (15:00)
    assert row["b"] == pytest.approx((240 - 230) / 230 * 100, abs=1e-3)
    assert row["b_minus_a"] == pytest.approx(row["b"] - row["a"], abs=1e-3)
    assert paired["b_minus_a"]["n"] == 1


# --- the CLI -------------------------------------------------------------------------------------------------------------

def _with_observations(path):
    rows = list(csv.DictReader(path.open(encoding="utf-8")))
    observations = {"O1": O1_OBSERVATION, "OS1": OS_OBSERVATION, "O3": O3_OBSERVATION}
    for row in rows:
        proj = json.loads(row["proj"])
        proj["observation"] = {**observations[row["detector_id"]],
                               **({"episode_id": f"ep-{row['alert_id']}"} if row["detector_id"] == "O1" else {})}
        row["proj"] = json.dumps(proj)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def test_cli_signal_ids_add_only_the_signal_block_and_the_per_signal_summary(tmp_path):
    paths = _write_inputs(tmp_path)
    _with_observations(paths["alerts"])
    base = ["--session-date", "2026-11-19", "--alerts-file", str(paths["alerts"]), "--marks-file", str(paths["marks"]),
            "--no-calendar", "--execution"]
    plain, labelled = tmp_path / "plain", tmp_path / "labelled"
    assert cli.main([*base, "--out-dir", str(plain)]) == 0
    assert cli.main([*base, "--out-dir", str(labelled), "--signal-ids"]) == 0
    read = lambda d: [json.loads(line) for line in (d / "outcomes.jsonl").read_text(encoding="utf-8").splitlines()]  # noqa: E731
    plain_records, labelled_records = read(plain), read(labelled)
    assert all("signal" not in r for r in plain_records)
    assert [{k: v for k, v in r.items() if k != "signal"} for r in labelled_records] == plain_records
    assert {r["alert_id"]: r["signal"]["id"] for r in labelled_records} == {"a-1": "ep-a-1", "a-2": "ep-a-2",
                                                                          "a-3": "sig-1"}
    summary = json.loads((labelled / "summary.json").read_text(encoding="utf-8"))
    assert summary["execution"]["by_detector_signals"]["O1"]["signals"] == 2
    assert summary["signal_ids"] == {"alerts": 3, "identified": 3}
    plain_summary = json.loads((plain / "summary.json").read_text(encoding="utf-8"))
    assert "signal_ids" not in plain_summary and "by_detector_signals" not in plain_summary["execution"]
