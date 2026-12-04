"""r207 small [3] (Dec 4 2026): the O1 lane funnel's `published` stage from stored rows, read-only, after the fact.

The window's O1 LANE_FUNNEL_RECORD line leaves `published` uncounted (O1_SESSION_ALERTS_NOT_READ): it is built before the
window stores its rows and before G106 SP7 (REALTIME_V3_O1_ACTIVITY_OBSERVATION=ON) turns every SELECTED O1 event into an
OBSERVATION without a package. These tests drive the stored-row reader with a fake cursor (SELECT only), the fill of a
line's stage, the log reader and the report script's assembly. Dec 1 / Dec 2 copies (read-only, notes small.md): every
O1 line matched its stored window; assessed == stored O1 rows and the count after the ON gates == stored DETECTED in
77/77 and 71/71 windows; Dec 1's 5 windows with an alert published 0 (47 detections stored as observations)."""
from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pytest

from realtime import advanced_options_lane_funnel as funnel
from realtime.advanced_options_lane_funnel import REJECTED, UNAVAILABLE, _stage, lane_document
from realtime.advanced_options_lane_funnel_published import (
    NOT_READ_MARKER,
    O1_ALERT_NOT_STORED,
    O1_STORED_AS_OBSERVATION,
    O1PublishedWindow,
    alert_key,
    fill_o1_published_stage,
    load_o1_published_cursor,
    o1_funnel_documents_from_log,
    window_for,
)
from scripts import report_options_lane_funnel_published as script

UTC = timezone.utc
SESSION = date(2026, 12, 1)
W1 = datetime(2026, 12, 1, 16, 38, 55, 276057, tzinfo=UTC)
W2 = datetime(2026, 12, 1, 16, 43, 14, 111528, tzinfo=UTC)


class _Cursor:
    """Answers the reader's four SELECTs by their first table; logs every statement (all must be SELECT)."""

    def __init__(self, datasets, statuses, legs, session_alerts=0):
        self.answers = {"rt.detector_datasets": datasets, "status": statuses, "legs": legs,
                        "rt.alert_current": [{"alerts": session_alerts}]}
        self.statements = []
        self._rows = []

    def execute(self, statement, parameters=None):
        self.statements.append((statement, parameters))
        if "FROM rt.alert_current" in statement:
            self._rows = self.answers["rt.alert_current"]
        elif "JOIN LATERAL" in statement:
            self._rows = self.answers["legs"]
        elif "FROM rt.detector_evaluations" in statement:
            self._rows = self.answers["status"]
        else:
            self._rows = self.answers["rt.detector_datasets"]

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


def _fixture_cursor():
    datasets = [
        {"dataset_id": "d1", "cohort_id": "c", "started_at": W1},
        {"dataset_id": "d2", "cohort_id": "c", "started_at": W2},
        {"dataset_id": "d3", "cohort_id": "c", "started_at": datetime(2026, 12, 1, 16, 50, tzinfo=UTC)},
    ]
    statuses = [
        {"dataset_id": "d1", "selection_status": "NOT_SELECTED", "disposition": "NOT_DETECTED", "rows": 300},
        {"dataset_id": "d1", "selection_status": "SELECTED", "disposition": "DETECTED", "rows": 3},
        {"dataset_id": "d2", "selection_status": "NOT_SELECTED", "disposition": "NOT_DETECTED", "rows": 280},
        {"dataset_id": "d2", "selection_status": "SELECTED", "disposition": "DETECTED", "rows": 1},
        {"dataset_id": "d2", "selection_status": "OBSERVATION", "disposition": "DETECTED", "rows": 2},
        {"dataset_id": "d3", "selection_status": "OBSERVATION", "disposition": "DETECTED", "rows": 4},
    ]
    legs = [
        # d1: a single and a debit vertical on one contract (two variants) and a second single on the same contract
        {"dataset_id": "d1", "event_id": "e1", "candidate_id": "p1", "leg_index": 0, "contract_ticker": "O:SPY1C600"},
        {"dataset_id": "d1", "event_id": "e2", "candidate_id": "p2", "leg_index": 0, "contract_ticker": "O:SPY1C600"},
        {"dataset_id": "d1", "event_id": "e2", "candidate_id": "p2", "leg_index": 1, "contract_ticker": "O:SPY1C605"},
        {"dataset_id": "d1", "event_id": "e3", "candidate_id": "p3", "leg_index": 0, "contract_ticker": "O:SPY1C600"},
        # d2: the same single again (published in the window, not new in the session)
        {"dataset_id": "d2", "event_id": "e4", "candidate_id": "p4", "leg_index": 0, "contract_ticker": "O:SPY1C600"},
    ]
    return _Cursor(datasets, statuses, legs, session_alerts=2)


def test_the_reader_counts_published_alerts_with_the_funnels_grouping():
    cursor = _fixture_cursor()
    windows, totals = load_o1_published_cursor(cursor, session_date=SESSION)
    assert all(statement.lstrip().upper().startswith("SELECT") for statement, _ in cursor.statements)
    assert len(cursor.statements) == 4
    first = windows[W1.isoformat()]
    assert (first.stored_rows, first.detected, first.selected_events, first.selected_with_package) == (303, 3, 3, 3)
    assert first.alert_keys == (("O:SPY1C600", ""), ("O:SPY1C600", "O1_DEBIT_VERTICAL:O:SPY1C605"))
    assert (first.published_alerts, first.new_alerts, first.observations_detected) == (2, 2, 0)
    second = windows[W2.isoformat()]
    assert (second.published_alerts, second.new_alerts, second.observations_detected) == (1, 0, 2)
    third = windows["2026-12-01T16:50:00+00:00"]
    assert (third.stored_rows, third.published_alerts, third.observations_detected) == (4, 0, 4)
    assert totals == {
        "windows": 3, "stored_o1_rows": 590, "detected": 10, "selected_events": 4, "selected_with_package": 4,
        "observations_detected": 6, "published_alerts": 3, "published_session_alerts": 2, "session_alert_list_o1": 2,
    }
    assert cursor.statements[0][1] == (SESSION,) and cursor.statements[3][1] == ("2026-12-01",)


def test_no_window_no_further_read():
    cursor = _Cursor([], [], [])
    windows, totals = load_o1_published_cursor(cursor, session_date=SESSION)
    assert windows == {} and totals["windows"] == 0 and len(cursor.statements) == 1


def test_the_sql_leaves_f0dte_out_and_reads_the_first_package_per_event():
    cursor = _fixture_cursor()
    load_o1_published_cursor(cursor, session_date=SESSION)
    status_sql, legs_sql = cursor.statements[1][0], cursor.statements[2][0]
    assert "f0dte-evaluation-v1" in status_sql and "f0dte-evaluation-v1" in legs_sql
    assert "detector_id='O1'" in status_sql and "selection_status='SELECTED'" in legs_sql
    assert "ORDER BY candidate.created_at,candidate.candidate_id LIMIT 1" in legs_sql


def test_alert_key_matches_the_window_funnel():
    leg = lambda ticker: type("Leg", (), {"contract_ticker": ticker})()  # noqa: E731
    single = type("Package", (), {"legs": (leg("O:A"),)})()
    vertical = type("Package", (), {"legs": (leg("O:A"), leg("O:B"))})()
    assert funnel._alert_key(single) == alert_key(["O:A"])
    assert funnel._alert_key(vertical) == alert_key(["O:A", "O:B"])


def _o1_line(alerts: int, cutoff=W1):
    """An O1 line as the window builds it: alerts after selection, `published` uncounted."""
    stages = [
        _stage("events", "event", 300),
        _stage("assessed", "event", 300),
        _stage("ratio_qualified", "event", 3, dropped={(REJECTED, "PARTICIPATION_BELOW_BASELINE"): 297}),
        _stage("packaged", "event", 3),
        _stage("selected", "event", 3),
        _stage("alerts", "alert", alerts),
        _stage("published", "alert", None, detail={"alerts_after_episode_rule": alerts,
                                                   "stored_alerts": NOT_READ_MARKER}),
    ]
    return json.loads(json.dumps(lane_document("O1", cutoff, stages), default=str))


def _window(published, observations, cutoff=W1):
    return O1PublishedWindow(cutoff=cutoff.isoformat(), dataset_id="d1", stored_rows=300, detected=3,
                             selected_events=0, selected_with_package=0, observations_detected=observations,
                             published_alerts=published, new_alerts=published)


def test_the_window_line_today_leaves_published_uncounted():
    line = _o1_line(2)
    assert line["outcome"] == {"result": "UNAVAILABLE", "stage": "published", "class": UNAVAILABLE}


def test_fill_activity_observation_case():
    line = _o1_line(2)
    filled = fill_o1_published_stage(line, _window(0, 3))
    published = filled["stages"][-1]
    assert published["count"] == 0 and published["applied"] is True
    assert published["dropped"] == {REJECTED: {O1_STORED_AS_OBSERVATION: 2}}
    assert "stored_alerts" not in published["detail"] and published["detail"]["observations_detected"] == 3
    assert published["detail"]["alerts_after_episode_rule"] == 2
    assert filled["outcome"] == {"result": "STOPPED", "stage": "published", "class": REJECTED}
    assert "unbalanced" not in filled and filled["published_source"] == "stored_rows_v1"
    assert line["stages"][-1]["count"] is None  # the input is not changed


def test_fill_all_published():
    filled = fill_o1_published_stage(_o1_line(2), _window(2, 0))
    assert filled["stages"][-1]["count"] == 2 and "dropped" not in filled["stages"][-1]
    assert filled["outcome"] == {"result": "PASSED", "stage": "published", "count": 2}


def test_fill_unexplained_gap_is_unavailable():
    filled = fill_o1_published_stage(_o1_line(3), _window(1, 0))
    assert filled["stages"][-1]["dropped"] == {UNAVAILABLE: {O1_ALERT_NOT_STORED: 2}}
    assert filled["outcome"]["result"] == "PASSED" and filled["outcome"]["count"] == 1


def test_fill_more_published_than_alerts_is_flagged_unbalanced():
    filled = fill_o1_published_stage(_o1_line(1), _window(2, 0))
    assert filled["unbalanced"] == ["published"]


@pytest.mark.parametrize("case", ["other_lane", "no_window", "already_counted", "blocked"])
def test_fill_leaves_other_documents_unchanged(case):
    line = _o1_line(2)
    window = _window(0, 1)
    if case == "other_lane":
        line["lane"] = "O3"
    elif case == "no_window":
        window = None
    elif case == "already_counted":
        line["stages"][-1]["count"] = 5
    else:
        line = json.loads(json.dumps(lane_document("O1", W1, [], lane_state="BLOCKED")))
    assert fill_o1_published_stage(line, window) == line


def test_log_reader_and_window_match():
    o1 = json.dumps(_o1_line(1), separators=(",", ":"))
    other = json.dumps({**_o1_line(1), "lane": "O3"}, separators=(",", ":"))
    next_day = json.dumps(_o1_line(1, datetime(2026, 12, 2, 15, 9, 5, tzinfo=UTC)), separators=(",", ":"))
    lines = [
        f"2026-12-01T16:39:20.1Z LANE_FUNNEL_RECORD {o1}\n",
        f"2026-12-01T16:39:20.2Z LANE_FUNNEL_RECORD {other}\n",
        "2026-12-01T16:39:20.3Z LANE_FUNNEL_RECORD {broken\n",
        "unrelated line\n",
        f"LANE_FUNNEL_RECORD {next_day}\n",
    ]
    documents = o1_funnel_documents_from_log(lines, session_date=SESSION)
    assert len(documents) == 1 and documents[0]["cutoff"] == W1.isoformat()
    assert len(o1_funnel_documents_from_log(lines)) == 2
    windows = {W1.isoformat(): _window(0, 1)}
    assert window_for(documents[0], windows) is windows[W1.isoformat()]
    assert window_for({"cutoff": "2026-12-01T11:38:55.276057-05:00"}, windows) is windows[W1.isoformat()]
    assert window_for({"cutoff": None}, windows) is None and window_for({"cutoff": "junk"}, windows) is None


def test_report_assembly():
    windows, totals = load_o1_published_cursor(_fixture_cursor(), session_date=SESSION)
    documents = [_o1_line(2, W1), _o1_line(1, W2), _o1_line(0, datetime(2026, 12, 1, 17, tzinfo=UTC))]
    report, filled = script.build_report(windows, totals, documents, session_date=SESSION)
    assert report["read_only"] is True and report["session_date"] == "2026-12-01"
    assert report["funnel"]["o1_lines"] == 3 and report["funnel"]["matched"] == 2
    assert report["funnel"]["no_stored_window"] == 1
    assert report["funnel"]["funnel_alerts_sum"] == 3 and report["funnel"]["published_alerts_sum"] == 3
    assert [row["cutoff"] for row in report["windows"]] == sorted(windows)
    assert filled[2]["stages"][-1]["count"] is None  # no stored window: unchanged


def test_script_arguments(tmp_path):
    dsn = tmp_path / "dsn"
    dsn.write_text("unused")
    args = script.parse_args(["--session-date", "2026-12-01", "--dsn-file", str(dsn), "--out", str(tmp_path / "r.json")])
    assert args.session_date == SESSION and args.role_prefix == "stocks_realtime_v2"
    (tmp_path / "exists.json").write_text("{}")
    with pytest.raises(SystemExit):
        script.parse_args(["--session-date", "2026-12-01", "--dsn-file", str(dsn), "--out", str(tmp_path / "exists.json")])
    with pytest.raises(SystemExit):
        script.parse_args(["--session-date", "2026-12-01", "--dsn-file", str(dsn), "--out", str(tmp_path / "x.json"),
                           "--filled-lines", str(tmp_path / "f.log")])
