"""r207 small [3] (Dec 4 2026): the O1 lane funnel's last stage, `published`, from stored rows (read-only, after the
fact).

The window's O1 LANE_FUNNEL_RECORD line (`advanced_options_lane_funnel.o1_funnel_document`) ends with
`published: count None, detail.stored_alerts O1_SESSION_ALERTS_NOT_READ`: the line is built in the window from what the
window computed, with no database read (the funnel's contract), before the window stores its rows and before the steps
that still change O1's evaluations (the direction gate, G106 SP7 `REALTIME_V3_O1_ACTIVITY_OBSERVATION`: ON makes every
SELECTED O1 event an OBSERVATION without a package). So the line's `alerts` stage is what the window selected, not what
it published.

This module reads what each Options window of a session stored - its dataset (`rt.detector_datasets`, started_at = the
window cutoff = the line's `cutoff`), its O1 evaluations (`rt.detector_evaluations`, detector O1, F0DTE rows left out as
in the funnel) and the packages of its SELECTED O1 events (`rt.option_packages` + legs, the first package per event
as the Alerts page history reads it) - and counts the published O1 alerts with the funnel's own grouping (one alert per
first-leg contract and package variant). `fill_o1_published_stage` puts that count into a window's O1 line: the stage
is then applied, and what the `alerts` stage had but nothing published is `dropped` as REJECTED
O1_STORED_AS_OBSERVATION (the window stored detected O1 events as observations: SP7 ON or a direction gate ON) or
UNAVAILABLE O1_ALERT_NOT_STORED (no stored row explains it).

Read-only: SELECT statements only, in the caller's (read-only) transaction; nothing here writes, and the window is not
changed (its line stays as it is; this is an end-of-day / report tool: scripts/report_options_lane_funnel_published.py).
"""
from __future__ import annotations

import copy
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from .advanced_options_lane_funnel import (
    LANE_FUNNEL_RECORD_EVENT,
    REJECTED,
    UNAVAILABLE,
    _stage,
    funnel_outcome,
    unbalanced_stages,
)

PUBLISHED_SOURCE = "stored_rows_v1"
F0DTE_CONTRACT = "f0dte-evaluation-v1"
O1_STORED_AS_OBSERVATION = "O1_STORED_AS_OBSERVATION"
O1_ALERT_NOT_STORED = "O1_ALERT_NOT_STORED"
NOT_READ_MARKER = "O1_SESSION_ALERTS_NOT_READ"

_DATASETS_SQL = (
    "SELECT dataset_id::text AS dataset_id,cohort_id::text AS cohort_id,started_at "
    "FROM rt.detector_datasets WHERE provider_tier='MASSIVE_ADVANCED' AND session_date=%s "
    "ORDER BY started_at,dataset_id"
)
_O1_STATUS_SQL = (
    "SELECT dataset_id::text AS dataset_id,selection_status,"
    "COALESCE(payload->>'disposition','') AS disposition,count(*) AS rows "
    "FROM rt.detector_evaluations WHERE dataset_id=ANY(%s::uuid[]) AND detector_id='O1' "
    "AND COALESCE(payload->>'contract','')<>'" + F0DTE_CONTRACT + "' "
    "GROUP BY 1,2,3 ORDER BY 1,2,3"
)
# The first package of each SELECTED O1 event (by created_at, candidate_id: the Alerts page history's choice) and its
# legs in leg order.
_O1_PUBLISHED_LEGS_SQL = (
    "SELECT evaluation.dataset_id::text AS dataset_id,evaluation.event_id::text AS event_id,"
    "package.candidate_id::text AS candidate_id,leg.leg_index,leg.contract_ticker "
    "FROM rt.detector_evaluations AS evaluation "
    "JOIN rt.detector_datasets AS dataset ON dataset.dataset_id=evaluation.dataset_id "
    "JOIN LATERAL (SELECT candidate.candidate_id FROM rt.option_packages AS candidate "
    "WHERE candidate.cohort_id=dataset.cohort_id AND candidate.event_id=evaluation.event_id "
    "ORDER BY candidate.created_at,candidate.candidate_id LIMIT 1) AS package ON true "
    "JOIN rt.option_package_legs AS leg ON leg.candidate_id=package.candidate_id "
    "WHERE evaluation.dataset_id=ANY(%s::uuid[]) AND evaluation.detector_id='O1' "
    "AND evaluation.selection_status='SELECTED' "
    "AND COALESCE(evaluation.payload->>'contract','')<>'" + F0DTE_CONTRACT + "' "
    "ORDER BY 1,2,4"
)
_O1_SESSION_ALERTS_SQL = (
    "SELECT count(*) AS alerts FROM rt.alert_current WHERE alert_kind='OPTION' "
    "AND projection->>'session_date'=%s AND projection->>'detector_id'='O1'"
)


def _record(row, names):
    return dict(row) if isinstance(row, Mapping) else dict(zip(names, row, strict=True))


def _iso(value) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("a window cutoff must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat()
    return datetime.fromisoformat(str(value)).astimezone(timezone.utc).isoformat()


def alert_key(legs: Iterable[str]) -> tuple[str, str]:
    """The funnel's alert grouping (`advanced_options_lane_funnel._alert_key`) from a package's leg tickers in leg
    order: the first leg's contract and the variant (the vertical's second leg, '' for a single contract)."""
    tickers = list(legs)
    return str(tickers[0]), (f"O1_DEBIT_VERTICAL:{tickers[1]}" if len(tickers) == 2 else "")


@dataclass(frozen=True, slots=True)
class O1PublishedWindow:
    cutoff: str
    dataset_id: str
    stored_rows: int
    detected: int
    selected_events: int
    selected_with_package: int
    observations_detected: int
    published_alerts: int
    new_alerts: int
    alert_keys: tuple[tuple[str, str], ...] = field(default=())

    def stage(self) -> dict:
        """The `published` stage as the line would carry it, on its own (no `dropped`: that needs the line)."""
        return _stage("published", "alert", self.published_alerts, detail=self.detail())

    def detail(self) -> dict:
        return {
            "source": PUBLISHED_SOURCE,
            "stored_o1_rows": self.stored_rows,
            "detected": self.detected,
            "selected_events": self.selected_events,
            "selected_with_package": self.selected_with_package,
            "observations_detected": self.observations_detected,
            "new_in_session": self.new_alerts,
        }


def load_o1_published_cursor(cursor, *, session_date: date) -> tuple[dict[str, O1PublishedWindow], dict]:
    """({window cutoff ISO: O1PublishedWindow}, session totals) for every MASSIVE_ADVANCED Options window of the
    session, from stored rows. Read-only (SELECT only)."""
    cursor.execute(_DATASETS_SQL, (session_date,))
    datasets = [_record(row, ("dataset_id", "cohort_id", "started_at")) for row in cursor.fetchall()]
    totals = {"windows": len(datasets), "stored_o1_rows": 0, "detected": 0, "selected_events": 0,
              "selected_with_package": 0, "observations_detected": 0, "published_alerts": 0,
              "published_session_alerts": 0, "session_alert_list_o1": None}
    if not datasets:
        return {}, totals
    ids = [row["dataset_id"] for row in datasets]
    cursor.execute(_O1_STATUS_SQL, (ids,))
    status: dict[str, dict[tuple[str, str], int]] = {}
    for row in (_record(value, ("dataset_id", "selection_status", "disposition", "rows"))
                for value in cursor.fetchall()):
        key = (str(row["selection_status"]), str(row["disposition"]))
        status.setdefault(str(row["dataset_id"]), {})[key] = int(row["rows"])
    cursor.execute(_O1_PUBLISHED_LEGS_SQL, (ids,))
    legs: dict[str, dict[str, list[str]]] = {}
    for row in (_record(value, ("dataset_id", "event_id", "candidate_id", "leg_index", "contract_ticker"))
                for value in cursor.fetchall()):
        legs.setdefault(str(row["dataset_id"]), {}).setdefault(str(row["event_id"]), []).append(
            str(row["contract_ticker"]))
    cursor.execute(_O1_SESSION_ALERTS_SQL, (session_date.isoformat(),))
    alerts_row = cursor.fetchone()
    totals["session_alert_list_o1"] = None if alerts_row is None else int(_record(alerts_row, ("alerts",))["alerts"])
    windows: dict[str, O1PublishedWindow] = {}
    seen: set[tuple[str, str]] = set()
    for dataset in datasets:
        counts = status.get(dataset["dataset_id"], {})
        events = legs.get(dataset["dataset_id"], {})
        keys = sorted({alert_key(tickers) for tickers in events.values()})
        new = [key for key in keys if key not in seen]
        seen.update(keys)
        window = O1PublishedWindow(
            cutoff=_iso(dataset["started_at"]),
            dataset_id=dataset["dataset_id"],
            stored_rows=sum(counts.values()),
            detected=sum(n for (_status, disposition), n in counts.items() if disposition == "DETECTED"),
            selected_events=sum(n for (status_value, _d), n in counts.items() if status_value == "SELECTED"),
            selected_with_package=len(events),
            observations_detected=counts.get(("OBSERVATION", "DETECTED"), 0),
            published_alerts=len(keys),
            new_alerts=len(new),
            alert_keys=tuple(keys),
        )
        windows[window.cutoff] = window
        for name in ("stored_o1_rows", "detected", "selected_events", "selected_with_package",
                     "observations_detected", "published_alerts"):
            totals[name] += getattr(window, "stored_rows" if name == "stored_o1_rows" else name)
    totals["published_session_alerts"] = len(seen)
    return windows, totals


def fill_o1_published_stage(document: Mapping[str, object], window: O1PublishedWindow | None) -> dict:
    """A copy of one O1 LANE_FUNNEL_RECORD document with its `published` stage counted from stored rows (applied),
    the drop from the `alerts` stage classified, and `outcome` / `unbalanced` recomputed. A document that is not an O1
    line, has no unread `published` stage, or has no stored window is returned unchanged (a copy)."""
    filled = copy.deepcopy(dict(document))
    stages = filled.get("stages")
    if filled.get("lane") != "O1" or window is None or not isinstance(stages, list):
        return filled
    index = next((i for i, stage in enumerate(stages) if stage.get("stage") == "published"), None)
    if index is None or stages[index].get("count") is not None:
        return filled
    previous = next((stage for stage in reversed(stages[:index]) if stage.get("applied")), None)
    alerts = previous.get("count") if previous is not None and previous.get("unit") == "alert" else None
    dropped = {}
    if isinstance(alerts, int) and alerts > window.published_alerts:
        reason = (
            (REJECTED, O1_STORED_AS_OBSERVATION)
            if window.observations_detected > 0
            else (UNAVAILABLE, O1_ALERT_NOT_STORED)
        )
        dropped[reason] = alerts - window.published_alerts
    detail = dict(stages[index].get("detail") or {})
    detail.pop("stored_alerts", None)
    detail.update(window.detail())
    stages[index] = _stage("published", "alert", window.published_alerts, dropped=dropped, detail=detail)
    filled["outcome"] = funnel_outcome(stages, str(filled.get("lane_state") or "COMPLETE"))
    bad = unbalanced_stages(stages)
    if bad:
        filled["unbalanced"] = bad
    else:
        filled.pop("unbalanced", None)
    filled["published_source"] = PUBLISHED_SOURCE
    return filled


def o1_funnel_documents_from_log(lines: Iterable[str], *, session_date: date | None = None) -> list[dict]:
    """The O1 LANE_FUNNEL_RECORD documents in window log lines (a Docker timestamp prefix is fine), in log order; with
    `session_date`, only the windows whose cutoff falls on it. Unreadable lines are skipped."""
    token = LANE_FUNNEL_RECORD_EVENT + " "
    documents = []
    for line in lines:
        at = line.find(token)
        if at < 0:
            continue
        try:
            document = json.loads(line[at + len(token):])
        except ValueError:
            continue
        if not isinstance(document, dict) or document.get("lane") != "O1":
            continue
        if session_date is not None and not str(document.get("cutoff") or "").startswith(session_date.isoformat()):
            continue
        documents.append(document)
    return documents


def window_for(document: Mapping[str, object], windows: Mapping[str, O1PublishedWindow]) -> O1PublishedWindow | None:
    cutoff = document.get("cutoff")
    if not cutoff:
        return None
    try:
        return windows.get(_iso(cutoff))
    except ValueError:
        return None


__all__ = [
    "NOT_READ_MARKER", "O1PublishedWindow", "O1_ALERT_NOT_STORED", "O1_STORED_AS_OBSERVATION", "PUBLISHED_SOURCE",
    "alert_key", "fill_o1_published_stage", "load_o1_published_cursor", "o1_funnel_documents_from_log", "window_for",
]
