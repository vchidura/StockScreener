"""Options pages between the open and the session's first Options window (Nov 21, the user's go for the Nov 23 package).

The portal's Options cohort moves to a new session only when that session's first Options window publishes a release
(Nov 19 14:42:52 UTC; Nov 20 14:53:11 after the first windows failed). Until then Activity, Flow and the Screener showed
the previous session, although the session's chain captures (`rt.option_breadth_current`, from ~14:38) and streamed
prints (`rt.option_flow_events`, from ~14:38) were already stored.

`REALTIME_V2_OPTIONS_PAGES_BEFORE_FIRST_WINDOW=ON` (API service): a current read (no session named) of the portal's
current Options cohort, after the session's open and while no release of the session is pinned, is answered from those
stored rows, and says so: `phase` = SINCE_OPEN_BEFORE_FIRST_WINDOW and `since_open` (the session, its open, the chain
capture time, the stream's newest print, the release it stands in for). The Overview's exposure read already serves the
newest chain capture whatever the release; it only gains the same marker. Options alerts stay release-bound and nothing
here is a detector input. Off (the default, any value but ON), before the open, once the session's first release is
pinned, or when the session has stored nothing yet, every read is as before; any failure here is logged and the read is
served as before.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from equity.calendar import market_notification_window


SWITCH = "REALTIME_V2_OPTIONS_PAGES_BEFORE_FIRST_WINDOW"
PHASE = "SINCE_OPEN_BEFORE_FIRST_WINDOW"
SINCE_OPEN_CONTRACT = "options-pages-since-open-v1"
SINCE_OPEN_DEFINITION = (
    "The session's first Options window has not published yet. This read comes from the session's stored chain "
    "captures (provider day volume, open interest and quotes) and streamed prints since the open. Options alerts wait "
    "for the first window."
)
_SAVEPOINT = "options_pages_since_open"
_LOGGER = logging.getLogger(__name__)
_STREAM_DATASET = "options-pages-since-open"


def options_pages_before_first_window_enabled(environment: Mapping[str, str] | None = None) -> bool:
    """`ON` serves the session's stored rows before its first Options window; anything else (the default) is off."""
    source = os.environ if environment is None else environment
    return str(source.get(SWITCH, "OFF")).strip().upper() == "ON"


@dataclass(frozen=True, slots=True)
class SinceOpenSession:
    """A session that has opened while the portal still serves an earlier session's Options release."""

    session_date: date
    session_open: datetime
    release_session_date: date
    release_cutoff: datetime | None

    def marker(self, *, chain_captured_at: str | None, stream_as_of: str | None,
               options_cohort_id: UUID | None) -> dict[str, object]:
        return {
            "contract": SINCE_OPEN_CONTRACT,
            "session_date": self.session_date.isoformat(),
            "session_open": self.session_open.isoformat(),
            "chain_captured_at": chain_captured_at,
            "stream_as_of": stream_as_of,
            "options_cohort_id": None if options_cohort_id is None else str(options_cohort_id),
            "replaces_release": {
                "session_date": self.release_session_date.isoformat(),
                "cutoff": None if self.release_cutoff is None else self.release_cutoff.isoformat(),
            },
            "alerts": "AWAIT_FIRST_WINDOW",
            "definition": SINCE_OPEN_DEFINITION,
        }


def _value(row, name: str, index: int):
    if row is None:
        return None
    return row[name] if isinstance(row, Mapping) else row[index]


def _utc(value: datetime) -> datetime:
    return value.astimezone(timezone.utc)


def _opened_session(cutoff: datetime) -> tuple[date, datetime] | None:
    """The New York session of `cutoff` and its open, when it is a trading session that has opened by `cutoff`."""
    window = market_notification_window(cutoff)
    if not window["is_trading_session"] or not window["session_open"]:
        return None
    session_open = _utc(datetime.fromisoformat(str(window["session_open"])))
    if cutoff < session_open:
        return None
    return date.fromisoformat(str(window["session"])), session_open


def _release_precedes_opened_session(cutoff: datetime, release_session_date: date) -> bool:
    """No SQL: the session of `cutoff` has opened and the served release is from an earlier session."""
    opened = _opened_session(cutoff)
    return opened is not None and release_session_date < opened[0]


def _newest_pinned_release(cursor, cutoff: datetime):
    # The portal's current Options identity (`portal_identity.load_portal_identity_cursor`): the newest enabled pin.
    cursor.execute(
        "SELECT pin.cohort_id::text AS cohort_id,pin.release_cutoff AS cutoff,release.session_date "
        "FROM rt.advanced_options_read_pins AS pin "
        "JOIN rt.portal_releases AS release "
        "ON release.release_id=pin.release_id "
        "AND release.cutoff=pin.release_cutoff "
        "WHERE pin.enabled AND pin.release_cutoff<=%s "
        "ORDER BY pin.release_cutoff DESC,pin.cohort_id LIMIT 1",
        (cutoff,),
    )
    return cursor.fetchone()


def session_before_first_window_cursor(
    cursor,
    *,
    cutoff: datetime,
    cohort_id: UUID | None = None,
    release_session_date: date | None = None,
) -> SinceOpenSession | None:
    """The session to serve since its open, or None (serve as before).

    A cohort-bound read (Flow, Screener) passes the named cohort and its pinned release's session: the session must be
    later than that release (checked before any SQL, so once the first release is pinned this costs nothing) and the
    named cohort must be the portal's current Options cohort (an explicit older cohort is never substituted). The
    exposure read passes neither and is checked against the newest pin alone."""
    opened = _opened_session(cutoff)
    if opened is None:
        return None
    session, session_open = opened
    if release_session_date is not None and release_session_date >= session:
        return None
    pinned = _newest_pinned_release(cursor, cutoff)
    if pinned is None:
        return None
    pinned_session = _value(pinned, "session_date", 2)
    if cohort_id is not None and str(_value(pinned, "cohort_id", 0)) != str(cohort_id):
        return None
    if pinned_session >= session:
        return None
    pinned_cutoff = _value(pinned, "cutoff", 1)
    return SinceOpenSession(
        session_date=session,
        session_open=session_open,
        release_session_date=pinned_session,
        release_cutoff=None if pinned_cutoff is None else _utc(pinned_cutoff),
    )


def _session_breadth_underlyings(cursor, session_date: date, cutoff: datetime) -> tuple[str, ...]:
    cursor.execute(
        "SELECT DISTINCT underlying FROM rt.option_breadth_captures "
        "WHERE session_date=%s AND observed_at<=%s ORDER BY underlying",
        (session_date, cutoff),
    )
    return tuple(str(_value(row, "underlying", 0)) for row in cursor.fetchall())


def _session_options_cohort(cursor, session_date: date, cutoff: datetime) -> UUID | None:
    """The session's Options cohort, before any release names it: the newest cohort on a MARKET_OPTIONS manifest of the
    session (the Options lifecycle creates one per session at preparation, ~14:37)."""
    cursor.execute(
        "SELECT cohort.cohort_id::text AS cohort_id FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest ON manifest.manifest_id=cohort.manifest_id "
        "WHERE manifest.session_date=%s AND manifest.manifest_kind='MARKET_OPTIONS' "
        "AND manifest.option_underlying_count>0 AND manifest.created_at<=%s "
        "AND cohort.created_at<=%s AND cohort.effective_at<=%s "
        "ORDER BY cohort.created_at DESC,cohort.cohort_id LIMIT 1",
        (session_date, cutoff, cutoff, cutoff),
    )
    found = _value(cursor.fetchone(), "cohort_id", 0)
    return None if found is None else UUID(str(found))


_AGGREGATE_NAMES = (
    "event_id", "event_time", "first_event_time", "contract_ticker", "contract_id", "underlyer", "price", "size",
    "multiplier", "premium", "prior_open_interest", "event_count",
)
_DETAIL_NAMES = (
    "event_id", "event_time", "contract_ticker", "contract_id", "underlyer", "price", "size", "multiplier", "premium",
    "prior_open_interest",
)


def _rows(cursor, names) -> list[dict[str, object]]:
    return [dict(row) if isinstance(row, Mapping) else dict(zip(names, row)) for row in cursor.fetchall()]


def _usable_event(row) -> bool:
    from .advanced_options_projection import _OPTION_TICKER

    match = _OPTION_TICKER.fullmatch(str(row.get("contract_ticker") or ""))
    return (
        row.get("contract_id") is not None
        and match is not None
        and match.group("underlyer") == str(row.get("underlyer"))
    )


def _session_stream_events(cursor, *, cohort_id: UUID, session_date: date, cutoff: datetime):
    """The session's streamed prints up to `cutoff`, as the window's page source reads them
    (`advanced_options_projection.load_advanced_options_page_source_cursor`): one aggregate per contract and the newest
    250 prints. Prints with no catalog contract or a ticker that does not name its underlying are left out. The lower
    time bound (the session date's midnight UTC, before any of its prints) only lets the planner skip older weekly
    partitions."""
    from .advanced_options_projection import ADVANCED_OPTIONS_PAGE_FLOW_EVENT_DETAIL_LIMIT

    day_start = datetime.combine(session_date, datetime.min.time(), tzinfo=timezone.utc)

    cursor.execute(
        "SELECT (array_agg(event.event_id ORDER BY "
        "event.event_time,event.event_id))[1] AS event_id,"
        "max(event.event_time) AS event_time,"
        "min(event.event_time) AS first_event_time,"
        "event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id) AS contract_id,"
        "event.underlyer,"
        "(array_agg(event.price ORDER BY "
        "event.event_time DESC,event.event_id DESC))[1] AS price,"
        "sum(event.size) AS size,max(event.multiplier) AS multiplier,"
        "sum(event.premium) AS premium,"
        "(array_agg(event.prior_open_interest ORDER BY "
        "event.event_time DESC,event.event_id DESC))[1] "
        "AS prior_open_interest,count(*) AS event_count "
        "FROM rt.option_flow_events AS event "
        "LEFT JOIN ref.option_contracts AS contract "
        "ON contract.contract_ticker=event.contract_ticker "
        "WHERE event.cohort_id=%s "
        "AND event.provider_tier='MASSIVE_ADVANCED' "
        "AND event.session_date=%s AND event.event_time>=%s AND event.event_time<=%s "
        "GROUP BY event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id),"
        "event.underlyer "
        "ORDER BY event.underlyer,event.contract_ticker",
        (str(cohort_id), session_date, day_start, cutoff),
    )
    aggregates = tuple(row for row in _rows(cursor, _AGGREGATE_NAMES) if _usable_event(row))
    cursor.execute(
        "SELECT event.event_id,event.event_time,"
        "event.contract_ticker,"
        "COALESCE(event.contract_id,contract.contract_id) AS contract_id,"
        "event.underlyer,event.price,event.size,event.multiplier,"
        "event.premium,event.prior_open_interest "
        "FROM rt.option_flow_events AS event "
        "LEFT JOIN ref.option_contracts AS contract "
        "ON contract.contract_ticker=event.contract_ticker "
        "WHERE event.cohort_id=%s "
        "AND event.provider_tier='MASSIVE_ADVANCED' "
        "AND event.session_date=%s AND event.event_time>=%s AND event.event_time<=%s "
        "ORDER BY event.event_time DESC,event.event_id DESC LIMIT %s",
        (str(cohort_id), session_date, day_start, cutoff, ADVANCED_OPTIONS_PAGE_FLOW_EVENT_DETAIL_LIMIT),
    )
    detail = tuple(row for row in _rows(cursor, _DETAIL_NAMES) if _usable_event(row))
    return aggregates, detail


def _guarded(cursor, read, message: str, *, part: str = "read"):
    """Runs `read` under its own savepoint; a failure is logged, rolled back to the savepoint and answered with None,
    so the transaction stays usable for the read as before."""
    savepoint = f"{_SAVEPOINT}_{part}"
    try:
        cursor.execute(f"SAVEPOINT {savepoint}")
        result = read()
    except Exception:  # noqa: BLE001 - the since-open read never fails a page; the caller serves as before
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
        except Exception:  # noqa: BLE001
            _LOGGER.warning("Options pages since-open savepoint rollback failed", exc_info=True)
        _LOGGER.warning(message, exc_info=True)
        return None
    cursor.execute(f"RELEASE SAVEPOINT {savepoint}")
    return result


def _newest(*stamps) -> str | None:
    values = [str(stamp) for stamp in stamps if stamp]
    return max(values, key=lambda value: datetime.fromisoformat(value)) if values else None


def _iso(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _utc(value).isoformat()
    return _utc(datetime.fromisoformat(str(value))).isoformat()


def since_open_flow_cursor(
    cursor,
    *,
    cohort_id: UUID,
    release_session_date: date,
    underlyer: str | None,
    cutoff: datetime,
) -> dict[str, object] | None:
    """Options Flow / Activity for the session since its open, or None (serve the release as before)."""
    if not _release_precedes_opened_session(cutoff, release_session_date):
        return None
    return _guarded(
        cursor,
        lambda: _since_open_flow(
            cursor, cohort_id=cohort_id, release_session_date=release_session_date, underlyer=underlyer,
            cutoff=cutoff,
        ),
        "Options Flow since-open read failed; serving the release",
    )


def _since_open_flow(cursor, *, cohort_id, release_session_date, underlyer, cutoff):
    from .advanced_options_breadth import load_breadth_screener_rows_cursor
    from .advanced_options_projection import _flow_response
    from .option_flow_breadth import breadth_flow_data
    from .portal_compatibility_repository import _optional_read, _with_optional_reads

    since = session_before_first_window_cursor(
        cursor, cutoff=cutoff, cohort_id=cohort_id, release_session_date=release_session_date,
    )
    if since is None:
        return None
    session = since.session_date
    breadth_underlyings = _session_breadth_underlyings(cursor, session, cutoff)

    def stream():
        options_cohort = _session_options_cohort(cursor, session, cutoff)
        if options_cohort is None:
            return None, (), ()
        return (options_cohort, *_session_stream_events(
            cursor, cohort_id=options_cohort, session_date=session, cutoff=cutoff,
        ))

    streamed = _guarded(
        cursor, stream, "Options Flow since-open stream read failed; serving the chain capture only", part="stream",
    )
    stream_served = streamed is not None
    options_cohort, events, detail = streamed if stream_served else (None, (), ())
    underlyers = tuple(sorted(set(breadth_underlyings) | {str(row["underlyer"]) for row in events}))
    if not underlyers or (underlyer is not None and underlyer not in underlyers):
        # Nothing stored for the session (or the asked ticker) yet: the previous session's release, as before.
        return None
    rows, captures = (), None
    if breadth_underlyings:
        loaded = _guarded(
            cursor,
            lambda: load_breadth_screener_rows_cursor(
                cursor, session_date=session, underlyings=breadth_underlyings, available_by=cutoff,
            ),
            "Options Flow since-open chain capture read failed; serving the streamed prints only",
            part="breadth",
        )
        if loaded is not None:
            rows, captures = loaded
    # Activity names no ticker: the first one with a complete chain capture, so the board reads the full chains
    # (`breadth_flow_data` keeps every ticker on its streamed rows when the selected one has no capture).
    captured = {str(row["underlying"]) for row in rows}
    selected = underlyer or next(
        (
            name for name in underlyers
            if name in captured and ((captures or {}).get(name) or {}).get("breadth_state") == "COMPLETE"
        ),
        underlyers[0],
    )
    envelope = _flow_response(
        underlyer=selected,
        underlyers=underlyers,
        evaluations=(),
        dataset_id=uuid5(NAMESPACE_URL, f"{_STREAM_DATASET}:{session.isoformat()}:{options_cohort}"),
        flow_events=events,
        flow_event_detail=detail,
        cutoff=cutoff,
        policy_sha256=None,
        configuration_sha256=None,
        session_date=session,
    )
    if captures is not None:
        envelope = {**envelope, "data": breadth_flow_data(envelope["data"], rows, captures)}
    data = envelope["data"]
    selected_breadth = (
        captures is not None
        and data.get("coverage_source") == "BREADTH"
        and not (data.get("breadth_fallback") or {}).get("selected")
    )
    capture_label = (captures or {}).get(selected) or {}
    chain_captured_at = _newest(*(
        label.get("breadth_observed_at")
        for label in (captures or {}).values()
        if label.get("breadth_state") == "COMPLETE"
    ))
    stream_as_of = _newest(*(_iso(row["event_time"]) for row in events))
    shown_at = (capture_label.get("breadth_observed_at") if selected_breadth else None) or stream_as_of
    served = {
        **envelope,
        "as_of": shown_at or cutoff.isoformat(),
        "observed_at": shown_at or envelope.get("observed_at"),
        "phase": PHASE,
        "since_open": since.marker(
            chain_captured_at=chain_captured_at, stream_as_of=stream_as_of, options_cohort_id=options_cohort,
        ),
    }
    return _with_optional_reads(
        served,
        _optional_read(
            "flow_breadth", served=selected_breadth, source="BREADTH", fallback_source="STREAMED_ROWS",
            reason_code="BREADTH_UNAVAILABLE",
        ),
        _optional_read(
            "flow_stream", served=stream_served, source="STREAM", fallback_source="BREADTH_ONLY",
            reason_code="STREAM_UNAVAILABLE",
        ),
    )


def since_open_screener_cursor(
    cursor,
    request,
    *,
    cohort_id: UUID,
    release_session_date: date,
    cutoff: datetime,
) -> dict[str, object] | None:
    """The Options Screener over the session's chain capture since its open, or None (serve the release as before)."""
    if not _release_precedes_opened_session(cutoff, release_session_date):
        return None
    return _guarded(
        cursor,
        lambda: _since_open_screener(
            cursor, request, cohort_id=cohort_id, release_session_date=release_session_date, cutoff=cutoff,
        ),
        "Options Screener since-open read failed; serving the release",
    )


def _since_open_screener(cursor, request, *, cohort_id, release_session_date, cutoff):
    from .advanced_options_breadth import load_breadth_screener_rows_cursor
    from .advanced_options_projection import AdvancedOptionsScreenerPagePublication
    from .portal_compatibility_repository import (
        _open_interest_change_read, _optional_read, _options_screen_oi_change, _previous_open_interest,
        _with_optional_reads,
    )
    from .preflight import ProviderTier

    since = session_before_first_window_cursor(
        cursor, cutoff=cutoff, cohort_id=cohort_id, release_session_date=release_session_date,
    )
    if since is None:
        return None
    session = since.session_date
    underlyings = _session_breadth_underlyings(cursor, session, cutoff)
    if not underlyings or (request.underlyer and request.underlyer not in underlyings):
        return None
    rows, captures = load_breadth_screener_rows_cursor(
        cursor, session_date=session, underlyings=underlyings, available_by=cutoff,
    )
    if not rows:
        # No COMPLETE capture of the session yet: the previous session's release, as before.
        return None
    oi_change = _options_screen_oi_change()
    previous = _previous_open_interest(cursor, session_date=session, underlyings=underlyings) if oi_change else None
    retained = {underlying: 0 for underlying in underlyings}
    for row in rows:
        retained[str(row["underlying"])] = retained.get(str(row["underlying"]), 0) + 1
    coverage = []
    for underlying in underlyings:
        label = captures.get(underlying) or {}
        captured_at = label.get("breadth_observed_at") or cutoff.isoformat()
        coverage.append({
            "underlying": underlying,
            "batch_id": None,
            "matrix_id": None,
            "market_time": captured_at,
            "observed_time": captured_at,
            "admitted": 0,
            "observed": 0,
            "received": int(label.get("breadth_contracts") or 0),
            "retained": retained.get(underlying, 0),
            "eligible": 0,
            "evaluated": 0,
        })
    # The page's own query over a payload with no published rows: every row is the session's chain capture.
    scope_sha256 = "0" * 64
    publication = AdvancedOptionsScreenerPagePublication({
        "cohort_id": str(cohort_id),
        "provider_tier": ProviderTier.MASSIVE_ADVANCED.value,
        "scope_sha256": scope_sha256,
        "rows": [],
        "coverage": coverage,
        "underlyers": list(underlyings),
        "filter_values": {},
        "published_at": cutoff.isoformat(),
        "policy_sha256": None,
    })
    result = publication.query(
        request,
        cohort_id=cohort_id,
        provider_tier=ProviderTier.MASSIVE_ADVANCED,
        scope_sha256=scope_sha256,
        breadth_rows=rows,
        breadth_coverage=captures,
        **({"open_interest_previous": previous or {}} if oi_change else {}),
    )
    chain_captured_at = _newest(*(
        label.get("breadth_observed_at") for label in captures.values() if label.get("breadth_state") == "COMPLETE"
    ))
    served = {
        **result,
        "phase": PHASE,
        "since_open": since.marker(chain_captured_at=chain_captured_at, stream_as_of=None, options_cohort_id=None),
    }
    return _with_optional_reads(
        served,
        _optional_read(
            "screener_breadth", served=True, source="BREADTH", fallback_source="RELEASE_ROWS",
            reason_code="BREADTH_UNAVAILABLE",
        ),
        *((_open_interest_change_read(previous),) if oi_change else ()),
    )


def since_open_exposure(cursor, result: Mapping[str, object], *, cutoff: datetime) -> Mapping[str, object]:
    """The exposure read with the since-open marker when it shows the opened session before its first Options release;
    otherwise (or on any failure) the read unchanged."""
    opened = _opened_session(cutoff)
    if opened is None or result.get("session_date") != opened[0].isoformat():
        return result
    since = _guarded(
        cursor,
        lambda: session_before_first_window_cursor(cursor, cutoff=cutoff),
        "Options exposure since-open check failed; serving the read unmarked",
        part="check",
    )
    if since is None:
        return result
    captured = result.get("observed_at")
    return {
        **result,
        "phase": PHASE,
        "since_open": since.marker(
            chain_captured_at=None if captured is None else str(captured), stream_as_of=None, options_cohort_id=None,
        ),
    }
