"""Earnings COMPLETENESS check beside the freshness check (r206 maint, row 9; read-only).

The refresh's due check and the boot check ask only whether coverage is fresh. A 47-day window was always fresh, so 112
of 132 companies reading "no earnings" on Dec 2 passed silently. This check asks, for every desired Equity member:

- a next earnings date, or an explicit "none before <window end>" from valid coverage - and flags a window that ends
  less than a quarter ahead (SHORT_LOOKAHEAD: "none before" means little when the next report can lie past it);
- its last reported date (a visible past event), flagging one whose newest revision still says SCHEDULED.

It reads what the portal reads (the newest revision per event, valid at the check time, not superseded; the newest
valid coverage per member) and never writes. `scripts/check_earnings_completeness.py` prints its one line for the
pre-open audit / boot check; exit 0 COMPLETE, 1 GAPS.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from .historical_reference_backfill import ETF_TICKERS

EARNINGS_SOURCE = "finnhub"
DESIRED_STATE_SCOPE = "ADVANCED_REALTIME"
# A window at least a quarter long holds every company's next quarterly report.
MINIMUM_LOOKAHEAD_DAYS = 92

GAP_NO_VALID_COVERAGE = "NO_VALID_COVERAGE"
GAP_SHORT_LOOKAHEAD = "SHORT_LOOKAHEAD"
GAP_NO_LAST_REPORTED = "NO_LAST_REPORTED"
GAP_LAST_STILL_SCHEDULED = "LAST_REPORTED_STILL_SCHEDULED"
WARN_NO_DATE_IN_FULL_WINDOW = "NO_DATE_IN_FULL_WINDOW"

_MEMBERS = (
    "SELECT DISTINCT ON (intent.ticker) intent.ticker, intent.member_kind, revision.security_id "
    "FROM rt.realtime_desired_current AS current "
    "JOIN rt.realtime_desired_member_intents AS intent USING (revision_id) "
    "LEFT JOIN ref.security_revisions AS revision ON revision.ticker = intent.ticker AND revision.active "
    "WHERE current.scope_key = %s AND intent.enabled AND intent.member_kind IN ('EQUITY','SECTOR_ETF') "
    "ORDER BY intent.ticker, revision.observed_at DESC NULLS LAST"
)
_COVERAGE = (
    "SELECT DISTINCT ON (security_id) security_id, verdict, window_start, window_end, checked_at, valid_until "
    "FROM ref.market_event_coverage WHERE security_id = ANY(%s::uuid[]) AND event_type = 'EARNINGS' "
    "AND source = %s AND checked_at <= %s AND valid_until > %s "
    "ORDER BY security_id, checked_at DESC, coverage_id"
)
_EVENTS = (
    "SELECT DISTINCT ON (event.source, event.event_key) event.security_id, event.event_key, event.event_date, "
    "event.status FROM ref.market_event_revisions AS event "
    "WHERE event.security_id = ANY(%s::uuid[]) AND event.event_type = 'EARNINGS' AND event.source = %s "
    "AND event.observed_at <= %s AND event.received_at <= %s AND event.valid_until > %s "
    "AND NOT EXISTS (SELECT 1 FROM ref.market_event_revisions AS newer "
    "WHERE newer.supersedes_revision_id = event.revision_id AND newer.observed_at <= %s) "
    "ORDER BY event.source, event.event_key, event.observed_at DESC, event.revision_id"
)
# Past events in the stored history whatever their validity: tells "expired" apart from "never observed".
_HISTORY = (
    "SELECT DISTINCT ON (event.security_id) event.security_id, event.event_date, event.status "
    "FROM ref.market_event_revisions AS event WHERE event.security_id = ANY(%s::uuid[]) "
    "AND event.event_type = 'EARNINGS' AND event.source = %s AND event.event_date < %s AND event.observed_at <= %s "
    "ORDER BY event.security_id, event.event_date DESC, event.observed_at DESC"
)


def _value(row, index: int, name: str):
    return row[name] if isinstance(row, Mapping) else row[index]


@dataclass(frozen=True, slots=True)
class MemberEarnings:
    ticker: str
    member_kind: str
    applicable: bool
    coverage_verdict: str | None
    window_end: date | None
    next_date: date | None
    none_before: date | None
    last_reported: date | None
    last_reported_status: str | None
    last_in_history: date | None
    gaps: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker, "member_kind": self.member_kind, "applicable": self.applicable,
            "coverage_verdict": self.coverage_verdict,
            "window_end": None if self.window_end is None else self.window_end.isoformat(),
            "next_date": None if self.next_date is None else self.next_date.isoformat(),
            "none_before": None if self.none_before is None else self.none_before.isoformat(),
            "last_reported": None if self.last_reported is None else self.last_reported.isoformat(),
            "last_reported_status": self.last_reported_status,
            "last_in_history": None if self.last_in_history is None else self.last_in_history.isoformat(),
            "gaps": list(self.gaps), "warnings": list(self.warnings),
        }


@dataclass(frozen=True, slots=True)
class EarningsCompleteness:
    checked_at: datetime
    minimum_lookahead_days: int
    members: tuple[MemberEarnings, ...]
    counts: Mapping[str, int] = field(default_factory=dict)

    @property
    def complete(self) -> bool:
        return not any(member.gaps for member in self.members)

    @property
    def state(self) -> str:
        if not self.members:
            return "NO_MEMBERS"
        return "COMPLETE" if self.complete else "GAPS"

    def line(self, limit: int = 8) -> str:
        counts = self.counts
        window_ends = sorted({member.window_end for member in self.members
                              if member.applicable and member.window_end is not None})
        flagged = [member for member in self.members if member.gaps or member.warnings]
        names = ", ".join(f"{member.ticker}[{','.join((*member.gaps, *member.warnings))}]" for member in flagged[:limit])
        more = f" (+{len(flagged) - limit})" if len(flagged) > limit else ""
        return (
            f"earnings_completeness {self.state} at={self.checked_at.isoformat(timespec='seconds')} "
            f"members={counts['members']} companies={counts['companies']} not_applicable={counts['not_applicable']} "
            f"next_date={counts['next_date']} none_before={counts['none_before']} "
            f"(short<{self.minimum_lookahead_days}d={counts[GAP_SHORT_LOOKAHEAD]}, "
            f"full_window_no_date={counts[WARN_NO_DATE_IN_FULL_WINDOW]}, "
            f"window_end={window_ends[0].isoformat() if window_ends else '-'}"
            f"{'..' + window_ends[-1].isoformat() if len(window_ends) > 1 else ''}) "
            f"no_coverage={counts[GAP_NO_VALID_COVERAGE]} last_reported={counts['last_reported']} "
            f"no_last={counts[GAP_NO_LAST_REPORTED]} (expired_in_history={counts['last_expired_in_history']}) "
            f"last_still_scheduled={counts[GAP_LAST_STILL_SCHEDULED]}"
            + (f" | {names}{more}" if names else "")
        )

    def as_dict(self) -> dict[str, object]:
        return {
            "schema": "earnings_completeness_v1", "state": self.state,
            "checked_at": self.checked_at.isoformat(), "minimum_lookahead_days": self.minimum_lookahead_days,
            "counts": dict(self.counts), "members": [member.as_dict() for member in self.members],
            "database_writes": 0, "provider_requests": 0,
        }


def classify_member(
    ticker: str,
    member_kind: str,
    *,
    coverage: Mapping[str, object] | None,
    events: Sequence[Mapping[str, object]],
    last_in_history: date | None,
    today: date,
    minimum_lookahead_days: int = MINIMUM_LOOKAHEAD_DAYS,
) -> MemberEarnings:
    verdict = None if coverage is None else str(coverage["verdict"])
    window_end = None if coverage is None else coverage["window_end"]
    applicable = not (member_kind == "SECTOR_ETF" or ticker in ETF_TICKERS or verdict == "NOT_APPLICABLE")
    live = [event for event in events if str(event["status"]) != "CANCELED"]
    upcoming = sorted(event["event_date"] for event in live if event["event_date"] >= today)
    past = sorted(((event["event_date"], str(event["status"])) for event in live if event["event_date"] < today))
    gaps: list[str] = []
    warnings: list[str] = []
    next_date = upcoming[0] if upcoming else None
    none_before = None
    last_reported, last_status = (past[-1] if past else (None, None))
    if applicable:
        if next_date is None:
            if verdict in ("COVERED", "KNOWN_NO_EVENT") and window_end is not None:
                none_before = window_end
                if window_end < today + timedelta(days=minimum_lookahead_days):
                    gaps.append(GAP_SHORT_LOOKAHEAD)
                else:
                    warnings.append(WARN_NO_DATE_IN_FULL_WINDOW)
            else:
                gaps.append(GAP_NO_VALID_COVERAGE)
        if last_reported is None:
            gaps.append(GAP_NO_LAST_REPORTED)
        elif last_status == "SCHEDULED":
            gaps.append(GAP_LAST_STILL_SCHEDULED)
    elif coverage is None:
        gaps.append(GAP_NO_VALID_COVERAGE)
    return MemberEarnings(
        ticker, member_kind, applicable, verdict, window_end, next_date, none_before, last_reported, last_status,
        last_in_history, tuple(gaps), tuple(warnings),
    )


def assess_earnings_completeness_cursor(
    cursor,
    *,
    now: datetime,
    minimum_lookahead_days: int = MINIMUM_LOOKAHEAD_DAYS,
) -> EarningsCompleteness:
    """Read-only. `now` is the check time (aware); `today` is its UTC date, as the refresh uses."""
    if now.tzinfo is None:
        raise ValueError("the completeness check time must be timezone-aware")
    today = now.date()
    cursor.execute(_MEMBERS, (DESIRED_STATE_SCOPE,))
    members = [(str(_value(row, 0, "ticker")).strip().upper(), str(_value(row, 1, "member_kind")),
                _value(row, 2, "security_id")) for row in cursor.fetchall()]
    securities = sorted({str(security) for _, _, security in members if security is not None})
    coverage: dict[str, Mapping[str, object]] = {}
    events: dict[str, list[Mapping[str, object]]] = {}
    history: dict[str, date] = {}
    if securities:
        cursor.execute(_COVERAGE, (securities, EARNINGS_SOURCE, now, now))
        for row in cursor.fetchall():
            coverage[str(_value(row, 0, "security_id"))] = {
                "verdict": _value(row, 1, "verdict"), "window_end": _value(row, 3, "window_end")}
        cursor.execute(_EVENTS, (securities, EARNINGS_SOURCE, now, now, now, now))
        for row in cursor.fetchall():
            events.setdefault(str(_value(row, 0, "security_id")), []).append({
                "event_date": _value(row, 2, "event_date"), "status": _value(row, 3, "status")})
        cursor.execute(_HISTORY, (securities, EARNINGS_SOURCE, today, now))
        for row in cursor.fetchall():
            history[str(_value(row, 0, "security_id"))] = _value(row, 1, "event_date")
    assessed = tuple(
        classify_member(
            ticker, kind,
            coverage=None if security is None else coverage.get(str(security)),
            events=() if security is None else events.get(str(security), ()),
            last_in_history=None if security is None else history.get(str(security)),
            today=today, minimum_lookahead_days=minimum_lookahead_days,
        )
        for ticker, kind, security in members
    )
    companies = [member for member in assessed if member.applicable]
    counts = {
        "members": len(assessed),
        "companies": len(companies),
        "not_applicable": len(assessed) - len(companies),
        "next_date": sum(member.next_date is not None for member in companies),
        "none_before": sum(member.none_before is not None for member in companies),
        "last_reported": sum(member.last_reported is not None for member in companies),
        "last_expired_in_history": sum(member.last_reported is None and member.last_in_history is not None
                                       for member in companies),
        "with_gaps": sum(bool(member.gaps) for member in assessed),
    }
    for name in (GAP_NO_VALID_COVERAGE, GAP_SHORT_LOOKAHEAD, GAP_NO_LAST_REPORTED, GAP_LAST_STILL_SCHEDULED):
        counts[name] = sum(name in member.gaps for member in assessed)
    counts[WARN_NO_DATE_IN_FULL_WINDOW] = sum(WARN_NO_DATE_IN_FULL_WINDOW in member.warnings for member in assessed)
    return EarningsCompleteness(now, minimum_lookahead_days, assessed, counts)
