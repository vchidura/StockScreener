"""Hourly strategies (Dec 3): the narrow input of one mid-session hourly evaluation.

The hourly evaluation itself exists (`project_realtime_daily_strategies(inputs, interval="1h", market_time=slot_end)`);
what was missing is an input a job can load during the session without the full screening load. This module reads it:
the cohort's members, corporate actions (with strategy details) and split coverage as `load_screening_input` reads
them, and two narrow bar sets:

- raw RTH 1h bars of the last `HOURLY_STRATEGY_SESSIONS` sessions, **ending at or before the slot end** (the hourly
  projection refuses any bar whose end + the provider delay lies after the cutoff, so a job that starts late must not
  read the next slot's bar);
- raw daily bars of the last `HOURLY_STRATEGY_DAILY_SESSIONS` completed sessions (setup confirmation).

Both are read through `equity_bar_repository`, the owner of the bar tables (G102 A4 read boundary).

A new file on purpose: `screening_repository.py` is on a code-hash list, and nothing there changes.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, time, timedelta
from uuid import UUID
from zoneinfo import ZoneInfo

import exchange_calendars

from .hourly_strategy_projection import session_hourly_slots
from .screening_projection import STORED_LINEAGE_ACCEPTED
from .equity_bar_repository import KNOWN_BY_ALL_CLOCKS, load_known_bar_revisions_cursor
from .screening_repository import BAR_IDENTITY_FIELDS, BarRequest, load_screening_input, share_bar_values

# The scanners want up to 200 hourly bars. 29 full sessions hold 203; a half day (4 bars) and the slot's own partial
# session (3 bars at 12:30 ET) need more, so 34 sessions: 33 earlier ones hold at least 200 even with two half days.
HOURLY_STRATEGY_SESSIONS = 34
HOURLY_STRATEGY_DAILY_SESSIONS = 90
PROVIDER_DELAY = timedelta(minutes=15)
NEW_YORK = ZoneInfo("America/New_York")
DEFAULT_SLOTS = ("12:30",)


def parse_slots(value: str | None) -> tuple[time, ...]:
    """`REALTIME_V2_HOURLY_STRATEGIES_SLOTS`: ET bar ends, comma separated ("12:30" or "11:30,13:30"). Unset or blank =
    the one mid-session slot. A value that is not HH:MM raises (a typo must not silently mean "no hourly view")."""
    names = [item.strip() for item in (value or "").split(",") if item.strip()] or list(DEFAULT_SLOTS)
    slots = []
    for name in names:
        try:
            hour, minute = name.split(":")
            slots.append(time(int(hour), int(minute)))
        except ValueError as error:
            raise ValueError(f"Hourly strategy slot is not HH:MM (ET): {name!r}") from error
    return tuple(sorted(set(slots)))


def session_slot_ends(session: date, slots: tuple[time, ...], calendar=None) -> tuple[datetime, ...]:
    """The configured slots that are real RTH hourly bar ends of `session`, as UTC datetimes, in order. A configured
    time that is not a bar end that day (a half day closes at 13:00 ET) is left out."""
    calendar = calendar or exchange_calendars.get_calendar("XNYS")
    if not calendar.is_session(str(session)):
        return ()
    wanted = set(slots)
    return tuple(end.to_pydatetime() if hasattr(end, "to_pydatetime") else end
                 for _start, end in session_hourly_slots(calendar, session)
                 if end.astimezone(NEW_YORK).time().replace(tzinfo=None) in wanted)


def due_slot_end(session: date, slots: tuple[time, ...], now: datetime, calendar=None) -> datetime | None:
    """The newest configured slot of `session` whose bar is provider-final at `now` (bar end + 15 min), or None."""
    due = [end for end in session_slot_ends(session, slots, calendar) if end + PROVIDER_DELAY <= now]
    return due[-1] if due else None


def hourly_strategy_bar_window(session: date) -> tuple[date, date]:
    calendar = exchange_calendars.get_calendar("XNYS")
    if not calendar.is_session(str(session)):
        raise ValueError("Hourly strategies require an exchange session")
    return (calendar.session_offset(str(session), -(HOURLY_STRATEGY_SESSIONS - 1)).date(),
            calendar.session_offset(str(session), -HOURLY_STRATEGY_DAILY_SESSIONS).date())


_BAR_FIELDS = (
    "bar_revision_id", "cohort_id", "provider_tier", "security_id", "instrument_id", "ticker", "interval",
    "session_date", "session_scope", "adjustment_basis", "bar_start", "bar_end", "source_kind", "source_revision_ids",
    "observed_at", "replay_available_at", "is_final", "payload_sha256", "availability_mode", "vwap",
    "transaction_count", "ingestion_segment_id", "journal_generation", "stream_session_id", "source_offset",
    "provider_published_at", "quality_codes", "created_at",
)
_BAR_VALUES = (("open", "open_price"), ("high", "high_price"), ("low", "low_price"), ("close", "close_price"),
               ("volume", "volume"))


def _screening_bar(row: dict) -> dict:
    """A revision row of the bar repository in the screening input's shape (`bar_columns(True)`)."""
    bar = {name: row[name] for name in _BAR_FIELDS}
    for name, column in _BAR_VALUES:
        bar[name] = None if row[column] is None else float(row[column])
    return bar


def select_hourly_strategy_bars(cursor, request: BarRequest, *, session: date, slot_end: datetime):
    """Raw 1h bars up to the slot end and raw daily bars of completed sessions, in the screening input's columns and
    (ticker, interval, basis, bar_start) order. Read through the bar repository (the bar head, one current bar per
    key; a key corrected after `known_by` reads the revision known then): its selection order is the window input's
    source precedence. Derived bars are accepted by their stored lineage (their 5m and 1m sources are not read), as
    in the daily products job."""
    scope, clocks = request.scope, request.clocks
    hourly_start, daily_start = hourly_strategy_bar_window(session)
    wanted = set(scope.tickers)
    instruments = sorted({int(instrument) for _security, ticker, instrument
                          in request.identity[BAR_IDENTITY_FIELDS.index("members")] if ticker in wanted})

    def read(interval, first, end):
        found = load_known_bar_revisions_cursor(
            cursor, instrument_ids=instruments, interval=interval, basis="RAW_UNADJUSTED", known_by=clocks.known_by,
            start=datetime.combine(first, time(0), NEW_YORK) - timedelta(days=1), end=end, scopes=("RTH",),
            clocks=KNOWN_BY_ALL_CLOCKS)
        return [row for rows in found.values() for row in rows
                if row["is_final"] and row["ticker"] in wanted and row["bar_end"] <= clocks.cutoff]

    daily = [row for row in read("1d", daily_start, None) if daily_start <= row["session_date"] < session]
    hourly = [row for row in read("1h", hourly_start, slot_end) if hourly_start <= row["session_date"] <= session]
    rows = sorted(daily + hourly, key=lambda row: (row["ticker"], row["interval"], row["bar_start"]))
    return tuple(share_bar_values([_screening_bar(row) for row in rows]))


def load_hourly_strategies_input(cursor, *, cohort_id: UUID, session: date, slot_end: datetime, cutoff: datetime,
                                 source_generation: int):
    """The input of the hourly evaluation of `slot_end` (a finalized RTH hourly bar end of `session`), read at
    `cutoff` (at or after slot end + the provider delay). Marked `STORED_LINEAGE_ACCEPTED`."""
    if cutoff.tzinfo is None or cutoff.utcoffset() is None or slot_end.tzinfo is None or slot_end.utcoffset() is None:
        raise ValueError("Hourly strategies clocks must be timezone-aware")
    if slot_end not in session_slot_ends(session, tuple(
            end.astimezone(NEW_YORK).time().replace(tzinfo=None)
            for _start, end in session_hourly_slots(exchange_calendars.get_calendar("XNYS"), session))):
        raise ValueError("Hourly strategies slot is not an RTH hourly bar end of the session")
    if cutoff < slot_end + PROVIDER_DELAY:
        raise ValueError("Hourly strategies slot is not provider-final at the cutoff")
    inputs = load_screening_input(
        cursor, cohort_id=cohort_id, session=session, cutoff=cutoff, source_generation=source_generation,
        include_portal_history=True, include_strategy_action_details=True, known_by=None,
        bar_loader=lambda active, request: select_hourly_strategy_bars(
            active, request, session=session, slot_end=slot_end),
    )
    return replace(inputs, source_lineage=STORED_LINEAGE_ACCEPTED)
