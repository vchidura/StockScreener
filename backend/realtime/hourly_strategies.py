"""Hourly strategies (Dec 3): one hourly evaluation of the five strategy pages per configured mid-session slot.

The daily evaluation runs on daily bars after the close. This job runs the same scanners on hourly bars once in the
middle of the session (default: the bar ending 12:30 ET, job due 15 minutes later when the provider's bar is final)
and publishes the result as the cohort's `HOURLY_STRATEGIES_V1` snapshot, which the strategy pages' Hourly button reads.

`REALTIME_V2_HOURLY_STRATEGIES`: unset / blank / OFF = nothing runs (today's behaviour). RECORD = load and compute,
report timings, write nothing. ON = also write the evidence and release the snapshot on the cohort's current release.
Any other value raises: a typo must not look like OFF.
`REALTIME_V2_HOURLY_STRATEGIES_SLOTS`: ET bar ends, comma separated; default "12:30" (`hourly_strategy_input`).

The job never publishes a SESSION_CLOSE release (the daily products job owns the close), never replaces a newer hourly
snapshot, and a restart that runs a slot again finds the release already naming it (ALREADY_PUBLISHED).
"""
from __future__ import annotations

import os
import time
from datetime import date, datetime, timezone
from uuid import UUID

from .daily_products import (
    NO_RELEASE, PUBLISHED, DailyProductsOutcome, _check_database, _current_generation, _current_release_cursor,
    next_source_generation_cursor,
)
from .database_access import RealtimeDatabaseRole
from .hourly_strategy_input import PROVIDER_DELAY, load_hourly_strategies_input
from .hourly_strategy_projection import HOURLY_VERSION
from .portal_projection_repository import PortalReleaseReceipt, publish_portal_release_cursor
from .preflight import ProviderTier
from .strategy_projection import STRATEGY_KEY, project_realtime_daily_strategies
from .strategy_repository import persist_strategy_snapshot_cursor, write_strategy_evidence

HOURLY_SWITCH = "REALTIME_V2_HOURLY_STRATEGIES"
HOURLY_SLOTS_SETTING = "REALTIME_V2_HOURLY_STRATEGIES_SLOTS"
MODE_OFF, MODE_RECORD, MODE_ON = "OFF", "RECORD", "ON"
COMPUTED = "COMPUTED"
ALREADY_PUBLISHED = "ALREADY_PUBLISHED"
OUTRANKED = "OUTRANKED"


def hourly_strategies_mode(environ=None) -> str:
    value = ((os.environ if environ is None else environ).get(HOURLY_SWITCH) or "").strip().upper()
    if value in ("", MODE_OFF):
        return MODE_OFF
    if value in (MODE_RECORD, MODE_ON):
        return value
    raise ValueError(f"{HOURLY_SWITCH} must be OFF, RECORD or ON, not {value!r}")


def hourly_entry(current):
    """The hourly strategies entry of a current release row (`_current_release_cursor`), or None."""
    if current is None:
        return None
    return next((entry for entry in current["manifest"]["snapshots"]
                 if entry["snapshot_type"] == HOURLY_VERSION and entry["snapshot_key"] == STRATEGY_KEY), None)


def _covers(entry, slot_end: datetime) -> bool:
    """A released hourly snapshot was generated at its job's cutoff, which is at or after its slot end + the provider
    delay; one generated at or after this slot's earliest cutoff therefore evaluates this slot or a later one."""
    return entry is not None and datetime.fromisoformat(str(entry["generated_at"])) >= slot_end + PROVIDER_DELAY


def run_hourly_strategies(compute_database, publication_database, *, cohort_id: UUID, session: date,
                          slot_end: datetime, mode: str, cutoff: datetime | None = None, clock=time.perf_counter):
    """One slot's hourly evaluation for the cohort. Raises on failure (nothing released)."""
    if mode not in (MODE_RECORD, MODE_ON):
        raise ValueError("Hourly strategies run only in RECORD or ON")
    _check_database(compute_database, RealtimeDatabaseRole.COMPUTE)
    _check_database(publication_database, RealtimeDatabaseRole.PUBLICATION)
    cutoff = (cutoff or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(microsecond=0)
    timings, counts = {}, {"slot_end": slot_end.isoformat(), "cutoff": cutoff.isoformat()}

    def outcome(status, **extra):
        return DailyProductsOutcome(status, str(cohort_id), str(session), mode, timings=timings, counts=counts, **extra)

    started = clock()
    with compute_database.transaction(read_only=True, dict_cursor=True, isolation_level="REPEATABLE READ") as cursor:
        current = _current_release_cursor(cursor, cohort_id)
        if mode == MODE_ON and current is None:
            return outcome(NO_RELEASE, reason="COHORT_HAS_NO_CURRENT_RELEASE")
        if mode == MODE_ON and _covers(hourly_entry(current), slot_end):
            return outcome(ALREADY_PUBLISHED, snapshots={f"{HOURLY_VERSION}:{STRATEGY_KEY}": hourly_entry(current)["snapshot_id"]})
        generation = next_source_generation_cursor(cursor, cohort_id)
        inputs = load_hourly_strategies_input(cursor, cohort_id=cohort_id, session=session, slot_end=slot_end,
                                              cutoff=cutoff, source_generation=generation)
    timings["load_seconds"] = round(clock() - started, 2)
    counts.update(members=len(inputs.members), bars=len(inputs.bars), source_generation=generation)
    step = clock()
    projection = project_realtime_daily_strategies(inputs, interval="1h", market_time=slot_end)
    snapshot = projection.snapshot
    timings["strategies_seconds"] = round(clock() - step, 2)
    timings["compute_seconds"] = round(clock() - started, 2)
    counts.update(
        strategy_materializations=len(projection.materializations),
        unavailable_members=len(snapshot.source_manifest["unavailable_members"]),
        signals={name: scanner.get("total_signals") for name, scanner in snapshot.payload["scanners"].items()},
    )
    snapshots = {f"{snapshot.snapshot_type}:{snapshot.snapshot_key}": str(snapshot.snapshot_id)}
    if mode == MODE_RECORD:
        return outcome(COMPUTED, snapshots=snapshots, input_sha256=snapshot.source_manifest["input_sha256"])
    step = clock()
    counts["strategy_evidence_writes"] = write_strategy_evidence(compute_database, projection)
    timings["evidence_seconds"] = round(clock() - step, 2)
    step = clock()
    with publication_database.transaction(dict_cursor=True) as cursor:
        status, release, reason = publish_hourly_strategies_cursor(cursor, snapshot, session=session, slot_end=slot_end)
    timings["publish_seconds"] = round(clock() - step, 2)
    if status == OUTRANKED:
        raise ValueError(f"Hourly strategies generation is below the current release ({reason})")
    return outcome(
        status, snapshots=snapshots if status == PUBLISHED else {}, reason=reason,
        input_sha256=snapshot.source_manifest["input_sha256"],
        release_id=None if release is None else str(release.release_id),
        release_cutoff=None if release is None else release.cutoff.isoformat(),
    )


def publish_hourly_strategies_cursor(cursor, snapshot, *, session: date, slot_end: datetime):
    """One publication transaction: store the snapshot KEPT and name it on the cohort's current release (the release
    carries every other entry forward). Returns (status, release, reason)."""
    cohort_id, tier = snapshot.cohort_id, snapshot.provider_tier
    cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                   (f"portal-release:{cohort_id}:{tier.value}",))
    current = _current_release_cursor(cursor, cohort_id)
    if current is None:
        return NO_RELEASE, None, "COHORT_HAS_NO_CURRENT_RELEASE"
    if current["provider_tier"] != tier.value:
        raise ValueError("Hourly strategies tier differs from the cohort's current release")
    if str(current["session_date"]) != str(session):
        # The current release belongs to another session (the cohort has not published in this one yet, or the
        # session is over): there is nothing of this session to attach an intraday view to.
        return NO_RELEASE, None, f"CURRENT_RELEASE_SESSION_{current['session_date']}"
    if _covers(hourly_entry(current), slot_end):
        return ALREADY_PUBLISHED, None, "CURRENT_RELEASE_NAMES_THIS_SLOT_OR_LATER"
    ours, theirs = snapshot.source_generation, _current_generation(current)
    if ours < theirs:
        return OUTRANKED, None, f"GENERATION_{ours}_BELOW_CURRENT_{theirs}"
    persist_strategy_snapshot_cursor(cursor, snapshot)
    receipt = PortalReleaseReceipt(
        UUID(str(current["receipt_id"])), UUID(str(cohort_id)), ProviderTier(current["provider_tier"]),
        current["cutoff"], current["universe_sha256"],
        desired_revision_id=(UUID(str(current["desired_revision_id"]))
                             if current["desired_revision_id"] is not None else None),
        desired_snapshot_sha256=current["desired_snapshot_sha256"],
        membership_sha256=current["membership_sha256"],
    )
    release = publish_portal_release_cursor(cursor, receipt, (snapshot,), session_date=current["session_date"])
    if not release.pointer_swapped:
        raise ValueError(f"Hourly strategies release did not become current ({release.publication_disposition})")
    return PUBLISHED, release, None
