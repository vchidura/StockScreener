"""Bounded reads of immutable Equity history and its explicit source binding."""
from __future__ import annotations

import os
from dataclasses import dataclass
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from uuid import UUID

from options.calendar import OptionExchangeCalendar

from .contracts import canonical_sha256
from .equity_bar_repository import _current_source_precedence
from .equity_bar_adapter import (
    MAXIMUM_HISTORY_BINDING_DEPTH,
    RealtimeEquityBarFact,
)
from .equity_interval_finalizer import _bar_revision
from .preflight import ProviderTier


class EquityHistoryIdentityError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class EquityHistoryScope:
    cohort_id: UUID
    provider_tier: ProviderTier
    history_before: datetime
    binding_sha256: str

    def __post_init__(self) -> None:
        if (
            self.history_before.tzinfo is None
            or self.history_before.utcoffset() is None
            or len(self.binding_sha256) != 64
            or any(value not in "0123456789abcdef" for value in self.binding_sha256)
            or self.provider_tier not in {
                ProviderTier.MASSIVE_ADVANCED, ProviderTier.MASSIVE_DEVELOPER,
            }
        ):
            raise EquityHistoryIdentityError("invalid Equity history scope")

    def matches(self, row: Mapping) -> bool:
        return (
            str(row["cohort_id"]) == str(self.cohort_id)
            and row["provider_tier"] == self.provider_tier.value
            and row["bar_end"] < self.history_before
        )

    def payload(self) -> dict[str, str]:
        return {
            "cohort_id": str(self.cohort_id),
            "provider_tier": self.provider_tier.value,
            "history_before": self.history_before.isoformat(),
            "binding_sha256": self.binding_sha256,
        }

    @classmethod
    def from_payload(cls, value: Mapping) -> EquityHistoryScope:
        if set(value) != {"cohort_id", "provider_tier", "history_before", "binding_sha256"}:
            raise EquityHistoryIdentityError("Equity history scope fields diverged")
        return cls(
            UUID(str(value["cohort_id"])),
            ProviderTier(value["provider_tier"]),
            datetime.fromisoformat(str(value["history_before"])),
            str(value["binding_sha256"]),
        )


@dataclass(frozen=True, slots=True)
class EquityHistoryRead:
    rows: tuple[dict, ...]
    binding_sha256: str | None

    @property
    def lineage(self) -> dict[str, object]:
        return {
            "binding_sha256": self.binding_sha256,
            "bars": [
                {
                    "bar_revision_id": str(row["bar_revision_id"]),
                    "cohort_id": str(row["cohort_id"]),
                    "provider_tier": str(row["provider_tier"]),
                    "payload_sha256": str(row["payload_sha256"]),
                }
                for row in self.rows
            ],
        }

    @property
    def facts(self) -> tuple[RealtimeEquityBarFact, ...]:
        return tuple(
            RealtimeEquityBarFact(
                cohort_id=UUID(str(row["cohort_id"])),
                provider_tier=ProviderTier(row["provider_tier"]),
                instrument_id=int(row["instrument_id"]),
                revision=_bar_revision(row),
                journal_generation=(
                    UUID(str(row["journal_generation"]))
                    if row["journal_generation"] is not None else None
                ),
                stream_session_id=(
                    UUID(str(row["stream_session_id"]))
                    if row["stream_session_id"] is not None else None
                ),
                source_offset=row["source_offset"],
            )
            for row in self.rows
        )


def equity_history_coordinates(
    calendar: OptionExchangeCalendar,
    interval: str,
    session: date,
) -> tuple[tuple[datetime, datetime], ...]:
    opened = calendar.session_open(session)
    closed = calendar.session_close(session)
    if interval in {"1wk", "1mo"}:
        start = (
            session - timedelta(days=session.weekday())
            if interval == "1wk"
            else session.replace(day=1)
        )
        opened = calendar.session_open(calendar.session_on_or_after(start))
    if interval in {"1d", "1wk", "1mo"}:
        return ((opened, closed),)
    seconds = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600}
    duration = timedelta(seconds=seconds[interval])
    coordinates = []
    while opened < closed:
        end = min(opened + duration, closed)
        coordinates.append((opened, end))
        opened = end
    return tuple(coordinates)


def adjusted_period_listed(
    calendar: OptionExchangeCalendar,
    interval: str,
    session: date,
    listing_date: date | None,
) -> bool:
    """G86 (Nov 15): whether an adjusted history period contains a trading day on or after the listing date (the
    listing week and month count: the provider's bar for them holds only the listed days). No listing date: True."""
    if listing_date is None:
        return True
    if interval == "1d":
        return session >= listing_date
    return equity_history_coordinates(calendar, interval, session)[-1][1].date() >= listing_date


# G86 first-trade gap (Nov 23): the provider's listing date can precede its first bar. SNDK is listed 2025-02-13
# (when-issued) and its first regular bar is 2025-02-24 (the weeks ending Feb 14 and Feb 21 have no bar); SPCX is listed
# 2026-06-12 and its first bar in the legacy history is 2026-06-15. A listed period that ends within this many sessions
# after the listing may have no provider bar; nothing is filled, the period is recorded as having no trades.
MAXIMUM_LISTING_GAP_SESSIONS = 10


def listing_gap_period(
    calendar: OptionExchangeCalendar,
    interval: str,
    session: date,
    listing_date: date | None,
) -> bool:
    """Whether a listed adjusted period (ending at `session`) ends within MAXIMUM_LISTING_GAP_SESSIONS sessions of the
    listing, so the provider may hold no bar for it (trading began after the listing date)."""
    if listing_date is None or not adjusted_period_listed(calendar, interval, session, listing_date):
        return False
    # P0-2 (REALTIME_V2_CLOSE_ROLLOVER_GATE=ON): a listing before the calendar's first session (CAT 1929, COP 1972 ...)
    # is decades before any plan period, so no period is a first-trade gap one; the calendar call below raised for it
    # (Nov 27 close: 129 workspaces). Imported here: close_rollover_gate imports nothing from this module.
    from .close_rollover_gate import close_rollover_gate_mode

    if close_rollover_gate_mode() == "ON" and listing_date < calendar.first_session_date():
        return False
    limit = calendar.session_on_or_after(listing_date)
    for _ in range(MAXIMUM_LISTING_GAP_SESSIONS):
        limit = calendar.next_session_date(limit)
    return session <= limit


def listed_history_matches(
    calendar: OptionExchangeCalendar,
    interval: str,
    plan_sessions,
    stored_sessions,
    listing_date: date | None,
) -> bool:
    """G86 (Nov 15 / Nov 23): stored adjusted periods are complete when they are the plan's periods, or, for a member
    listed inside the depth, its listed periods; the listed periods may start with first-trade gap periods
    (`listing_gap_period`) that have no bar. Without a listing date inside the depth only the plan's periods match."""
    plan_sessions = tuple(plan_sessions)
    stored_sessions = tuple(stored_sessions)
    if stored_sessions == plan_sessions:
        return True
    if listing_date is None or not plan_sessions:
        return False
    listed = tuple(
        session for session in plan_sessions
        if adjusted_period_listed(calendar, interval, session, listing_date)
    )
    if not listed or not stored_sessions:
        return False
    for skipped in range(len(listed)):
        if listed[skipped:] == stored_sessions:
            return True
        if not listing_gap_period(calendar, interval, listed[skipped], listing_date):
            return False
    return False


def _history_scope_cursor(cursor, cohort_id: UUID):
    cursor.execute(
        "SELECT profile.provider_tier AS target_provider_tier,"
        "binding.source_cohort_id,binding.source_provider_tier,"
        "binding.history_before,binding.source_manifest_sha256,"
        "binding.binding_sha256,binding.created_at AS binding_created_at,"
        "source_manifest.manifest_sha256 AS actual_source_manifest_sha256,"
        "source_profile.provider_tier AS actual_source_provider_tier "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest USING(manifest_id) "
        "JOIN rt.capability_profiles AS profile USING(profile_id) "
        "LEFT JOIN rt.cohort_history_bindings AS binding "
        "ON binding.target_cohort_id=cohort.cohort_id "
        "LEFT JOIN rt.cohorts AS source "
        "ON source.cohort_id=binding.source_cohort_id "
        "LEFT JOIN rt.subscription_manifests AS source_manifest "
        "ON source_manifest.manifest_id=source.manifest_id "
        "LEFT JOIN rt.capability_profiles AS source_profile "
        "ON source_profile.profile_id=source_manifest.profile_id "
        "WHERE cohort.cohort_id=%s",
        (str(cohort_id),),
    )
    scope = cursor.fetchone()
    if scope is None:
        raise EquityHistoryIdentityError("Equity history target cohort is absent")
    return scope


def _history_binding_scope_cursor(cursor, cohort_id: UUID):
    cursor.execute(
        "SELECT binding.source_cohort_id,binding.source_provider_tier,"
        "binding.history_before,binding.source_manifest_sha256,"
        "binding.binding_sha256,binding.created_at AS binding_created_at,"
        "source_manifest.manifest_sha256 AS actual_source_manifest_sha256 "
        "FROM rt.cohorts AS cohort "
        "JOIN rt.subscription_manifests AS manifest USING(manifest_id) "
        "LEFT JOIN rt.cohort_history_bindings AS binding "
        "ON binding.target_cohort_id=cohort.cohort_id "
        "LEFT JOIN rt.cohorts AS source "
        "ON source.cohort_id=binding.source_cohort_id "
        "LEFT JOIN rt.subscription_manifests AS source_manifest "
        "ON source_manifest.manifest_id=source.manifest_id "
        "WHERE cohort.cohort_id=%s",
        (str(cohort_id),),
    )
    scope = cursor.fetchone()
    if scope is None:
        raise EquityHistoryIdentityError("Equity history target cohort is absent")
    return scope


def validate_equity_history_scope_chain_cursor(
    cursor,
    *,
    cohort_id: UUID,
    checked_at: datetime,
    expected_chain,
) -> tuple[EquityHistoryScope, ...]:
    if (
        checked_at.tzinfo is None
        or checked_at.utcoffset() is None
        or not 1 < len(expected_chain) <= MAXIMUM_HISTORY_BINDING_DEPTH
    ):
        raise ValueError("Equity history scope chain validation is invalid")
    expected = tuple(
        EquityHistoryScope.from_payload(value) for value in expected_chain
    )
    scope = _history_binding_scope_cursor(cursor, cohort_id)
    visited = {cohort_id}
    cutoff = None
    for required in expected:
        if (
            scope["source_cohort_id"] is None
            or scope["binding_created_at"] > checked_at
        ):
            raise EquityHistoryIdentityError(
                "Equity history scope chain is incomplete"
            )
        source_id = UUID(str(scope["source_cohort_id"]))
        if (
            scope["source_manifest_sha256"]
            != scope["actual_source_manifest_sha256"]
            or source_id in visited
        ):
            raise EquityHistoryIdentityError(
                "Equity history source identity diverged"
            )
        cutoff = (
            min(cutoff, scope["history_before"])
            if cutoff is not None
            else scope["history_before"]
        )
        actual = EquityHistoryScope(
            source_id,
            ProviderTier(scope["source_provider_tier"]),
            cutoff,
            str(scope["binding_sha256"]),
        )
        if actual != required:
            raise EquityHistoryIdentityError(
                "Equity history scope chain changed"
            )
        visited.add(source_id)
        scope = _history_binding_scope_cursor(cursor, source_id)
    if (
        scope["source_cohort_id"] is not None
        and scope["binding_created_at"] <= checked_at
    ):
        raise EquityHistoryIdentityError(
            "Equity history scope chain is truncated"
        )
    return expected


# --- r204 item B (Dec 2): the digest form of a manifest's history scope chain. The list form carries every scope the
# cohort's history binding walks back through (one ~225-byte entry per session since the Nov 2 recovery root: 22 on
# Dec 1, about 4.9 KB of every Ticker workspace, summary, Pattern Watch, Stock Alerts and Dashboard manifest). The
# digest form carries the depth, the head (newest) scope and sha256 = canonical_sha256(list form), which is exactly the
# value the source manifest identity binds (`history_binding_sha256` of a chained manifest), so the identity is the
# same whichever form a page carries. A reader resolves the chain from the database as the list form's reader does
# (`validate_equity_history_scope_chain_cursor`: same statement, same checks, same visibility clock) and compares
# depth, head and digest. Readers accept both forms always; REALTIME_V2_MANIFEST_CHAIN_DIGEST picks what writers write.
HISTORY_SCOPE_CHAIN_DIGEST_VERSION = "history_scope_chain_digest_v1"
_DIGEST_FIELDS = frozenset({"version", "depth", "head", "sha256"})


def history_scope_chain_digest(chain) -> dict[str, object]:
    """The digest form of a list-form chain (scope payloads, newest first). Raises ValueError unless every payload is
    already in the form a reader rebuilds (UTC instants, `EquityHistoryScope.payload()`): the writer then keeps the list."""
    scopes = [EquityHistoryScope.from_payload(value) for value in chain]
    payloads = [scope.payload() for scope in scopes]
    if (
        payloads != [dict(value) for value in chain]
        or any(scope.history_before.utcoffset() != timedelta(0) for scope in scopes)
        or not 1 < len(payloads) <= MAXIMUM_HISTORY_BINDING_DEPTH
    ):
        raise ValueError("Equity history scope chain digest input is invalid")
    return {
        "version": HISTORY_SCOPE_CHAIN_DIGEST_VERSION,
        "depth": len(payloads),
        "head": payloads[0],
        "sha256": canonical_sha256(payloads),
    }


def validate_equity_history_scope_digest_cursor(
    cursor,
    *,
    cohort_id: UUID,
    checked_at: datetime,
    expected_digest: Mapping,
) -> tuple[EquityHistoryScope, ...]:
    """The chain a digest-form manifest names, resolved from the database and proven equal to the digest (depth, head,
    sha256 of the payloads). Raises like `validate_equity_history_scope_chain_cursor` on an incomplete, diverged or
    truncated chain."""
    if (
        checked_at.tzinfo is None
        or checked_at.utcoffset() is None
        or not isinstance(expected_digest, Mapping)
        or set(expected_digest) != _DIGEST_FIELDS
        or expected_digest["version"] != HISTORY_SCOPE_CHAIN_DIGEST_VERSION
        or type(expected_digest["depth"]) is not int
        or not 1 < expected_digest["depth"] <= MAXIMUM_HISTORY_BINDING_DEPTH
        or not isinstance(expected_digest["sha256"], str)
        or len(expected_digest["sha256"]) != 64
        or any(value not in "0123456789abcdef" for value in expected_digest["sha256"])
        or not isinstance(expected_digest["head"], Mapping)
    ):
        raise ValueError("Equity history scope chain digest validation is invalid")
    head = EquityHistoryScope.from_payload(expected_digest["head"])
    scope = _history_binding_scope_cursor(cursor, cohort_id)
    visited = {cohort_id}
    cutoff = None
    chain = []
    for _depth in range(expected_digest["depth"]):
        if (
            scope["source_cohort_id"] is None
            or scope["binding_created_at"] > checked_at
        ):
            raise EquityHistoryIdentityError(
                "Equity history scope chain is incomplete"
            )
        source_id = UUID(str(scope["source_cohort_id"]))
        if (
            scope["source_manifest_sha256"]
            != scope["actual_source_manifest_sha256"]
            or source_id in visited
        ):
            raise EquityHistoryIdentityError(
                "Equity history source identity diverged"
            )
        cutoff = (
            min(cutoff, scope["history_before"])
            if cutoff is not None
            else scope["history_before"]
        )
        # The digest was taken over the writer's payloads (UTC timestamps: the processes run with timezone=UTC);
        # the instant is normalized so a reader session in another time zone still hashes the same text.
        chain.append(EquityHistoryScope(
            source_id,
            ProviderTier(scope["source_provider_tier"]),
            cutoff.astimezone(timezone.utc),
            str(scope["binding_sha256"]),
        ))
        visited.add(source_id)
        scope = _history_binding_scope_cursor(cursor, source_id)
    if (
        scope["source_cohort_id"] is not None
        and scope["binding_created_at"] <= checked_at
    ):
        raise EquityHistoryIdentityError(
            "Equity history scope chain is truncated"
        )
    if (
        chain[0] != head
        or canonical_sha256([value.payload() for value in chain]) != expected_digest["sha256"]
    ):
        raise EquityHistoryIdentityError("Equity history scope chain changed")
    return tuple(chain)
# --- end r204 item B


def resolve_equity_history_scopes_cursor(
    cursor, *, cohort_id: UUID, checked_at: datetime,
) -> tuple[str, tuple[EquityHistoryScope, ...]]:
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise ValueError("Equity history scope clock must be timezone-aware")
    scope = _history_scope_cursor(cursor, cohort_id)
    target_tier = str(scope["target_provider_tier"])
    visited = {cohort_id}
    histories = []
    cutoff = None
    for _depth in range(MAXIMUM_HISTORY_BINDING_DEPTH):
        if (
            scope["source_cohort_id"] is None
            or scope["binding_created_at"] > checked_at
        ):
            break
        source_id = UUID(str(scope["source_cohort_id"]))
        if (
            scope["source_manifest_sha256"] != scope["actual_source_manifest_sha256"]
            or scope["source_provider_tier"] != scope["actual_source_provider_tier"]
            or source_id in visited
        ):
            raise EquityHistoryIdentityError("Equity history source identity diverged")
        visited.add(source_id)
        cutoff = min(cutoff, scope["history_before"]) if cutoff is not None else scope["history_before"]
        histories.append(EquityHistoryScope(
            source_id, ProviderTier(scope["source_provider_tier"]), cutoff,
            str(scope["binding_sha256"]),
        ))
        scope = _history_scope_cursor(cursor, source_id)
    if (
        scope["source_cohort_id"] is not None
        and scope["binding_created_at"] <= checked_at
    ):
        raise EquityHistoryIdentityError(
            "Equity history binding depth exceeds "
            f"{MAXIMUM_HISTORY_BINDING_DEPTH}"
        )
    return target_tier, tuple(histories)


# --- G102 R112 (Nov 20): REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT (unset / blank / OFF = the statement below, byte for
# byte). The statement names the security and ticker but no instrument, so PostgreSQL drove it from every RTH head of
# the interval and basis in the whole Equity universe (Nov 20: 14,972 daily heads of 51 instruments, each probing 15
# bar_revisions partitions; 0.6-2.0 s for 31 rows; the Options window ran it 16 times per reference state, 3 times per
# window). ON adds the security's instruments as a head predicate, so the head index is entered by instrument (20-66 ms
# for the same rows: a revision's instrument belongs to its security). Read per call; only the Options window sets it.
# Any other value raises.
EQUITY_HISTORY_BY_INSTRUMENT_SETTING = "REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT"
_BY_INSTRUMENT_SQL = (
    "AND current.instrument_id IN (SELECT history_instrument.instrument_id "
    "FROM rt.instruments AS history_instrument WHERE history_instrument.security_id=%s) "
)


def equity_history_by_instrument(environ: Mapping[str, str] | None = None) -> bool:
    """True when REALTIME_V3_EQUITY_HISTORY_BY_INSTRUMENT is ON; False when unset, blank or OFF; raises otherwise."""
    raw = (os.environ if environ is None else environ).get(EQUITY_HISTORY_BY_INSTRUMENT_SETTING, "")
    value = str(raw or "").strip().upper()
    if value in ("", "OFF"):
        return False
    if value == "ON":
        return True
    raise ValueError(f"{EQUITY_HISTORY_BY_INSTRUMENT_SETTING} must be OFF or ON, not {raw!r}")
# --- end G102 R112


def load_equity_history_cursor(
    cursor,
    *,
    cohort_id: UUID,
    security_id: UUID,
    ticker: str,
    interval: str,
    adjusted: bool,
    sessions: tuple[date, ...],
    checked_at: datetime,
    source_kind: str | None = None,
    adjustments_through: date | None = None,
) -> EquityHistoryRead:
    """Resolve the explicit bindings, preserving every causal cutoff."""
    if (
        not sessions
        or len(sessions) > 1_000
        or tuple(sorted(set(sessions))) != sessions
        or checked_at.tzinfo is None
        or checked_at.utcoffset() is None
        or interval not in {"1m", "5m", "15m", "30m", "1h", "1d", "1wk", "1mo"}
        or (adjustments_through is not None and adjustments_through < sessions[-1])
    ):
        raise ValueError("invalid bounded Equity history read")
    target_tier, histories = resolve_equity_history_scopes_cursor(
        cursor, cohort_id=cohort_id, checked_at=checked_at,
    )
    # G102 A4: the history scopes stay the run's recorded identity (binding_sha256 below); bars are read by what
    # they are, across every writer, so no scope predicate filters them.
    parameters = []
    binding_hashes = [history.binding_sha256 for history in histories]
    # G102 A4 (design 4.6): a key whose head was last updated by `checked_at` reads the head's revision; a key
    # corrected later reads, among the revisions visible at `checked_at`, the one `bar-selection-v1` puts first, so
    # an earlier read time sees the bar as it stood then (the rehearsal: XLE, XLK and XLY daily bars re-adjusted
    # after Nov 6 dropped 51 days from Nov 6 reads otherwise).
    revision_sql = (
        "AND ((current.updated_at<=%s "
        "AND revision.bar_revision_id=current.bar_revision_id "
        "AND revision.observed_at=current.observed_at) OR current.updated_at>%s) "
        if source_kind is None else "AND revision.source_kind=%s "
    )
    parameters.extend((checked_at, checked_at) if source_kind is None else (source_kind,))
    by_instrument = equity_history_by_instrument()  # G102 R112 (OFF: nothing added below)
    weekly_revalidation = (
        "EXISTS (SELECT 1 FROM rt.realtime_equity_preparation_chunks AS chunk "
        "JOIN rt.realtime_desired_revisions AS desired USING(revision_id) "
        "WHERE desired.source_cohort_id=revision.cohort_id "
        "AND chunk.security_id=revision.security_id "
        "AND chunk.committed_at=revision.observed_at "
        "AND chunk.created_at<=%s "
        "AND chunk.stage='ADJUSTED_DAILY' "
        "AND chunk.fact_count BETWEEN 1 AND 1000 "
        "AND chunk.source_lineage->>'coordinate_contract'='MASSIVE_WEEK_SUNDAY_START_V2' "
        "AND chunk.source_lineage->>'whole_interval_revalidated'='true' "
        "AND chunk.source_lineage->>'endpoint_class'='STOCKS_AGGREGATES_1WK' "
        "AND revision.source_kind='NATIVE_REST')"
        if interval == "1wk" and adjusted else "FALSE"
    )
    cursor.execute(
        "SELECT DISTINCT ON (revision.bar_start) "
        "revision.*,CASE WHEN current.updated_at<=%s THEN current.updated_at "
        "ELSE revision.created_at END AS updated_at,"
        + weekly_revalidation + " AS weekly_coordinate_revalidated,"
        +
        "EXISTS (SELECT 1 FROM ref.corporate_action_revisions AS action "
        "WHERE action.security_id=revision.security_id "
        "AND action.action_type='SPLIT' "
        "AND action.effective_date>revision.session_date "
        "AND action.effective_date<=%s AND action.received_at<=%s "
        "AND NOT EXISTS (SELECT 1 FROM ref.corporate_action_revisions AS prior "
        "WHERE prior.security_id=action.security_id "
        "AND prior.source=action.source AND prior.source_key=action.source_key "
        # R84c (Nov 22): a split re-sent with fields added has a new payload hash but the same content (effective
        # date, from, to), as R84b for the drift rule: it does not make the bars adjusted before it stale.
        "AND (prior.payload_sha256=action.payload_sha256 "
        "OR (prior.action_type='SPLIT' AND prior.effective_date=action.effective_date "
        "AND prior.split_from IS NOT DISTINCT FROM action.split_from "
        "AND prior.split_to IS NOT DISTINCT FROM action.split_to)) "
        "AND prior.received_at<=revision.observed_at)) "
        "AS stale_adjustment_lineage "
        "FROM rt.bar_revisions AS revision "
        "JOIN rt.bar_catalog AS catalog "
        "ON catalog.bar_revision_id=revision.bar_revision_id "
        "AND catalog.observed_at=revision.observed_at "
        "JOIN rt.bar_head AS current "
        "ON revision.instrument_id=current.instrument_id "
        "AND revision.interval=current.interval "
        "AND revision.adjustment_basis=current.adjustment_basis "
        "AND revision.session_scope=current.session_scope "
        "AND revision.bar_start=current.bar_start "
        "AND revision.bar_end=current.bar_end "
        "WHERE TRUE " + revision_sql
        + "AND revision.security_id=%s AND revision.ticker=%s "
        + (_BY_INSTRUMENT_SQL if by_instrument else "") +
        "AND revision.interval=%s AND revision.session_scope='RTH' "
        "AND revision.adjustment_basis=%s "
        "AND revision.session_date=ANY(%s) AND revision.is_final "
        "AND revision.bar_end<=%s "
        "AND revision.observed_at<=%s AND revision.created_at<=%s "
        "AND (revision.replay_available_at IS NULL "
        "OR revision.replay_available_at<=%s) "
        "AND (revision.provider_published_at IS NULL "
        "OR revision.provider_published_at<=%s) "
        # One row per bar start: a candidate whose split adjustment is not stale, then a revalidated weekly
        # coordinate, then the later observation (the rules the cross-cohort merge below applied).
        "ORDER BY revision.bar_start,stale_adjustment_lineage,weekly_coordinate_revalidated DESC,"
        + _current_source_precedence("revision") + " DESC,"
        "revision.observed_at DESC,revision.created_at DESC,revision.bar_revision_id",
        (
            checked_at,
            *((checked_at,) if interval == "1wk" and adjusted else ()),
            adjustments_through or sessions[-1], checked_at, *parameters,
            str(security_id), ticker, *((str(security_id),) if by_instrument else ()), interval,
            "ADJUSTED" if adjusted else "RAW_UNADJUSTED",
            list(sessions), checked_at, checked_at, checked_at,
            checked_at, checked_at,
        ),
    )
    selected = {}
    for fetched in cursor.fetchall():
        row = dict(fetched)
        coordinate = (row["bar_start"], row["bar_end"])
        previous = selected.get(coordinate)
        if previous is not None:
            if adjusted and row["stale_adjustment_lineage"] != previous["stale_adjustment_lineage"]:
                if previous["stale_adjustment_lineage"]:
                    selected[coordinate] = row
                continue
            revalidated = bool(row.get("weekly_coordinate_revalidated"))
            previous_revalidated = bool(previous.get("weekly_coordinate_revalidated"))
            if interval == "1wk" and adjusted and revalidated != previous_revalidated:
                identity = ("security_id", "ticker", "session_date")
                if any(previous[key] != row[key] for key in identity):
                    raise EquityHistoryIdentityError("weekly correction identity diverged")
                if revalidated:
                    selected[coordinate] = row
                continue
            values = (
                "security_id", "ticker", "session_date", "source_kind",
                "open_price", "high_price", "low_price", "close_price",
                "volume", "vwap", "transaction_count", "payload_sha256",
            )
            if any(previous[key] != row[key] for key in values):
                raise EquityHistoryIdentityError(
                    "Equity history coordinate has divergent sources"
                )
            if UUID(str(previous["cohort_id"])) == cohort_id:
                continue
        selected[coordinate] = row
    return EquityHistoryRead(
        rows=tuple(selected[key] for key in sorted(selected)),
        binding_sha256=(
            None if not binding_hashes else binding_hashes[0]
            if len(binding_hashes) == 1
            else canonical_sha256({"binding_chain": binding_hashes})
        ),
    )
