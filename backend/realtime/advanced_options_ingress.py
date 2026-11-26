"""Provider-free P3A contracts for Advanced Options ingress and journals."""
from __future__ import annotations

from decimal import Decimal
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Callable, Mapping, Sequence
from uuid import NAMESPACE_URL, UUID, uuid5

from .advanced_equity_ingress import (
    AdvancedJournalProgress,
    AdvancedJournalPump,
)
from .advanced_ingress_plan import (
    ADVANCED_OPTIONS_INGRESS_CHANNEL,
    ADVANCED_OPTIONS_INGRESS_FEED,
    AdvancedStreamAuthorization,
)
from .advanced_ingress_runtime_profile import (
    AdvancedIngressRuntimeProfile,
)
from .advanced_journal_registry import (
    AdvancedJournalRegistration,
    build_advanced_journal_registration,
    resolve_registered_journal_path,
)
from .advanced_options_control_plane import (
    AdvancedOptionsControlPlanePlan,
)
from .buffer import RawMessageBuffer
from .contracts import (
    AssetClass,
    MarketChannel,
    MarketFeed,
    canonical_sha256,
)
from .journal import (
    NormalizedJournalRecord,
    RawJournalReader,
    RawJournalRecord,
)
from .normalizer import InstrumentAdmission
from .option_source_flow import OptionSourceFlowIdentity


ADVANCED_OPTIONS_JOURNAL_CHANNELS = frozenset({
    MarketChannel.TRADE,
    MarketChannel.QUOTE,
})
ADVANCED_OPTIONS_JOURNAL_STATUSES = frozenset({
    "WRITING",
    "DRAINING",
    "DRAINED",
})
# Far above any configured ceiling; only ids derived from the bound session match.
_MAXIMUM_DERIVED_CONNECTION_ATTEMPTS = 256


# --- G102 R100c unique attempt ids (Nov 22 2026). Attempt N streams under uuid5(bound session, "connection-attempt:N")
# (reuse 0, today's id). When the attempt counter was set back (Nov 18) that id can already hold committed messages and
# the journal refuses the new message 0. With REALTIME_V3_ACQUISITION_UNIQUE_ATTEMPT_IDS=ON the acquisition then
# streams attempt N under the first id of this series that the journal does not hold yet:
#   reuse 0: "connection-attempt:N"            (today's id, still used whenever it is unused in the journal)
#   reuse k: "connection-attempt:N:reuse:k"    for k = 1..MAXIMUM_ATTEMPT_ID_REUSE
# Readers have NO switch: they accept the whole series always, so acquisition and readers cannot disagree. Every id
# is still uuid5 under a bound session, so only ids derived from the bound session match (as before); with the
# acquisition switch OFF no reuse id is ever written and the wider set changes no read.
MAXIMUM_ATTEMPT_ID_REUSE = 8


def attempt_stream_session_id(
    stream_session_id: UUID,
    attempt: int,
    reuse: int = 0,
) -> UUID:
    """The stream session id of connection attempt `attempt`; `reuse` 0 is the id used since the first version."""
    if (
        type(attempt) is not int
        or attempt <= 0
        or type(reuse) is not int
        or not 0 <= reuse <= MAXIMUM_ATTEMPT_ID_REUSE
    ):
        raise ValueError("Advanced Options connection attempt id is invalid")
    if reuse == 0:
        return uuid5(stream_session_id, f"connection-attempt:{attempt}")
    return uuid5(
        stream_session_id,
        f"connection-attempt:{attempt}:reuse:{reuse}",
    )


@lru_cache(maxsize=8)
def _journal_session_ids(
    stream_session_ids: tuple[UUID, ...],
) -> frozenset[UUID]:
    """The bound sessions and the per-attempt ids acquisition derives from them (R100c: every reuse of each)."""
    return frozenset(stream_session_ids) | frozenset(
        attempt_stream_session_id(session_id, attempt, reuse)
        for session_id in stream_session_ids
        for attempt in range(1, _MAXIMUM_DERIVED_CONNECTION_ATTEMPTS + 1)
        for reuse in range(MAXIMUM_ATTEMPT_ID_REUSE + 1)
    )


@dataclass(frozen=True, slots=True)
class AdvancedOptionsControllerPlan:
    controller_plan_id: UUID
    controller_plan_sha256: str
    control_plane_plan_id: UUID
    authorization_id: UUID
    runtime_profile_sha256: str
    journal_generation: UUID
    stream_session_id: UUID
    source_flow_id: UUID
    cohort_id: UUID
    manifest_id: UUID
    runtime_authorized: bool = False
    service_start_authorized: bool = False
    publication_authorized: bool = False

    @property
    def can_start(self) -> bool:
        return (
            self.runtime_authorized
            and self.service_start_authorized
        )

    @property
    def can_publish(self) -> bool:
        return self.publication_authorized


def build_advanced_options_journal_registration(
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    root: Path,
    path: Path,
    stream_session_id: UUID,
    owner_epoch: int,
    normalizer_version: str,
    shard_ids: tuple[int, ...],
    shard_map_sha256: str,
) -> AdvancedJournalRegistration:
    if not isinstance(control_plane, AdvancedOptionsControlPlanePlan):
        raise TypeError("Advanced Options control plane is invalid")
    if (
        not control_plane.capability_only
        or stream_session_id
        not in control_plane.source_flow.stream_session_ids
    ):
        raise ValueError(
            "Advanced Options journal registration changed source scope"
        )
    return build_advanced_journal_registration(
        root=root,
        path=path,
        journal_generation=control_plane.source_flow.journal_generation,
        plan_id=control_plane.plan_id,
        stream_session_id=stream_session_id,
        cohort_id=control_plane.cohort_id,
        manifest_id=control_plane.manifest_id,
        session_date=control_plane.session_date,
        owner_epoch=owner_epoch,
        normalizer_version=normalizer_version,
        shard_ids=shard_ids,
        shard_map_sha256=shard_map_sha256,
    )


def build_advanced_options_controller_plan(
    *,
    control_plane: AdvancedOptionsControlPlanePlan,
    authorization: AdvancedStreamAuthorization,
    runtime_profile: AdvancedIngressRuntimeProfile,
    journal_registration: AdvancedJournalRegistration,
) -> AdvancedOptionsControllerPlan:
    if not isinstance(control_plane, AdvancedOptionsControlPlanePlan):
        raise TypeError("Advanced Options control plane is invalid")
    if not control_plane.capability_only:
        raise ValueError(
            "Advanced Options controller requires capability-only P1 scope"
        )
    if (
        not isinstance(authorization, AdvancedStreamAuthorization)
        or authorization.status != "READY"
        or authorization.feed != ADVANCED_OPTIONS_INGRESS_FEED
        or authorization.channel != ADVANCED_OPTIONS_INGRESS_CHANNEL
    ):
        raise ValueError(
            "Advanced Options controller authorization must be exact OPTIONS T/Q"
        )
    target = len(control_plane.universe.equity_tickers)
    if (
        target not in authorization.allowed_universe_targets
        or not authorization.valid_from
        <= control_plane.session_date
        <= authorization.valid_through
        or control_plane.socket_budget.stream_sessions
        > authorization.maximum_budgets.stream_sessions
        or control_plane.socket_budget.connection_attempts
        > authorization.maximum_budgets.connection_attempts
        or control_plane.socket_budget.decoded_bytes
        > authorization.maximum_budgets.decoded_bytes
    ):
        raise ValueError(
            "Advanced Options controller exceeds standing authorization"
        )
    if (
        not isinstance(runtime_profile, AdvancedIngressRuntimeProfile)
        or runtime_profile.provider_tier != "MASSIVE_ADVANCED"
        or runtime_profile.feed != ADVANCED_OPTIONS_INGRESS_FEED
        or runtime_profile.channels != ("T", "Q")
        or runtime_profile.universe_target != target
    ):
        raise ValueError(
            "Advanced Options controller runtime profile must be exact T/Q"
        )
    if not isinstance(journal_registration, AdvancedJournalRegistration):
        raise TypeError("Advanced Options journal registration is invalid")
    source_flow = control_plane.source_flow
    if (
        journal_registration.status != "REGISTERED"
        or journal_registration.plan_id != control_plane.plan_id
        or journal_registration.cohort_id != control_plane.cohort_id
        or journal_registration.manifest_id != control_plane.manifest_id
        or journal_registration.session_date != control_plane.session_date
        or journal_registration.journal_generation
        != source_flow.journal_generation
        or journal_registration.stream_session_id
        not in source_flow.stream_session_ids
    ):
        raise ValueError(
            "Advanced Options journal registration changed control-plane scope"
        )
    identity = {
        "contract": "advanced-options-controller-plan-v1",
        "control_plane_plan_id": control_plane.plan_id,
        "control_plane_sha256": control_plane.plan_sha256,
        "authorization_id": authorization.authorization_id,
        "authorization_scope_sha256": authorization.scope_sha256,
        "runtime_profile_sha256": runtime_profile.sha256,
        "runtime_configuration_sha256": (
            runtime_profile.configuration_sha256(
                authorization.runtime_policy_sha256
            )
        ),
        "journal_metadata_sha256": journal_registration.metadata_sha256,
        "source_flow_sha256": source_flow.source_flow_sha256,
        "runtime_authorized": False,
        "service_start_authorized": False,
        "publication_authorized": False,
    }
    plan_sha256 = canonical_sha256(identity)
    return AdvancedOptionsControllerPlan(
        controller_plan_id=uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-controller:{plan_sha256}",
        ),
        controller_plan_sha256=plan_sha256,
        control_plane_plan_id=control_plane.plan_id,
        authorization_id=authorization.authorization_id,
        runtime_profile_sha256=runtime_profile.sha256,
        journal_generation=journal_registration.journal_generation,
        stream_session_id=journal_registration.stream_session_id,
        source_flow_id=source_flow.source_flow_id,
        cohort_id=control_plane.cohort_id,
        manifest_id=control_plane.manifest_id,
    )


class AdvancedOptionsJournalPump(AdvancedJournalPump):
    def __init__(
        self,
        buffer: RawMessageBuffer,
        journal_path: Path,
        journal_generation: UUID,
        admissions: Mapping[str, InstrumentAdmission],
        *,
        maximum_batch_messages: int,
        maximum_batch_bytes: int,
        on_progress: Callable[[AdvancedJournalProgress], None] | None = None,
    ) -> None:
        super().__init__(
            buffer,
            journal_path,
            journal_generation,
            admissions,
            feed=MarketFeed.OPTIONS,
            channels=ADVANCED_OPTIONS_JOURNAL_CHANNELS,
            maximum_batch_messages=maximum_batch_messages,
            maximum_batch_bytes=maximum_batch_bytes,
            on_progress=on_progress,
        )


# The journal's own event-time parser, so the router view's times equal the full read's.
from .journal import _parse_stamp as _router_view_stamp  # noqa: E402


class AdvancedOptionsJournalSource:
    def __init__(
        self,
        *,
        root: Path,
        registration: AdvancedJournalRegistration,
        source_flow: OptionSourceFlowIdentity,
        reader_factory: Callable[[Path], RawJournalReader] = RawJournalReader,
    ) -> None:
        if not isinstance(registration, AdvancedJournalRegistration):
            raise TypeError("Advanced Options journal registration is invalid")
        if not isinstance(source_flow, OptionSourceFlowIdentity):
            raise TypeError("Advanced Options source-flow identity is invalid")
        if registration.status not in ADVANCED_OPTIONS_JOURNAL_STATUSES:
            raise ValueError(
                "Advanced Options journal is not admitted for consumption"
            )
        if (
            registration.journal_generation
            != source_flow.journal_generation
            or registration.stream_session_id
            not in source_flow.stream_session_ids
        ):
            raise ValueError(
                "Advanced Options journal source changed source-flow identity"
            )
        if not callable(reader_factory):
            raise TypeError("Advanced Options journal reader factory is invalid")
        self.registration = registration
        self.source_flow = source_flow
        self.path = resolve_registered_journal_path(
            root,
            registration.relative_path,
        )
        self._reader = reader_factory(self.path)
        self.generation = registration.journal_generation
        self._maximum_raw_offset: int | None = None
        self._maximum_event_offset: int | None = None

    def set_read_limits(
        self,
        *,
        raw_offset: int | None,
        event_offset: int | None,
    ) -> None:
        for value, name in (
            (raw_offset, "raw_offset"),
            (event_offset, "event_offset"),
        ):
            if value is not None and (
                type(value) is not int or value < 0
            ):
                raise ValueError(
                    f"Advanced Options {name} read limit is invalid"
                )
        self._maximum_raw_offset = raw_offset
        self._maximum_event_offset = event_offset

    def _read_bound(self, name: str, value: int | None) -> dict[str, int]:
        """G102 R103: a fast reader (the flow and market-state roles, `journal.use_journal_fast_read`) applies the hold
        limit in its query, so a consumer held at a window barrier stops reading (and dropping) rows past it. Any other
        reader, or one without the attribute (test doubles), reads unbounded and the filter below keeps the same
        prefix."""
        if value is None or getattr(self._reader, "fast_read", False) is not True:
            return {}
        return {name: value}

    def read_normalized_shard_after(
        self,
        event_offset: int,
        *,
        shard_id: int,
        limit: int = 1000,
    ) -> tuple[Sequence[NormalizedJournalRecord], int]:
        """Nov 24 (REALTIME_V3_MARKET_STATE_SHARD_PROCESSES): `read_normalized_after` for ONE shard's records, with
        the offset scanned through (see `RawJournalReader.read_normalized_shard_after`). The hold limit bounds both.
        Every record passes the same identity checks; a scanned-through offset past the durable offset of a draining
        journal is refused as a record past it is."""
        records, scanned_through = self._reader.read_normalized_shard_after(
            event_offset,
            shard_id=shard_id,
            limit=limit,
            maximum_event_offset=self._maximum_event_offset,
        )
        previous = event_offset
        session_ids = _journal_session_ids(self.source_flow.stream_session_ids)
        for record in records:
            if (
                record.event_offset <= previous
                or record.event_offset > scanned_through
                or record.shard_id != shard_id
                or record.journal_generation != self.generation
                or record.stream_session_id not in session_ids
                or record.normalizer_version
                != self.registration.normalizer_version
                or record.asset_class is not AssetClass.OPTION
                or record.event_kind
                not in ADVANCED_OPTIONS_JOURNAL_CHANNELS
            ):
                raise ValueError(
                    "Advanced Options normalized source identity mismatch"
                )
            previous = record.event_offset
        if scanned_through < previous or (
            self._maximum_event_offset is not None
            and scanned_through > max(self._maximum_event_offset, event_offset)
        ):
            raise ValueError(
                "Advanced Options shard read scanned past its bound"
            )
        if (
            self.registration.status in {"DRAINING", "DRAINED"}
            and scanned_through > event_offset
            and scanned_through
            > self.registration.normalized_committed_offset
        ):
            raise ValueError(
                "Advanced Options normalized source exceeds durable offset"
            )
        return tuple(
            replace(
                record,
                stream_session_id=self.registration.stream_session_id,
            )
            for record in records
        ), scanned_through

    def read_normalized_router_view_after(
        self,
        event_offset: int,
        *,
        limit: int = 1000,
    ) -> Sequence[NormalizedJournalRecord]:
        """Nov 24 (REALTIME_V3_MARKET_STATE_ROUTER_READ=LEAN): the events `read_normalized_after` returns, for the
        detector router ONLY: each record carries the six fields the router reads (event_offset, provider_symbol,
        event_kind, event_at, size, details_json) and the normalizer version; every other field is None. The same
        events, order, hold limit and identity checks (generation, stream session, normalizer, asset class, channel,
        durable offset) as the full read; the generation and session are compared as stored text, without building
        a UUID per row. Never hand these records to anything but the router."""
        rows = self._reader.read_normalized_router_rows_after(
            event_offset,
            limit=limit,
            maximum_event_offset=self._maximum_event_offset,
        )
        generation = str(self.generation)
        sessions = {
            str(value)
            for value in _journal_session_ids(self.source_flow.stream_session_ids)
        }
        version = self.registration.normalizer_version
        option = AssetClass.OPTION.value
        channels = {
            channel.value: channel
            for channel in ADVANCED_OPTIONS_JOURNAL_CHANNELS
        }
        draining = self.registration.status in {"DRAINING", "DRAINED"}
        durable = self.registration.normalized_committed_offset
        record = NormalizedJournalRecord
        records = []
        append = records.append
        previous = event_offset
        last_text = None
        event_at = None
        for (
            offset, provider_symbol, kind_text, event_text, size_text, details_json, normalizer_version,
            asset_class_text, generation_text, session_text,
        ) in rows:
            kind = channels.get(kind_text)
            if (
                offset <= previous
                or generation_text != generation
                or session_text not in sessions
                or normalizer_version != version
                or asset_class_text != option
                or kind is None
            ):
                raise ValueError(
                    "Advanced Options normalized source identity mismatch"
                )
            if draining and offset > durable:
                raise ValueError(
                    "Advanced Options normalized source exceeds durable offset"
                )
            previous = offset
            if event_text != last_text:
                event_at, last_text = _router_view_stamp(event_text), event_text
            append(record(
                offset, None, None, normalizer_version, None, None, None, provider_symbol, None, None, None, kind,
                None, None, None, None, event_at, None,
                Decimal(size_text) if size_text else None,
                None, None, None, None, None, None, None, None, details_json, None, None, None,
            ))
        return tuple(records)

    def registered_session_id(self, stream_session_id: UUID) -> UUID:
        """rt.stream_sessions holds the one bound session; the journal names each attempt."""
        if stream_session_id not in _journal_session_ids(
            self.source_flow.stream_session_ids
        ):
            raise ValueError(
                "Advanced Options journal session is not bound to this source"
            )
        return self.registration.stream_session_id

    def last_offset(self) -> int:
        if self._maximum_raw_offset is None:
            return self.registration.raw_committed_offset
        return min(
            self.registration.raw_committed_offset,
            self._maximum_raw_offset,
        )

    def last_event_offset(self) -> int:
        if self._maximum_event_offset is None:
            return self.registration.normalized_committed_offset
        return min(
            self.registration.normalized_committed_offset,
            self._maximum_event_offset,
        )

    def read_after(
        self,
        raw_offset: int,
        *,
        limit: int = 1000,
    ) -> Sequence[RawJournalRecord]:
        records = tuple(
            record
            for record in self._reader.read_after(
                raw_offset,
                limit=limit,
                **self._read_bound("maximum_raw_offset", self._maximum_raw_offset),
            )
            if (
                self._maximum_raw_offset is None
                or record.raw_offset <= self._maximum_raw_offset
            )
        )
        previous = raw_offset
        session_ids = _journal_session_ids(self.source_flow.stream_session_ids)
        for record in records:
            if (
                record.raw_offset <= previous
                or record.generation != self.generation
                or record.stream_session_id not in session_ids
                or record.feed is not MarketFeed.OPTIONS
            ):
                raise ValueError(
                    "Advanced Options journal source identity mismatch"
                )
            if (
                self.registration.status in {"DRAINING", "DRAINED"}
                and record.raw_offset
                > self.registration.raw_committed_offset
            ):
                raise ValueError(
                    "Advanced Options source exceeds registered durable offset"
                )
            previous = record.raw_offset
        return records

    def read_normalized_after(
        self,
        event_offset: int,
        *,
        limit: int = 1000,
    ) -> Sequence[NormalizedJournalRecord]:
        records = tuple(
            record
            for record in self._reader.read_normalized_after(
                event_offset,
                limit=limit,
                **self._read_bound("maximum_event_offset", self._maximum_event_offset),
            )
            if (
                self._maximum_event_offset is None
                or record.event_offset <= self._maximum_event_offset
            )
        )
        previous = event_offset
        session_ids = _journal_session_ids(self.source_flow.stream_session_ids)
        for record in records:
            if (
                record.event_offset <= previous
                or record.journal_generation != self.generation
                or record.stream_session_id not in session_ids
                or record.normalizer_version
                != self.registration.normalizer_version
                or record.asset_class is not AssetClass.OPTION
                or record.event_kind
                not in ADVANCED_OPTIONS_JOURNAL_CHANNELS
            ):
                raise ValueError(
                    "Advanced Options normalized source identity mismatch"
                )
            if (
                self.registration.status in {"DRAINING", "DRAINED"}
                and record.event_offset
                > self.registration.normalized_committed_offset
            ):
                raise ValueError(
                    "Advanced Options normalized source exceeds durable offset"
                )
            previous = record.event_offset
        # Market state stores this id under a foreign key to the registered session.
        # Raw records keep the per-attempt id, which flow reads as a reconnect.
        return tuple(
            replace(
                record,
                stream_session_id=self.registration.stream_session_id,
            )
            for record in records
        )
