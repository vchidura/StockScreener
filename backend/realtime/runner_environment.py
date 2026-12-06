"""Per-process state shared by the V2 stage runners."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING
from uuid import UUID

from .contracts import UniverseManifest
from .database_access_v2 import V2ConnectionProvider
from .screening_delta_loader import ScreeningInputLoader
from .ticker_projection import TickerProjectionState

if TYPE_CHECKING:
    from options.config import FlowStrategyPolicy

    from .acquisition_producer import DeveloperAcquisitionSource
    from .advanced_options_flow_policy import (
        AdvancedOptionsContractScope,
        AdvancedOptionsFlowPolicy,
    )
    from .advanced_options_provider_contract import (
        AdvancedOptionsExchangeReference,
    )
    from .option_flow.conditions import ConditionSemantics
    from .option_flow.consumer import OptionFlowSource
    from .option_flow.labels import PriorOpenInterest
    from .reference_service import ReferenceSeedService
    from .stage_orchestrator import StageContext
    from .stage_runners_options import (
        OptionsAcquireResult,
        OptionsAdmissionResult,
        OptionsFlowSettings,
        OptionsFlowState,
        OptionsPublisherStageResult,
        OptionsReferenceStageResult,
        OptionsReceiptStageResult,
    )


@dataclass(frozen=True, slots=True)
class StockAlertProjectionRequest:
    """Exact V3 input boundary a retained Stock Alerts result must match."""

    cohort_id: UUID
    window_id: UUID
    input_receipt_id: UUID
    cutoff: datetime
    input_sha256: str
    known_by: datetime

    def __post_init__(self) -> None:
        for name in ("cutoff", "known_by"):
            value = getattr(self, name)
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError(f"Stock Alert {name} must be timezone-aware")
            object.__setattr__(self, name, value.astimezone(timezone.utc))
        if self.known_by < self.cutoff:
            raise ValueError("Stock Alert known-by cannot precede the cutoff")
        if len(self.input_sha256) != 64 or any(
            character not in "0123456789abcdef"
            for character in self.input_sha256
        ):
            raise ValueError("Stock Alert input identity must be SHA-256")


def _new_options_flow_state() -> OptionsFlowState:
    from .stage_runners_options import OptionsFlowState

    return OptionsFlowState()


class CycleHandoff:
    """Bounded in-process hand-off of a computed ticker cycle from EQUITY_EVIDENCE to PORTAL_PUBLISH.

    Both stages normally run in the same process and principal lane, so the compute result need not be
    recomputed. It is an optimization, never a source of truth: when nothing is found (restart between
    the stages, or an eviction) PORTAL_PUBLISH rebuilds the cycle from durable rows and checks it against
    the EQUITY_CYCLE receipt. At most `capacity`
    cycles are retained, so memory does not grow when publication falls behind."""

    def __init__(self, capacity: int = 2) -> None:
        if capacity < 1:
            raise ValueError("handoff capacity must be positive")
        self._capacity = capacity
        self._items: OrderedDict[tuple[UUID, datetime], object] = OrderedDict()
        self._lock = threading.Lock()

    def put(self, cohort_id: UUID, cutoff: datetime, cycle: object) -> None:
        with self._lock:
            self._items[(cohort_id, cutoff)] = cycle
            while len(self._items) > self._capacity:
                self._items.popitem(last=False)

    def peek(self, cohort_id: UUID, cutoff: datetime) -> object | None:
        with self._lock:
            return self._items.get((cohort_id, cutoff))

    def discard(self, cohort_id: UUID, cutoff: datetime) -> None:
        with self._lock:
            self._items.pop((cohort_id, cutoff), None)

    def __len__(self) -> int:
        return len(self._items)


@dataclass(slots=True)
class RunnerEnvironment:
    """What a runner factory may use: the shared database provider and per-process state.

    The provider-facing sources are injected, never constructed by a runner: REFERENCE and
    EQUITY_INGEST fail closed (blocked, no provider call) while theirs is None. `universe` is the
    reviewed universe both stages work on; `reference_scope` selects the rt.seed_current pointer.

    OPTIONS_FLOW is injected the same way and fails closed without them: `options_flow_source` (the
    journal read protocol, a local mock in tests), `options_flow_semantics` (must be a pinned live capture;
    the synthetic fixture is refused), `options_flow_policy` (FlowStrategyPolicy), optionally
    `options_flow_settings`, `options_flow_advanced_policy`, `options_flow_contract_scope`,
    `options_flow_oi_loader` (default: ref.oi_baselines) and the bounded-slice
    `options_flow_clock` (monotonic seconds). A registered Advanced source also carries its immutable
    `OptionSourceFlowIdentity`; legacy local fixtures without one remain v1 lineage.
    `options_flow_state` holds the live engine session and the divergence quarantine."""

    database: V2ConnectionProvider | None
    build_id: str = "unversioned"
    ticker_state: TickerProjectionState = field(default_factory=TickerProjectionState)
    handoff: CycleHandoff = field(default_factory=CycleHandoff)
    screening_loader: ScreeningInputLoader | None = field(default_factory=ScreeningInputLoader)
    stock_alert_projection_loader: Callable[[StockAlertProjectionRequest], Mapping[str, object]] | None = None
    reference_service: ReferenceSeedService | None = None
    equity_source: DeveloperAcquisitionSource | None = None
    universe: UniverseManifest | None = None
    reference_scope: str = "MARKET_REFERENCES"
    input_known_by: datetime | None = None
    input_visibility_clock: Callable[[], datetime] = (
        lambda: datetime.now(timezone.utc)
    )
    allow_late_identity_continuity: bool = False
    options_flow_source: OptionFlowSource | None = None
    options_flow_semantics: ConditionSemantics | None = None
    options_flow_policy: FlowStrategyPolicy | None = None
    options_flow_settings: OptionsFlowSettings | None = None
    options_flow_advanced_policy: AdvancedOptionsFlowPolicy | None = None
    options_flow_contract_scope: AdvancedOptionsContractScope | None = None
    options_flow_exchange_reference: AdvancedOptionsExchangeReference | None = None
    options_flow_oi_loader: Callable[[StageContext, date], Mapping[str, PriorOpenInterest]] | None = None
    options_flow_clock: Callable[[], float] = time.monotonic
    options_flow_state: OptionsFlowState = field(default_factory=_new_options_flow_state)
    options_acquire_action: Callable[[StageContext], OptionsAcquireResult] | None = None
    options_admission_action: Callable[[StageContext], OptionsAdmissionResult] | None = None
    options_reference_action: Callable[[StageContext], OptionsReferenceStageResult] | None = None
    options_input_gate_action: Callable[[StageContext], OptionsReceiptStageResult] | None = None
    options_cycle_action: Callable[[StageContext], OptionsReceiptStageResult] | None = None
    options_projection_action: Callable[[StageContext], OptionsReceiptStageResult] | None = None
    options_publish_action: Callable[[StageContext], OptionsPublisherStageResult] | None = None
    # A long-running service sets `freeze_heap`: after the first successful ticker cycle the primed state is
    # moved out of the cyclic collector's view (gc.freeze), so later gen-2 collections skip the retained bars.
    freeze_heap: bool = False
    heap_frozen: bool = False
    # Whether PORTAL_PUBLISH rebuilds the Dashboard in this window (G85). The session close always does. A window
    # that skips it leaves the previous Dashboard in place: a release carries forward entries it does not republish.
    dashboard_due: bool = True
    # None preserves the legacy cutoff-derived close. False is the ON-mode 4:00 PM
    # ordinary window; True is the separate RECORD/ON session-close run.
    session_close_work: bool | None = None
    # RECORD performs the full projection without writing projection products.
    record_only: bool = False

    def known_by(self, window) -> datetime:
        value = (
            self.input_known_by
            if self.input_known_by is not None
            else self.input_visibility_clock()
        )
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("runner input visibility clock must be timezone-aware")
        known_by = value.astimezone(timezone.utc)
        if known_by < window.cutoff:
            raise ValueError("runner input visibility clock cannot precede the cutoff")
        return known_by
