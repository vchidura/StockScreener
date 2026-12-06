"""Automatic C8 Options preparation using stored Equity context."""
from __future__ import annotations

import json
import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

from psycopg2.extras import Json, RealDictCursor
from dataclasses import replace

from options.calendar import OptionExchangeCalendar
from options.config import load_valuation_policy
from options.data.polygon_http import SingleAttemptPolygonHttpTransport

from scripts.apply_advanced_options_p8_catalog_hydration import (
    _current_rows,
    _diff,
    _entries,
    apply_manifest_cursor,
)
from scripts.apply_advanced_options_v3_pre_session_capture import (
    _hydration_manifest,
)
from scripts.prepare_advanced_options_v3_pre_session import (
    _PostgresSelectionSpots,
    _activity_candidate,
    _expiry_calendar_evidence,
)
from scripts.run_advanced_options_v3_market_loop import (
    _prepare_session_authority,
)

from .acquisition_ledger import ProviderRequestLane
from .advanced_options_acquisition_runtime import (
    acquisition_binding_payload,
    build_acquisition_binding,
)
from .advanced_options_control_plane import (
    ADVANCED_OPTIONS_REST_LANES,
    AdvancedOptionsSocketBudget,
    advanced_options_history_binding_payload,
    advanced_options_market_universe,
    build_advanced_options_history_binding,
)
from .advanced_options_flow_policy import (
    load_advanced_options_flow_policy,
)
from .advanced_options_activity_momentum_c6 import (
    ACTIVITY_MOMENTUM_PROFILE_VERSION,
    LEGACY_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    SUCCESSOR_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    V4_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    activity_momentum_allocation_from_payload,
    activity_momentum_allocation_payload,
    allocate_activity_momentum,
    c6_coverage_from_activity_allocation,
    c6_members_from_activity_allocation,
    load_activity_momentum_profile,
    resolve_activity_momentum_selection,
)
from .advanced_options_slot_side_balance import (
    SlotSideBalanceMode,
    allocate_with_side_balance,
    parse_slot_side_balance_mode,
)
from .advanced_options_fast_preparation import FAST_PREPARATION_WORKERS
from .advanced_options_slot_selection import (
    ZeroDTESelectionAnchorMode,
    allocate_with_slot_selection,
    load_previous_session_chain,
    prepare_zero_dte_selection_anchor,
    record_zero_dte_selection_anchor,
)
from .advanced_options_stock_same_day import (
    STOCK_SAME_DAY_SETTING,
    StockSameDayMode,
    allocate_with_stock_same_day,
    parse_stock_same_day_mode,
)
from .advanced_options_same_day_admission import (
    SAME_DAY_ADMISSION_SETTING,
    SameDayAdmissionMode,
    allocate_with_same_day_admission,
    parse_same_day_admission_mode,
)
from .advanced_options_product_recognition import record_product_recognition
from .advanced_options_lifecycle import (
    AdvancedOptionsPreparationClaim,
    AdvancedOptionsPreparationExecutor,
    AdvancedOptionsPreparationProviderFailed,
    AdvancedOptionsPreparationRefreshRequired,
    AdvancedOptionsPreparationRetryable,
    AdvancedOptionsPreparationTerminal,
    AdvancedOptionsProviderRequestAttempt,
    AdvancedOptionsProviderRequestPlan,
    AdvancedOptionsProviderRequestResult,
    AdvancedOptionsStageProviderBudget,
    AdvancedOptionsStageResult,
)
from .advanced_options_p7_selection import P7TransportSelectionPolicy
from .advanced_options_p8_selection_source import (
    MassiveAdvancedOptionsSelectionSource,
    P8SelectionNoUsableContracts,
    SEALED_CAPTURE_EXACT_FOUR_PROFILE,
    SEALED_CAPTURE_GENERALIZED_C6_PROFILE,
    p8_activity_selection_capture_from_sealed,
)
from .advanced_options_reference_producer import (
    load_opening_reference_inputs_cursor,
)
from .equity_history import (
    EquityHistoryIdentityError,
    equity_history_coordinates,
    load_equity_history_cursor,
)
from .advanced_options_reference_repository import (
    decode_advanced_options_reference_state,
    persist_advanced_options_reference_state_cursor,
)
from .advanced_options_reference_state import (
    AdvancedOptionsOpenInterestReference,
    ReferenceAvailability,
    build_advanced_options_reference_state,
)
from .advanced_options_selection_c6 import (
    C6ConnectionCapacity,
    C6ReadinessState,
    C6SelectionMember,
    C6UnderlyingReadiness,
    OptionSide,
    build_c6_selection_plan,
    load_advanced_options_selection_c6_policy,
    load_strategy_policy_identity,
)
from .advanced_options_service import OPTIONS_V3_STAGE_ORDER
from .advanced_options_session_state import (
    PostgresContinuousSessionStateRepository,
)
from .advanced_options_v3_authority import (
    AdvancedOptionsAuthorityBundle,
    OpeningOpenInterestEvidence,
    OpeningReferenceEvidence,
    _opening_admission,
    advanced_options_authority_bundle_payload,
    build_opening_subscription_readiness,
    build_session_acquisition_authorization,
    prospective_opening_admission_payload,
)
from .contracts import UniverseManifest, canonical_sha256
from .fault_journal import emit_fault
from .preflight import ProviderTier, TierState
from .tier_cohort import (
    TierCohortBinding,
    persist_tier_cohort_binding_cursor,
    product_capabilities,
    product_disabled_detectors,
)
from .database_access_v2 import APP_ROLE, V2ConnectionProvider
from .option_source_flow import persist_option_flow_policy_cursor
from .provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
    MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
    ProviderBudgetScope,
)
from .reference_repository import persist_reference_facts_cursor
from .reference_facts import (
    ReferenceFact,
    ReferenceFactRelation,
)
from .reference_seed import ReferenceKind
from .stage_graph import STAGE_CATALOG_VERSION_V5
from .transient_retry import retry_transient
from .option_slot_set import (
    MarketChannel,
    SlotSetKind,
    SlotSetMember,
    SlotSetPurpose,
    SlotSetVersion,
)


UTC = timezone.utc
_C6_STRATEGY_POLICY_PATH = (
    Path(__file__).resolve().parents[1]
    / "options"
    / "policies"
    / "strategy_o3_credit_v2.json"
)
_C8_MODEL_BUNDLE_SHA256 = canonical_sha256({"model": "C8_OPTIONS_V3"})
_C8_VALUATION_POLICY_SHA256 = load_valuation_policy(
    Path(__file__).resolve().parents[1]
    / "options" / "policies" / "valuation_advanced_nbbo_v1.json"
).policy_sha256


def c8_options_tier_binding(*, cohort_id, profile_id, manifest_sha256, effective_at):
    """The MASSIVE_ADVANCED tier binding of a V3 Options (C8) cohort."""
    tier = ProviderTier.MASSIVE_ADVANCED
    return TierCohortBinding(
        cohort_id=cohort_id,
        profile_id=profile_id,
        provider_tier=tier,
        ready_state=TierState.ADVANCED_READY,
        source_manifest_sha256=manifest_sha256,
        valuation_policy_sha256=_C8_VALUATION_POLICY_SHA256,
        capabilities=product_capabilities(tier, tier),
        disabled_detectors=product_disabled_detectors(tier, tier),
        effective_at=effective_at,
        stocks_tier=tier,
        options_tier=tier,
        options_enabled=True,
    )


_LOGGER = logging.getLogger(__name__)

# r207 small [1] (Dec 3 14:33:02 UTC: the lifecycle exited on a SerializationFailure, "canceled on identification as a
# pivot", in the activation's SERIALIZABLE prerequisites transaction while it read the Equity bar history; Docker
# restarted it and the same activation succeeded 4 s later). That transaction is one whole unit (the provider rolls it
# back on any error, a failed COMMIT included) with no provider work, so a serialization failure (40001) or a deadlock
# (40P01: the server aborts the whole transaction too) repeats it from the start with the same inputs, at most 3
# times, with a short jittered backoff, and only while the session's hard stop is ahead. Any other error, and the last
# conflict, is raised as before (the lifecycle marks the row RETRY and exits). Error path only: a first-attempt success
# runs the same statements once, as before.
ACTIVATION_CONFLICT_ATTEMPTS = 3
ACTIVATION_CONFLICT_BASE_DELAY_SECONDS = 0.25
ACTIVATION_CONFLICT_MAXIMUM_DELAY_SECONDS = 1.0
ACTIVATION_CONFLICT_SQLSTATES = frozenset({"40001", "40P01"})


def _activation_conflict_sqlstate(error: BaseException) -> str:
    return str(getattr(error, "pgcode", "") or "")


def _activation_conflict_wait(delay_seconds: float) -> None:
    """The backoff before an activation retry: the delay times a uniform 0.5-1.5 jitter (two lifecycles never retry
    in step)."""
    time.sleep(delay_seconds * random.uniform(0.5, 1.5))


# V4.1 rehearsal (Nov 13 03:59): the v3-family profiles (v3, v4) drop every 0-5 DTE candidate whose underlying has no
# supported last-trading convention (SHORT_EXPIRY_PRODUCT_CONVENTION_UNSUPPORTED); only the manual pre-session script
# took them (`--last-trading-convention`), so the scheduled preparation gave v4 no same-day, near or this-week contracts
# and treated the index ETFs as weekly products. Every configured underlying is a US-listed stock or ETF with standard
# PM-settled options (last trade at the 16:00 ET close): the profile's supported US_EQUITY_STANDARD_PM. An index
# product with other rules would need its own value (REALTIME_V3_OPTIONS_LAST_TRADING_CONVENTION, or per name
# UNDERLYING=CONVENTION pairs separated by commas).
LAST_TRADING_CONVENTION_SETTING = "REALTIME_V3_OPTIONS_LAST_TRADING_CONVENTION"
DEFAULT_LAST_TRADING_CONVENTION = "US_EQUITY_STANDARD_PM"


def scheduled_last_trading_conventions(underlyings, environment=None) -> dict[str, str]:
    import os

    raw = str((os.environ if environment is None else environment).get(
        LAST_TRADING_CONVENTION_SETTING, DEFAULT_LAST_TRADING_CONVENTION,
    )).strip().upper()
    names = sorted({str(value).strip().upper() for value in underlyings})
    if "=" not in raw:
        return {name: raw or DEFAULT_LAST_TRADING_CONVENTION for name in names}
    pairs = {}
    for item in raw.split(","):
        name, _, convention = item.partition("=")
        if name.strip() and convention.strip():
            pairs[name.strip()] = convention.strip()
    return {name: pairs.get(name, pairs.get("*", DEFAULT_LAST_TRADING_CONVENTION)) for name in names}


def _isolated_activity_candidates(
    rows,
    snapshots,
    *,
    session_date,
    observed_at,
    flow_policy,
    build=None,
):
    """R16 follow-up (INV-7): a contract the activity candidate refuses
    (Nov 10: a provider delta of 1.0000000000047) is left out of the
    allocation and logged with its reason, instead of failing every
    underlying's CAPACITY_SHARDS and restarting the lifecycle. Returns the
    kept candidates in row order."""
    build = _activity_candidate if build is None else build
    candidates = []
    rejected: dict[str, int] = {}
    examples: list[str] = []
    for row in rows:
        try:
            candidates.append(build(
                row,
                snapshots[row.contract_ticker],
                session_date=session_date,
                observed_at=observed_at,
                flow_policy=flow_policy,
            ))
        except (ArithmeticError, KeyError, TypeError, ValueError) as error:
            reason = type(error).__name__ + ": " + str(error)[:120]
            rejected[reason] = rejected.get(reason, 0) + 1
            if len(examples) < 10:
                examples.append(str(row.contract_ticker))
    if rejected:
        _LOGGER.warning(
            "advanced_options_activity_candidates_rejected session=%s "
            "kept=%d rejected=%d reasons=%s examples=%s",
            session_date,
            len(candidates),
            sum(rejected.values()),
            json.dumps(rejected, sort_keys=True),
            ",".join(examples),
        )
        # R21 (Nov 11): the fault journal records the isolated rows for offline follow-up.
        emit_fault(kind="ITEM_REJECTED", severity="RECOVERED", recoverable=True, action="LEFT_OUT_OF_ALLOCATION",
                   service="options-lifecycle", key="activity-candidate|" + ",".join(sorted(rejected)),
                   message=f"{sum(rejected.values())} activity candidates refused, {len(candidates)} kept",
                   context={"session": str(session_date), "reasons": rejected, "examples": examples})
    return tuple(candidates)


def _utc(value: datetime, name: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


class _FastPrepared:
    """G106 OP5: the read-only part of one claim, done ahead by a fast batch (`prepare_fast_batch`)."""

    __slots__ = ("claim", "source", "value", "error")

    def __init__(self, claim, source):
        self.claim = claim
        self.source = source
        self.value = None
        self.error = None


def _catalog_failure_reason(error: Exception) -> str:
    if isinstance(error, P8SelectionNoUsableContracts):
        return error.reason_code
    if isinstance(error, (ValueError, RuntimeError)):
        return f"{type(error).__name__}:{error}"
    return type(error).__name__


class PostgresAutomaticOptionsPreparationExecutor(
    AdvancedOptionsPreparationExecutor
):
    def __init__(
        self,
        provider: V2ConnectionProvider,
        *,
        api_key: str,
        backend_image_id: str,
        maximum_provider_requests_per_underlying: int = 4,
        maximum_decoded_bytes_per_underlying: int = 25_000_000,
        maximum_contracts_per_logical_shard: int = 250,
        admission_profile_version: str = (
            ACTIVITY_MOMENTUM_PROFILE_VERSION
        ),
        active_quote_contract_budget: int | None = None,
        per_underlying_contract_limit: int | None = None,
        measured_capacity_limit: int | None = None,
        effective_provider_project_ceiling: int | None = None,
        enabled_strategies: tuple[str, ...] = (),
        exact_four_compatibility: bool = False,
        capture_after_open_seconds: int | None = None,
        connection_attempt_ceiling: int = 12,
        decoded_message_ceiling: int = 1_000_000,
        decoded_byte_ceiling: int = 1_073_741_824,
        clock=lambda: datetime.now(UTC),
        selection_source_factory=None,
        combined_capture_factory=None,
        slot_side_balance: SlotSideBalanceMode | str = SlotSideBalanceMode.OFF,
        zero_dte_selection_anchor: ZeroDTESelectionAnchorMode | str = ZeroDTESelectionAnchorMode.OFF,
        stock_same_day: StockSameDayMode | str = StockSameDayMode.OFF,
        same_day_admission: SameDayAdmissionMode | str = SameDayAdmissionMode.OFF,
    ) -> None:
        # G106 AL8: REALTIME_V3_OPTIONS_SLOT_SIDE_BALANCE (OFF / RECORD / ON); anything else, or not OFF with a
        # non-v4 admission profile, refuses the configuration (the lifecycle service does not start).
        slot_side_balance = parse_slot_side_balance_mode(slot_side_balance)
        if (
            slot_side_balance is not SlotSideBalanceMode.OFF
            and admission_profile_version
            != V4_ACTIVITY_MOMENTUM_PROFILE_VERSION
        ):
            raise ValueError(
                "automatic Options preparation configuration is invalid: "
                "the slot side balance requires the v4 admission profile"
            )
        self._slot_side_balance = slot_side_balance
        # G106 AL11 (slot selection, policy v3) is permanent since r189 (was REALTIME_V3_OPTIONS_SLOT_SELECTION=ON,
        # REALTIME_V3_OPTIONS_SLOT_SELECTION_POLICY=v3): it runs in every v4 allocation, nothing to configure.
        zero_dte_selection_anchor = prepare_zero_dte_selection_anchor({
            "REALTIME_V3_0DTE_SELECTION_ANCHOR": (
                zero_dte_selection_anchor.value
                if isinstance(zero_dte_selection_anchor, ZeroDTESelectionAnchorMode)
                else zero_dte_selection_anchor
            )
        })
        if (
            zero_dte_selection_anchor is not ZeroDTESelectionAnchorMode.OFF
            and admission_profile_version != V4_ACTIVITY_MOMENTUM_PROFILE_VERSION
        ):
            raise ValueError(
                "automatic Options preparation configuration is invalid: "
                "REALTIME_V3_0DTE_SELECTION_ANCHOR requires the v4 admission profile"
            )
        self._zero_dte_selection_anchor = zero_dte_selection_anchor
        # G106 D5 follow-up: REALTIME_V3_OPTIONS_STOCK_SAME_DAY (OFF / RECORD / ON); anything else, or not OFF with a
        # non-v4 admission profile, refuses the configuration (the lifecycle service does not start).
        stock_same_day = parse_stock_same_day_mode(stock_same_day)
        if (
            stock_same_day is not StockSameDayMode.OFF
            and admission_profile_version
            != V4_ACTIVITY_MOMENTUM_PROFILE_VERSION
        ):
            raise ValueError(
                "automatic Options preparation configuration is invalid: "
                f"{STOCK_SAME_DAY_SETTING} requires the v4 admission profile"
            )
        self._stock_same_day = stock_same_day
        # G106 0DTE admission: REALTIME_V3_OPTIONS_SAME_DAY_ADMISSION (OFF / RECORD / ON); anything else, or not OFF
        # with a non-v4 admission profile, refuses the configuration (the lifecycle service does not start).
        same_day_admission = parse_same_day_admission_mode(same_day_admission)
        if (
            same_day_admission is not SameDayAdmissionMode.OFF
            and admission_profile_version
            != V4_ACTIVITY_MOMENTUM_PROFILE_VERSION
        ):
            raise ValueError(
                "automatic Options preparation configuration is invalid: "
                f"{SAME_DAY_ADMISSION_SETTING} requires the v4 admission profile"
            )
        self._same_day_admission = same_day_admission
        # G106 A3 (the holiday-week product recognition) is permanent since switch batch 2 (Nov 27 2026; was
        # REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION): it runs in every v4 allocation, nothing to configure.
        if (
            not isinstance(provider, V2ConnectionProvider)
            or not api_key.strip()
            or not backend_image_id.strip()
            or not 1 <= maximum_provider_requests_per_underlying <= 32
            or maximum_decoded_bytes_per_underlying <= 0
            or maximum_contracts_per_logical_shard <= 0
            or admission_profile_version
            not in {
                LEGACY_ACTIVITY_MOMENTUM_PROFILE_VERSION,
                ACTIVITY_MOMENTUM_PROFILE_VERSION,
                SUCCESSOR_ACTIVITY_MOMENTUM_PROFILE_VERSION,
                V4_ACTIVITY_MOMENTUM_PROFILE_VERSION,
            }
            or (
                exact_four_compatibility
                and admission_profile_version
                != LEGACY_ACTIVITY_MOMENTUM_PROFILE_VERSION
            )
            or type(connection_attempt_ceiling) is not int
            or connection_attempt_ceiling <= 0
            or type(decoded_message_ceiling) is not int
            or decoded_message_ceiling <= 0
            or type(decoded_byte_ceiling) is not int
            or decoded_byte_ceiling <= 0
        ):
            raise ValueError(
                "automatic Options preparation configuration is invalid"
            )
        self._provider = provider
        self._api_key = api_key.strip()
        self._backend_image_id = backend_image_id.strip()
        self._request_limit = maximum_provider_requests_per_underlying
        self._byte_limit = maximum_decoded_bytes_per_underlying
        self._capture_after_open_seconds = capture_after_open_seconds
        self._maximum_contracts_per_logical_shard = (
            maximum_contracts_per_logical_shard
        )
        self._admission_profile_version = admission_profile_version
        self._active_quote_contract_budget = (
            active_quote_contract_budget
        )
        self._per_underlying_contract_limit = (
            per_underlying_contract_limit
        )
        self._measured_capacity_limit = measured_capacity_limit
        self._effective_provider_project_ceiling = (
            effective_provider_project_ceiling
        )
        self._enabled_strategies = tuple(enabled_strategies)
        self._exact_four_compatibility = exact_four_compatibility
        self._connection_attempt_ceiling = connection_attempt_ceiling
        self._decoded_message_ceiling = decoded_message_ceiling
        self._decoded_byte_ceiling = decoded_byte_ceiling
        self._clock = clock
        self._selection_source_factory = selection_source_factory
        self._combined_capture_factory = combined_capture_factory
        self._catalog_capture = None
        # G106 OP5: what a fast batch prepared for its claims (always empty with the switch OFF).
        self._fast_prepared = {}

    def provider_attempts(
        self,
        claim: AdvancedOptionsPreparationClaim,
    ) -> tuple[AdvancedOptionsProviderRequestAttempt, ...] | None:
        """Exact requests of this claim's capture; None when unknowable."""
        if (
            self._catalog_capture is None
            or self._catalog_capture[0] is not claim
        ):
            return None
        attempts = getattr(
            self._catalog_capture[1],
            "provider_attempts",
            None,
        )
        if attempts is None:
            return None
        return tuple(
            AdvancedOptionsProviderRequestAttempt(
                row.http_status,
                row.response_bytes,
                row.row_count,
            )
            for row in attempts
        )

    def provider_budget(
        self,
        claim: AdvancedOptionsPreparationClaim,
    ) -> AdvancedOptionsStageProviderBudget | None:
        if claim.stage != "CATALOG_QUOTE":
            return None
        if not self._capture_is_open(claim):
            return None
        request_count = self._request_limit
        scope = ProviderBudgetScope(
            account_alias="MASSIVE_ADVANCED",
            session_date=claim.session_date,
            authorization_reference=(
                f"advanced-realtime-v3-options:{claim.revision_id}"
            ),
            provider_authorization_reference=(
                "advanced-realtime-v3-options-preparation"
            ),
            expected_cost="bounded Options catalog/quote preparation",
            request_ceiling=(
                self._request_limit
                * len(claim.option_underlyings)
                * 3
            ),
            decoded_byte_ceiling=(
                self._byte_limit
                * len(claim.option_underlyings)
                * 3
            ),
            account_request_ceiling=(
                MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING
            ),
            account_decoded_byte_ceiling=(
                MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING
            ),
            lanes=frozenset({ProviderRequestLane.OPTIONS_CHAIN}),
            authorized_until=(
                OptionExchangeCalendar("XNYS").session_close(
                    claim.session_date
                )
                + timedelta(minutes=5)
            ),
        )
        return AdvancedOptionsStageProviderBudget(
            scope,
            tuple(
                AdvancedOptionsProviderRequestPlan(
                    ProviderRequestLane.OPTIONS_CHAIN,
                    "OPTIONS_CHAIN_SNAPSHOT",
                    canonical_sha256({
                        "revision_id": claim.revision_id,
                        "ticker": claim.ticker,
                        "stage": claim.stage,
                        "slot": index,
                    }),
                    max(1, self._byte_limit // request_count),
                )
                for index in range(1, request_count + 1)
            ),
            underlying_request_ceiling=self._request_limit * 3,
        )

    def _source(self, claim):
        if self._selection_source_factory is not None:
            return self._selection_source_factory(claim)
        selection_policy = load_advanced_options_selection_c6_policy()
        profile = load_activity_momentum_profile(
            selection_policy=selection_policy,
            version=self._admission_profile_version,
        )
        discovery_maximum_dte = (
            profile.strategy_discovery_maximum_dte
            if self._enabled_strategies
            else profile.default_discovery_maximum_dte
        )
        discovery_moneyness = (
            max(
                criterion.maximum_moneyness_fraction
                for criterion in profile.selection_criteria
                if criterion.minimum_dte <= discovery_maximum_dte
                and criterion.maximum_dte
                >= profile.default_discovery_minimum_dte
            )
            if profile.selection_criteria
            else Decimal("0.05")
        )
        hard_stop = (
            OptionExchangeCalendar("XNYS").session_close(
                claim.session_date
            )
            + timedelta(minutes=5)
        )
        # One HTTP attempt per reserved slot: a transparent retry would be a
        # request the ledger and the provider budget never see.
        transport = SingleAttemptPolygonHttpTransport(
            self._api_key,
            deadline=hard_stop,
            timeout_seconds=30,
            maximum_response_bytes=self._byte_limit,
            clock=self._clock,
        )
        return MassiveAdvancedOptionsSelectionSource(
            transport,
            _PostgresSelectionSpots(
                self._provider,
                claim.source_equity_cohort_id,
            ),
            policy=P7TransportSelectionPolicy(
                version="advanced-realtime-v3-c8-preparation-v1",
                underlyings=(claim.ticker,),
                minimum_dte=(
                    profile.default_discovery_minimum_dte
                ),
                maximum_dte=discovery_maximum_dte,
                maximum_moneyness_fraction=min(
                    discovery_moneyness,
                    Decimal("0.10"),
                ),
            ),
            clock=self._clock,
            maximum_response_decoded_bytes=self._byte_limit,
            maximum_total_decoded_bytes=self._byte_limit,
            maximum_provider_requests=self._request_limit,
            retain_candidate_pool=not self._exact_four_compatibility,
            query_minimum_dte=(
                profile.default_discovery_minimum_dte
            ),
            query_maximum_dte=discovery_maximum_dte,
            query_maximum_moneyness_fraction=discovery_moneyness,
            deadline=hard_stop,
        )

    def _capture_document(self, claim, capture):
        reviewed_at = capture.selection.reviewed_at
        responses = [{
            "underlyer": claim.ticker,
            "page_count": capture.request_count,
            "row_count": len(capture.selected_snapshots),
            "response_sha256": canonical_sha256(
                capture.evidence
            ),
        }]
        document = {
            "contract": "advanced-options-v3-pre-session-capture-v1",
            "compatibility_profile": (
                SEALED_CAPTURE_EXACT_FOUR_PROFILE
                if self._exact_four_compatibility
                else SEALED_CAPTURE_GENERALIZED_C6_PROFILE
            ),
            "configured_underlyings": [claim.ticker],
            "captured_at_utc": reviewed_at.isoformat(),
            "session_date": claim.session_date.isoformat(),
            "source_cohort_id": str(
                claim.source_equity_cohort_id
            ),
            "provider_requests": capture.request_count,
            "decoded_bytes": capture.decoded_bytes,
            "responses": responses,
            "selection_sha256": (
                capture.selection.selection_sha256
            ),
            "selected_snapshots": dict(
                capture.selected_snapshots
            ),
        }
        document["semantic_sha256"] = canonical_sha256(document)
        return document

    def _capture_opens_at(self, claim) -> datetime | None:
        if self._capture_after_open_seconds is None:
            return None
        return OptionExchangeCalendar("XNYS").session_open(
            claim.session_date
        ) + timedelta(seconds=self._capture_after_open_seconds)

    def _capture_is_open(self, claim) -> bool:
        checked = _utc(self._clock(), "preparation clock")
        opens_at = self._capture_opens_at(claim)
        return checked.date() == claim.session_date and (
            opens_at is None or checked >= opens_at
        )

    def _capture_wait(self, claim):
        """Anything captured before the open would go stale, so spend no budget
        yet, but still report now whether the history the session needs exists."""
        try:
            self._history(claim)
        except AdvancedOptionsPreparationRetryable as error:
            detail = str(error)
        else:
            detail = "history ready"
        opens_at = self._capture_opens_at(claim)
        checked = _utc(self._clock(), "preparation clock")
        return AdvancedOptionsPreparationRetryable(
            f"target-session provider window is not open; {detail}",
            retry_at=(
                None
                if opens_at is None
                else min(opens_at, checked + timedelta(seconds=300))
            ),
        )

    # ------------------------------------------------------------------------------------------ G106 OP5 fast batch
    def fast_batch_allowed(self, claim) -> bool:
        """G106 OP5: whether the rows of this claim's stage may be taken as one batch now.

        CATALOG_QUOTE only once the capture window is open (it stays open for the rest of the session date): before
        it, every row is a wait that is decided row by row at its own time, exactly as with the switch OFF. A batch
        would decide the budget of all rows first and execute them later, and a row whose window opened in between
        would reach the capture without reservations."""
        if claim.stage == "CATALOG_QUOTE":
            return self._capture_is_open(claim)
        return claim.stage == "HISTORY"

    def prepare_fast_batch(self, items, *, workers=FAST_PREPARATION_WORKERS):
        """G106 OP5 (REALTIME_V3_OPTIONS_FAST_PREPARATION=ON; only the fast preparation cycle calls this).

        `items` are the claims of one batch with their reserved provider request ids, in claim order. The read-only
        part of each is run here on at most `workers` threads and kept for `execute`, which the lifecycle then calls
        one claim after another in the same order:

        * CATALOG_QUOTE: the chain-snapshot capture of the claim's own source (its reservations exist already; the
          source, its single-attempt transport and its request ceiling are the ones `_catalog_quote` builds). The
          catalog and OI writes stay in `execute`.
        * HISTORY: the claim's Equity history read (`_history`, a read-only transaction).

        A claim that is not prepared here (no reservations, the capture window not open, a source that cannot be
        built, another stage) is left to `execute`, which does all of its work as it always did. An error of the
        read is kept and raised by `execute` for that claim alone."""
        self._fast_prepared = {}
        if type(workers) is not int or workers < 1:
            raise ValueError("Options fast preparation worker count is invalid")
        prepared = {}
        jobs = []
        for claim, provider_request_ids in items:
            if claim.stage == "CATALOG_QUOTE":
                if not provider_request_ids or not self._capture_is_open(claim):
                    continue
                try:
                    source = self._source(claim)
                    reviewed_at = _utc(self._clock(), "selection clock")
                except Exception:  # noqa: BLE001 - `execute` builds the source itself and raises as before
                    continue
                entry = _FastPrepared(claim, source)
                jobs.append((
                    entry,
                    lambda source=source, reviewed_at=reviewed_at, claim=claim: source.capture(
                        reviewed_at=reviewed_at,
                        session_date=claim.session_date,
                    ),
                ))
            elif claim.stage == "HISTORY":
                entry = _FastPrepared(claim, None)
                jobs.append((entry, lambda claim=claim: self._history(claim)))
            else:
                continue
            prepared[id(claim)] = entry
        if jobs:
            with ThreadPoolExecutor(
                max_workers=min(workers, len(jobs)),
                thread_name_prefix="advanced-options-fast-preparation",
            ) as pool:
                futures = [(entry, pool.submit(job)) for entry, job in jobs]
                for entry, future in futures:
                    try:
                        entry.value = future.result()
                    except Exception as error:  # noqa: BLE001 - raised by `execute` for this claim
                        entry.error = error
        self._fast_prepared = prepared

    def discard_fast_batch(self):
        """G106 OP5: forget what a fast batch prepared (the lifecycle calls it when the batch is finished)."""
        self._fast_prepared = {}

    def _take_fast_prepared(self, claim):
        prepared = getattr(self, "_fast_prepared", None)
        if not prepared:
            return None
        entry = prepared.pop(id(claim), None)
        if entry is None or entry.claim is not claim:
            return None
        return entry

    def _catalog_quote(self, claim, provider_request_ids):
        # G106 OP5: a fast batch already made this claim's capture (None with the switch OFF, and for a claim the
        # batch did not prepare). Its outcome goes through the same error mapping as a capture made here.
        prepared = self._take_fast_prepared(claim)
        if prepared is not None:
            self._catalog_capture = (claim, prepared.source)
            try:
                if prepared.error is not None:
                    raise prepared.error
                return self._apply_catalog_capture(
                    claim,
                    prepared.value,
                    provider_request_ids,
                )
            except (
                AdvancedOptionsPreparationRetryable,
                AdvancedOptionsPreparationTerminal,
            ):
                raise
            except Exception as error:
                raise AdvancedOptionsPreparationProviderFailed(
                    _catalog_failure_reason(error)
                ) from error
        if not self._capture_is_open(claim):
            raise self._capture_wait(claim)
        if not provider_request_ids:
            raise AdvancedOptionsPreparationTerminal(
                "catalog stage has no provider reservations"
            )
        source = self._source(claim)
        self._catalog_capture = (claim, source)
        try:
            return self._capture_catalog(
                claim,
                source,
                provider_request_ids,
            )
        except (
            AdvancedOptionsPreparationRetryable,
            AdvancedOptionsPreparationTerminal,
        ):
            raise
        except Exception as error:
            raise AdvancedOptionsPreparationProviderFailed(
                _catalog_failure_reason(error)
            ) from error

    def _capture_catalog(self, claim, source, provider_request_ids):
        capture = source.capture(
            reviewed_at=_utc(self._clock(), "selection clock"),
            session_date=claim.session_date,
        )
        return self._apply_catalog_capture(
            claim,
            capture,
            provider_request_ids,
        )

    def _apply_catalog_capture(self, claim, capture, provider_request_ids):
        """The part of the catalog stage after the provider read: the capture document, the catalog and OI writes
        and the stage result (split from `_capture_catalog` for G106 OP5; the statements are unchanged)."""
        if capture.request_count > len(provider_request_ids):
            raise AdvancedOptionsPreparationTerminal(
                "provider requests exceeded pre-reserved scope"
            )
        document = self._capture_document(claim, capture)
        hydration_document = {
            **document,
            "selected_snapshots": {
                ticker: {
                    **raw,
                    "details": {
                        **raw["details"],
                        "exercise_style": raw["details"].get(
                            "exercise_style",
                            "american",
                        ),
                        "shares_per_contract": raw["details"].get(
                            "shares_per_contract",
                            100,
                        ),
                    },
                }
                for ticker, raw in document[
                    "selected_snapshots"
                ].items()
            },
        }
        manifest = _hydration_manifest(hydration_document)
        captured_at = datetime.fromisoformat(
            document["captured_at_utc"]
        )
        settlement = OptionExchangeCalendar(
            "XNYS"
        ).previous_session_date(claim.session_date)
        with self._provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
            dict_cursor=True,
        ) as unit:
            entries = _entries(
                manifest,
                expected_candidate_count=len(
                    document["selected_snapshots"]
                ),
            )
            current = _current_rows(
                unit.cursor,
                tuple(
                    entry.catalog.contract_ticker
                    for entry, _security_id in entries
                ),
            )
            expected = _diff(entries, current)
            if expected["conflicts"]:
                raise AdvancedOptionsPreparationTerminal(
                    "catalog identity conflicts"
                )
            effects = apply_manifest_cursor(
                unit.cursor,
                manifest,
                expected_contract_inserts=expected[
                    "contract_inserts"
                ],
                expected_version_inserts=expected[
                    "version_inserts"
                ],
                expected_instrument_inserts=expected[
                    "instrument_inserts"
                ],
                expected_candidate_count=len(entries),
            )
            oi_facts = []
            for ticker, raw in sorted(
                document["selected_snapshots"].items()
            ):
                unit.cursor.execute(
                    "SELECT contract_id FROM ref.option_contracts "
                    "WHERE contract_ticker=%s "
                    "AND provider IN ('massive','polygon')",
                    (ticker,),
                )
                contract_rows = unit.cursor.fetchall()
                if len(contract_rows) != 1:
                    raise AdvancedOptionsPreparationTerminal(
                        "catalog contract identity is ambiguous"
                    )
                open_interest = raw.get("open_interest")
                if (
                    not isinstance(open_interest, int)
                    or open_interest < 0
                ):
                    continue
                underlyer = str(
                    raw["underlying_asset"]["ticker"]
                ).upper()
                digest = canonical_sha256(raw)
                oi_facts.append(ReferenceFact.build(
                    ReferenceFactRelation.OI_BASELINE,
                    ReferenceKind.OI_COVERAGE.value,
                    underlyer,
                    baseline_id=uuid5(
                        NAMESPACE_URL,
                        "advanced-options-v3-oi:"
                        f"{ticker}:{settlement}:"
                        f"{captured_at.isoformat()}:{digest}",
                    ),
                    contract_id=int(
                        contract_rows[0]["contract_id"]
                    ),
                    settlement_session=settlement,
                    open_interest=open_interest,
                    source="massive",
                    date_basis=(
                        "PROVIDER_CHAIN_SNAPSHOT_PRIOR_SESSION"
                    ),
                    observed_session=claim.session_date,
                    observed_at=captured_at,
                    received_at=captured_at,
                    payload_sha256=digest,
                    supersedes_baseline_id=None,
                ))
            persist_reference_facts_cursor(
                unit.cursor,
                tuple(oi_facts),
            )
        used_ids = provider_request_ids[:capture.request_count]
        base_bytes, remainder = divmod(
            capture.decoded_bytes,
            capture.request_count,
        )
        results = tuple(
            AdvancedOptionsProviderRequestResult(
                request_id,
                base_bytes + (1 if index < remainder else 0),
                (
                    len(capture.selected_snapshots)
                    if index == 0
                    else 0
                ),
            )
            for index, request_id in enumerate(used_ids)
        )
        return AdvancedOptionsStageResult(
            watermark={
                "capture_sha256": document["semantic_sha256"],
                "settlement_session": settlement.isoformat(),
            },
            evidence={
                "capture": document,
                "catalog_effects": effects,
                "oi_fact_count": len(oi_facts),
            },
            provider_results=results,
        )

    def _load_completed_evidence(self, claim, stage, ticker=None):
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
        ) as unit:
            unit.cursor.execute(
                "SELECT evidence FROM "
                "rt.advanced_options_preparation_work "
                "WHERE revision_id=%s AND ticker=%s AND stage=%s "
                "AND status='COMPLETE'",
                (
                    str(claim.revision_id),
                    ticker or claim.ticker,
                    stage,
                ),
            )
            row = unit.cursor.fetchone()
        if row is None:
            raise AdvancedOptionsPreparationRetryable(
                f"{stage} evidence is unavailable"
            )
        return dict(row[0])

    def _reference_oi(self, claim):
        catalog = self._load_completed_evidence(
            claim,
            "CATALOG_QUOTE",
        )
        capture = catalog["capture"]
        missing = [
            ticker
            for ticker, row in capture["selected_snapshots"].items()
            if not isinstance(row.get("open_interest"), int)
            or row["open_interest"] < 0
        ]
        return AdvancedOptionsStageResult(
            watermark={
                "capture_sha256": capture["semantic_sha256"],
                "oi_contract_count": len(
                    capture["selected_snapshots"]
                ),
                "oi_available_contract_count": (
                    len(capture["selected_snapshots"]) - len(missing)
                ),
                "oi_unavailable_contract_count": len(missing),
            },
            evidence={
                "capture_sha256": capture["semantic_sha256"],
                "contracts": sorted(capture["selected_snapshots"]),
                "oi_unavailable_contracts": sorted(missing),
                "status": (
                    "READY"
                    if not missing
                    else "READY_WITH_UNAVAILABLE_CONTEXT"
                ),
            },
        )

    def _history(self, claim):
        calendar = OptionExchangeCalendar("XNYS")
        sessions = calendar.trailing_sessions_before(
            claim.session_date,
            31,
        )
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
            dict_cursor=True,
        ) as unit:
            unit.cursor.execute(
                "SELECT DISTINCT binding.security_id "
                "FROM rt.realtime_desired_member_intents AS intent "
                "JOIN rt.realtime_desired_member_bindings AS binding USING(intent_id) "
                "WHERE intent.revision_id=%s AND intent.ticker=%s "
                "AND intent.member_kind IN ('EQUITY','SECTOR_ETF')",
                (str(claim.revision_id), claim.ticker),
            )
            identities = tuple(unit.cursor.fetchall())
            if len(identities) != 1:
                raise AdvancedOptionsPreparationRetryable(
                    f"required Equity identity is unavailable for {claim.ticker}"
                )
            checked_at = _utc(self._clock(), "history clock")
            try:
                history = {
                    basis: load_equity_history_cursor(
                        unit.cursor,
                        cohort_id=claim.source_equity_cohort_id,
                        security_id=UUID(str(identities[0]["security_id"])),
                        ticker=claim.ticker,
                        interval="1d",
                        adjusted=basis == "ADJUSTED",
                        sessions=selected,
                        checked_at=checked_at,
                    )
                    for basis, selected in (
                        ("ADJUSTED", sessions),
                        ("RAW_UNADJUSTED", sessions[-1:]),
                    )
                }
            except EquityHistoryIdentityError as error:
                raise AdvancedOptionsPreparationTerminal(str(error)) from error
        adjusted = history["ADJUSTED"].rows
        raw = history["RAW_UNADJUSTED"].rows
        if (
            tuple(row["session_date"] for row in adjusted) != sessions
            or tuple(row["session_date"] for row in raw) != sessions[-1:]
            or any(row["stale_adjustment_lineage"] for row in adjusted)
            or any(
                (row["bar_start"], row["bar_end"])
                != equity_history_coordinates(calendar, "1d", row["session_date"])[0]
                for row in (*adjusted, *raw)
            )
        ):
            raise AdvancedOptionsPreparationRetryable(
                f"required Options history is incomplete for {claim.ticker}"
            )
        return AdvancedOptionsStageResult(
            watermark={
                "latest_session": sessions[-1].isoformat(),
                "adjusted_sessions": len(adjusted),
                "raw_sessions": len(raw),
            },
            evidence={
                "status": "READY",
                "source_cohort_id": str(claim.source_equity_cohort_id),
                "resolved_history": {
                    basis: value.lineage for basis, value in history.items()
                },
                "sessions": [
                    session.isoformat() for session in sessions
                ],
            },
        )

    def _capacity(self, claim):
        allocation_ticker = claim.option_underlyings[0]
        if claim.ticker != allocation_ticker:
            frozen = self._load_completed_evidence(
                claim,
                "CAPACITY_SHARDS",
                ticker=allocation_ticker,
            )
            return AdvancedOptionsStageResult(
                watermark=dict(frozen["watermark"]),
                evidence={
                    "status": "READY",
                    "source_capacity_ticker": allocation_ticker,
                    "allocation_sha256": frozen[
                        "allocation_sha256"
                    ],
                },
            )
        capture, allocation = self._allocate_capture(
            claim,
            self._combined_capture(claim),
        )
        tickers = tuple(sorted(capture["selected_snapshots"]))
        logical_shards = max(
            1,
            (
                len(tickers)
                + self._maximum_contracts_per_logical_shard
                - 1
            )
            // self._maximum_contracts_per_logical_shard,
        )
        allocation_document = (
            None
            if allocation is None
            else activity_momentum_allocation_payload(allocation)
        )
        allocation_sha256 = (
            canonical_sha256({
                "profile": "EXACT_FOUR_COMPATIBILITY",
                "contracts": tickers,
            })
            if allocation is None
            else allocation.allocation_sha256
        )
        return AdvancedOptionsStageResult(
            watermark={
                "contract_count": len(tickers),
                "logical_shards": logical_shards,
            },
            evidence={
                "watermark": {
                    "contract_count": len(tickers),
                    "logical_shards": logical_shards,
                },
                "capture": capture,
                "allocation": allocation_document,
                "allocation_sha256": allocation_sha256,
                "contracts": list(tickers),
                "maximum_contracts_per_logical_shard": (
                    self._maximum_contracts_per_logical_shard
                ),
                "status": "READY",
            },
        )

    def execute(
        self,
        claim: AdvancedOptionsPreparationClaim,
        *,
        provider_request_ids: tuple[UUID, ...],
    ) -> AdvancedOptionsStageResult:
        if claim.stage == "CATALOG_QUOTE":
            return self._catalog_quote(claim, provider_request_ids)
        if (
            provider_request_ids
            and claim.stage != "SESSION_ACTIVATION"
        ):
            raise AdvancedOptionsPreparationTerminal(
                "provider-free stage received provider reservations"
            )
        if claim.stage == "REFERENCE_OI":
            return self._reference_oi(claim)
        if claim.stage == "HISTORY":
            # G106 OP5: a fast batch already made this claim's history read (None with the switch OFF).
            prepared = self._take_fast_prepared(claim)
            if prepared is not None:
                if prepared.error is not None:
                    raise prepared.error
                return prepared.value
            return self._history(claim)
        if claim.stage == "CAPACITY_SHARDS":
            return self._capacity(claim)
        if claim.stage == "SESSION_ACTIVATION":
            return self._activate_session(claim)
        raise AdvancedOptionsPreparationTerminal(
            f"unknown Options preparation stage: {claim.stage}"
        )

    def _combined_capture(self, claim):
        captures = [
            self._load_completed_evidence(
                claim,
                "CATALOG_QUOTE",
                ticker=ticker,
            )["capture"]
            for ticker in claim.option_underlyings
        ]
        if self._combined_capture_factory is not None:
            document = self._combined_capture_factory(
                claim,
                tuple(captures),
            )
            if not isinstance(document, dict):
                document = dict(document)
            return document
        document = {
            "contract": "advanced-options-v3-pre-session-capture-v1",
            "compatibility_profile": (
                SEALED_CAPTURE_EXACT_FOUR_PROFILE
                if self._exact_four_compatibility
                else SEALED_CAPTURE_GENERALIZED_C6_PROFILE
            ),
            "configured_underlyings": list(
                claim.option_underlyings
            ),
            "captured_at_utc": max(
                row["captured_at_utc"] for row in captures
            ),
            "session_date": claim.session_date.isoformat(),
            "source_cohort_id": str(
                claim.source_equity_cohort_id
            ),
            "provider_requests": sum(
                int(row["provider_requests"]) for row in captures
            ),
            "decoded_bytes": sum(
                int(row["decoded_bytes"]) for row in captures
            ),
            "responses": [
                response
                for row in captures
                for response in row["responses"]
            ],
            "selection_sha256": canonical_sha256(tuple(
                row["selection_sha256"] for row in captures
            )),
            "selected_snapshots": {
                ticker: snapshot
                for row in captures
                for ticker, snapshot
                in row["selected_snapshots"].items()
            },
        }
        document["semantic_sha256"] = canonical_sha256(document)
        return document

    def _underlying_priority_order(self, claim) -> tuple[str, ...]:
        """O-5 (Nov 15): the session's underlyings in the desired list's priority order (lower number first)."""
        with self._provider.transaction(APP_ROLE, read_only=True) as unit:
            unit.cursor.execute(
                "SELECT ticker,priority FROM rt.realtime_desired_member_intents "
                "WHERE revision_id=%s AND member_kind='OPTION_UNDERLYING' "
                "AND enabled AND ticker=ANY(%s)",
                (str(claim.revision_id), list(claim.option_underlyings)),
            )
            priorities = {str(row[0]): int(row[1]) for row in unit.cursor.fetchall()}
        return tuple(sorted(
            claim.option_underlyings,
            key=lambda ticker: (priorities.get(ticker, 32768), ticker),
        ))

    def _allocate_capture(self, claim, capture):
        compatibility_profile = (
            SEALED_CAPTURE_EXACT_FOUR_PROFILE
            if self._exact_four_compatibility
            else SEALED_CAPTURE_GENERALIZED_C6_PROFILE
        )
        capture = {
            **capture,
            "compatibility_profile": compatibility_profile,
            "configured_underlyings": list(
                claim.option_underlyings
            ),
        }
        capture.pop("semantic_sha256", None)
        capture["semantic_sha256"] = canonical_sha256(capture)
        selection = p8_activity_selection_capture_from_sealed(
            capture,
            compatibility_profile=compatibility_profile,
        )
        if self._exact_four_compatibility:
            return capture, None
        selection_policy = (
            load_advanced_options_selection_c6_policy()
        )
        profile = load_activity_momentum_profile(
            selection_policy=selection_policy,
            version=self._admission_profile_version,
        )
        flow_policy = load_advanced_options_flow_policy()
        candidates = _isolated_activity_candidates(
            selection.selection.selected,
            selection.selected_snapshots,
            session_date=claim.session_date,
            observed_at=selection.selection.reviewed_at,
            flow_policy=flow_policy,
        )
        refresh_underlyings = []
        for underlying in claim.option_underlyings:
            scoped = tuple(
                candidate
                for candidate in candidates
                if candidate.underlying == underlying
                and any(
                    criterion.minimum_dte
                    <= candidate.dte_for(claim.session_date)
                    <= criterion.maximum_dte
                    for criterion in profile.selection_criteria
                )
            )
            if scoped and not any(
                candidate.bid is not None
                and candidate.ask is not None
                and candidate.quote_as_of is not None
                and any(
                    criterion.minimum_dte
                    <= candidate.dte_for(claim.session_date)
                    <= criterion.maximum_dte
                    and (
                        candidate.observed_at
                        - candidate.quote_as_of
                    ).total_seconds()
                    <= criterion.maximum_quote_age_seconds
                    for criterion in profile.selection_criteria
                )
                for candidate in scoped
            ):
                refresh_underlyings.append(underlying)
        if refresh_underlyings:
            raise AdvancedOptionsPreparationRefreshRequired(
                "CATALOG_QUOTE_CAPTURE_STALE",
                tuple(refresh_underlyings),
            )
        resolution_arguments = {}
        if (
            profile.version
            in (
                SUCCESSOR_ACTIVITY_MOMENTUM_PROFILE_VERSION,
                V4_ACTIVITY_MOMENTUM_PROFILE_VERSION,
            )
        ):
            resolution_arguments = {
                "preparation_at": selection.selection.reviewed_at,
                "expiry_calendars": _expiry_calendar_evidence(
                    OptionExchangeCalendar("XNYS"),
                    session_date=claim.session_date,
                    activity_candidates=candidates,
                    conventions=scheduled_last_trading_conventions(
                        {row.underlying for row in candidates},
                    ),
                ),
                "same_day_enabled": profile.same_day_enabled,
            }
        # G106 A3 (permanent since switch batch 2, Nov 27 2026; was REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION=ON): the
        # evidence carries the listing to DTE 6, so a daily product keeps its DAILY_EXPIRY buckets in a holiday week,
        # and one OPTIONS_PRODUCT_RECOGNITION_RECORD line names each name's product. Every later re-resolution (AL11,
        # the 0DTE admission's limited run) spreads `resolution_arguments`, so they see the same products.
        if profile.version == V4_ACTIVITY_MOMENTUM_PROFILE_VERSION:
            resolution_arguments = {
                **resolution_arguments,
                "product_recognition_window": True,
            }
        resolution = resolve_activity_momentum_selection(
            profile,
            session_date=claim.session_date,
            candidates=candidates,
            enabled_strategies=self._enabled_strategies,
            **resolution_arguments,
        )
        if profile.version == V4_ACTIVITY_MOMENTUM_PROFILE_VERSION:
            record_product_recognition(
                session_date=claim.session_date,
                underlyings=claim.option_underlyings,
                candidates=candidates,
                short_expiry_evidence=resolution.short_expiry_evidence,
            )
        allocation_arguments = dict(
            session_date=claim.session_date,
            rotation_key=f"advanced-realtime-v3:{claim.revision_id}",
            ready_underlyings=claim.option_underlyings,
            groups=resolution.groups,
            active_contract_budget=(
                self._active_quote_contract_budget
            ),
            per_underlying_contract_limit=(
                self._per_underlying_contract_limit
            ),
            measured_capacity_limit=self._measured_capacity_limit,
            effective_provider_project_ceiling=(
                self._effective_provider_project_ceiling
            ),
            resolution=resolution,
            priority_order=self._underlying_priority_order(claim),
        )

        def allocate_resolved(
            resolution,
            resolution_arguments,
            allocation_arguments,
            emit=None,
            previous=None,
        ):
            # The allocation of one resolution: AL8 / D5 stock same-day, then AL11, each under its own switch. `emit`
            # (None = each helper's own print) receives their log lines; `previous` (None = AL11 reads it) loads the
            # previous session's chain (G106 0DTE admission: its two runs share one read).
            lines = {} if emit is None else {"emit": emit}
            # G106 AL8: OFF = this call alone (today's allocation); RECORD = the same allocation, the balanced one
            # only logged; ON = the balanced allocation.
            # G106 D5 stock same-day (REALTIME_V3_OPTIONS_STOCK_SAME_DAY): OFF = the AL8 call alone, as it was;
            # RECORD / ON = `_stock_same_day_allocation` (the same AL8 call, the single-stock same-day rule logged or
            # used).
            stock_same_day = getattr(
                self,
                "_stock_same_day",
                StockSameDayMode.OFF,
            )
            if stock_same_day is StockSameDayMode.OFF:
                allocation = allocate_with_side_balance(
                    allocate_activity_momentum,
                    mode=getattr(
                        self,
                        "_slot_side_balance",
                        SlotSideBalanceMode.OFF,
                    ),
                    profile=profile,
                    resolution=resolution,
                    session_date=claim.session_date,
                    arguments=allocation_arguments,
                    **lines,
                )
            else:
                allocation = self._stock_same_day_allocation(
                    claim,
                    stock_same_day,
                    profile=profile,
                    resolution=resolution,
                    allocation_arguments=allocation_arguments,
                    emit=emit,
                )
            # G106 AL11 (permanent since r189; was REALTIME_V3_OPTIONS_SLOT_SELECTION=ON): the previous-session-volume
            # selection's allocation (policy v3), today's on any failure.
            return self._slot_selection_allocation(
                claim,
                allocation=allocation,
                profile=profile,
                resolution=resolution,
                candidates=candidates,
                resolution_arguments=resolution_arguments,
                allocation_arguments=allocation_arguments,
                emit=emit,
                previous=previous,
            )

        # G106 0DTE admission (REALTIME_V3_OPTIONS_SAME_DAY_ADMISSION): OFF = `allocate_resolved` on the resolution
        # above, as it was; RECORD / ON = `_same_day_admission_allocation` (today's run, and the run on a resolution
        # that applies the DTE-0 criterion's spread / strike limits, logged or used).
        same_day_admission = getattr(
            self,
            "_same_day_admission",
            SameDayAdmissionMode.OFF,
        )
        if same_day_admission is SameDayAdmissionMode.OFF:
            allocation = allocate_resolved(
                resolution,
                resolution_arguments,
                allocation_arguments,
            )
        else:
            allocation = self._same_day_admission_allocation(
                claim,
                same_day_admission,
                profile=profile,
                resolution=resolution,
                candidates=candidates,
                resolution_arguments=resolution_arguments,
                allocation_arguments=allocation_arguments,
                allocate_resolved=allocate_resolved,
            )
        selected = set(allocation.selected_contract_tickers)
        if not selected:
            raise AdvancedOptionsPreparationRetryable(
                "activity/momentum allocation selected no contracts"
            )
        selected_underlyings = {
            str(
                capture["selected_snapshots"][ticker][
                    "underlying_asset"
                ]["ticker"]
            ).upper()
            for ticker in selected
        }
        filtered_responses = [
            row
            for row in capture["responses"]
            if str(row.get("underlyer", "")).upper()
            in selected_underlyings
        ]
        filtered = {
            **capture,
            "selected_snapshots": {
                ticker: raw
                for ticker, raw in capture[
                    "selected_snapshots"
                ].items()
                if ticker in selected
            },
            "activity_momentum_allocation": (
                activity_momentum_allocation_payload(allocation)
            ),
            "responses": filtered_responses,
            "provider_requests": sum(
                int(row.get("page_count", 1))
                for row in filtered_responses
            ),
        }
        filtered.pop("semantic_sha256", None)
        filtered["semantic_sha256"] = canonical_sha256(filtered)
        return filtered, allocation

    def _same_day_admission_allocation(
        self,
        claim,
        mode,
        *,
        profile,
        resolution,
        candidates,
        resolution_arguments,
        allocation_arguments,
        allocate_resolved,
    ):
        """G106 0DTE admission (advanced_options_same_day_admission): today's run (`resolution` as resolved) and the
        run on the same candidates resolved with `same_day_admission_limits=True` (AL11's restricted re-resolution
        too), each through `allocate_resolved` (AL8 / D5 / AL11), the previous-session chain read at most once."""
        cache: list = []

        def previous():
            if not cache:
                try:
                    cache.append((self._load_previous_session_chain(claim), None))
                except Exception as error:  # noqa: BLE001 - AL11 reports it; the second run sees the same
                    cache.append((None, error))
            chain, error = cache[0]
            if error is not None:
                raise error
            return chain

        def run(limits, emit):
            if not limits:
                return resolution, allocate_resolved(
                    resolution,
                    resolution_arguments,
                    allocation_arguments,
                    emit=emit,
                    previous=previous,
                )
            limited_arguments = {
                **resolution_arguments,
                "same_day_admission_limits": True,
            }
            limited = resolve_activity_momentum_selection(
                profile,
                session_date=claim.session_date,
                candidates=candidates,
                enabled_strategies=self._enabled_strategies,
                **limited_arguments,
            )
            return limited, allocate_resolved(
                limited,
                limited_arguments,
                {
                    **allocation_arguments,
                    "groups": limited.groups,
                    "resolution": limited,
                },
                emit=emit,
                previous=previous,
            )

        return allocate_with_same_day_admission(
            mode=mode,
            profile=profile,
            session_date=claim.session_date,
            run=run,
        )

    def _load_previous_session_chain(self, claim):
        with self._provider.transaction(
            APP_ROLE,
            read_only=True,
        ) as unit:
            return load_previous_session_chain(
                unit.cursor,
                session_date=claim.session_date,
                underlyings=claim.option_underlyings,
            )

    def _stock_same_day_allocation(
        self,
        claim,
        mode,
        *,
        profile,
        resolution,
        allocation_arguments,
        emit=None,
    ):
        """G106 D5 follow-up (advanced_options_stock_same_day): today's allocation through the AL8 helper (its lines
        once), with the single-stock same-day rule (`stock_same_day=True`) logged (RECORD) or used (ON)."""
        side_mode = getattr(self, "_slot_side_balance", SlotSideBalanceMode.OFF)
        lines = {} if emit is None else {"emit": emit}

        def allocate_used(arguments):
            return allocate_with_side_balance(
                allocate_activity_momentum,
                mode=side_mode,
                profile=profile,
                resolution=resolution,
                session_date=claim.session_date,
                arguments=arguments,
                **lines,
            )

        def allocate_plain(arguments):
            # The allocation the AL8 helper returns, without its lines.
            if side_mode is SlotSideBalanceMode.ON:
                return allocate_activity_momentum(profile, **arguments, side_balance=True)
            return allocate_activity_momentum(profile, **arguments)

        return allocate_with_stock_same_day(
            mode=mode,
            profile=profile,
            resolution=resolution,
            session_date=claim.session_date,
            arguments=allocation_arguments,
            allocate_used=allocate_used,
            allocate_plain=allocate_plain,
            **lines,
        )

    def _slot_selection_allocation(
        self,
        claim,
        *,
        allocation,
        profile,
        resolution,
        candidates,
        resolution_arguments,
        allocation_arguments,
        emit=None,
        previous=None,
    ):
        """G106 AL11 (advanced_options_slot_selection): the rule's set, allocated by the same V4 allocation over the
        chosen candidates only; AL8 ON keeps its side balance flag. Reads the previous session's close chain once
        (`previous`, when given, loads it instead: the 0DTE admission's two runs share one read)."""
        side_balance = (
            getattr(self, "_slot_side_balance", SlotSideBalanceMode.OFF)
            is SlotSideBalanceMode.ON
        )

        def resolve(rows):
            present = {row.underlying for row in rows}
            arguments = dict(resolution_arguments)
            if "expiry_calendars" in arguments:
                arguments["expiry_calendars"] = tuple(
                    row
                    for row in arguments["expiry_calendars"]
                    if row.underlying in present
                )
            return resolve_activity_momentum_selection(
                profile,
                session_date=claim.session_date,
                candidates=rows,
                enabled_strategies=self._enabled_strategies,
                **arguments,
            )

        def allocate(restricted):
            arguments = {
                **allocation_arguments,
                "groups": restricted.groups,
                "resolution": restricted,
            }
            if side_balance:
                arguments["side_balance"] = True
            return allocate_activity_momentum(profile, **arguments)

        if previous is None:
            def previous():
                return self._load_previous_session_chain(claim)

        selected = allocate_with_slot_selection(
            used=allocation,
            profile=profile,
            resolution=resolution,
            candidates=candidates,
            session_date=claim.session_date,
            side_balance=side_balance,
            previous=previous,
            resolve=resolve,
            allocate=allocate,
            **({} if emit is None else {"emit": emit}),
        )
        record_zero_dte_selection_anchor(
            getattr(self, "_zero_dte_selection_anchor", ZeroDTESelectionAnchorMode.OFF),
            selected=selected,
            candidates=candidates,
            resolution=resolution,
            session_date=claim.session_date,
            **({} if emit is None else {"emit": emit}),
        )
        return selected

    def _activate_session(self, claim):
        if (
            claim.desired_snapshot_sha256 is None
            or claim.desired_cohort_id is None
        ):
            raise AdvancedOptionsPreparationRetryable(
                "desired snapshot is not materialized"
            )
        capacity = self._load_completed_evidence(
            claim,
            "CAPACITY_SHARDS",
            ticker=claim.option_underlyings[0],
        )
        capture = dict(capacity["capture"])
        allocation = (
            None
            if capacity.get("allocation") is None
            else activity_momentum_allocation_from_payload(
                capacity["allocation"]
            )
        )
        captured_at = datetime.fromisoformat(
            capture["captured_at_utc"]
        )
        reference_known_at = self._clock()
        if (
            reference_known_at.tzinfo is None
            or reference_known_at.utcoffset() is None
            or reference_known_at < captured_at
        ):
            raise AdvancedOptionsPreparationTerminal(
                "reference observation clock precedes capture"
            )
        calendar = OptionExchangeCalendar("XNYS")
        session_open = calendar.session_open(claim.session_date)
        prepared_at = min(
            captured_at,
            session_open - timedelta(microseconds=1),
        )
        hard_stop = (
            calendar.session_close(claim.session_date)
            + timedelta(minutes=5)
        )
        package_nonce = uuid5(
            NAMESPACE_URL,
            f"stockscreener:c8-options-package:{claim.revision_id}",
        )
        authorization_reference = (
            f"advanced-realtime-v3:{claim.revision_id}"
        )
        options_cohort_id = uuid5(
            NAMESPACE_URL,
            f"stockscreener:{authorization_reference}:"
            f"{package_nonce}:MARKET_OPTIONS",
        )
        admission, readiness, session = _prepare_session_authority(
            self._provider,
            capture,
            args=SimpleNamespace(
                session_date=claim.session_date,
                package_nonce=package_nonce,
                authorization_reference=authorization_reference,
                hard_stop=hard_stop,
            ),
            cohort_id=options_cohort_id,
            prepared_at=prepared_at,
            capture_boundary=session_open,
            acquisition_start=min(prepared_at, session_open),
        )
        (
            plan_id,
            history_binding,
            history_evidence,
            reference,
        ) = self._persist_session_prerequisites(
            claim,
            admission=admission,
            readiness=readiness,
            options_cohort_id=options_cohort_id,
            prepared_at=prepared_at,
            reference_known_at=reference_known_at,
            hard_stop=hard_stop,
            authorization_reference=authorization_reference,
            capture=capture,
        )
        final_prepared_at = max(
            admission.prepared_at,
            reference.known_at,
            datetime.fromisoformat(capture["captured_at_utc"]),
        )
        final_capture_boundary = max(
            session_open,
            final_prepared_at + timedelta(microseconds=1),
        )
        if final_capture_boundary > hard_stop:
            raise AdvancedOptionsPreparationRetryable(
                "reference state was not known before hard stop"
            )
        reference_by_ticker = {
            row.contract_ticker: row
            for row in reference.open_interest
        }
        final_contracts = tuple(
            replace(
                row,
                open_interest_member_sha256=(
                    None
                    if row.open_interest is None
                    else reference_by_ticker[
                        row.contract_ticker
                    ].member_sha256
                ),
            )
            for row in admission.contracts
        )
        final_admission = _opening_admission(
            status=admission.status,
            session_date=admission.session_date,
            prepared_at=final_prepared_at,
            capture_boundary=final_capture_boundary,
            pre_session_selection_id=(
                admission.pre_session_selection_id
            ),
            pre_session_selection_sha256=(
                admission.pre_session_selection_sha256
            ),
            source_evidence_sha256=(
                admission.source_evidence_sha256
            ),
            reference_evidence_sha256=reference.sha256,
            contracts=final_contracts,
            reason_codes=admission.reason_codes,
            policy_sha256=admission.policy_sha256,
        )
        slot_set = SlotSetVersion(
            cohort_id=options_cohort_id,
            version=1,
            kind=SlotSetKind.PRE_SESSION,
            effective_at=final_prepared_at,
            policy_sha256=final_admission.policy_sha256,
            members=tuple(
                SlotSetMember(
                    instrument_id,
                    MarketChannel(str(channel)),
                    SlotSetPurpose.PRIMARY,
                    priority,
                    catalog_version_id,
                )
                for priority, (
                    instrument_id,
                    _contract_id,
                    _ticker,
                    catalog_version_id,
                    channels,
                ) in enumerate(readiness.slots, start=1)
                for channel in channels
            ),
        )
        instrument_ids = {
            ticker: instrument_id
            for (
                instrument_id,
                _contract_id,
                ticker,
                _catalog_version_id,
                _channels,
            ) in readiness.slots
        }
        final_readiness = build_opening_subscription_readiness(
            final_admission,
            slot_set,
            instrument_id_by_contract_ticker=instrument_ids,
            journal_generation=session.journal_generation,
            journal_identity_sha256=(
                session.journal_identity_sha256
            ),
            ready_at=final_prepared_at,
        )
        final_budget = ProviderBudgetScope(
            account_alias="MASSIVE_ADVANCED",
            session_date=claim.session_date,
            authorization_reference=authorization_reference,
            provider_authorization_reference=authorization_reference,
            expected_cost="bounded desired-state Options preparation",
            request_ceiling=int(capture["provider_requests"]),
            decoded_byte_ceiling=int(capture["decoded_bytes"]),
            account_request_ceiling=(
                MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING
            ),
            account_decoded_byte_ceiling=(
                MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING
            ),
            lanes=ADVANCED_OPTIONS_REST_LANES,
            authorized_until=hard_stop,
        )
        final_session = build_session_acquisition_authorization(
            final_admission,
            final_readiness,
            final_budget,
            AdvancedOptionsSocketBudget(
                stream_sessions=1,
                connection_attempts=self._connection_attempt_ceiling,
                reconnects=self._connection_attempt_ceiling - 1,
                decoded_messages=self._decoded_message_ceiling,
                decoded_bytes=self._decoded_byte_ceiling,
            ),
            authorization_reference=authorization_reference,
            prepared_at=final_prepared_at,
            acquisition_start=max(
                session.acquisition_start,
                final_prepared_at,
            ),
            acquisition_stop=hard_stop,
        )
        authority_bundle = AdvancedOptionsAuthorityBundle(
            session=final_session,
            admission=final_admission,
            readiness=final_readiness,
        )
        authority_payload = advanced_options_authority_bundle_payload(
            authority_bundle
        )
        pre_session_authority = {
            "contract": (
                "advanced-options-v3-pre-session-authority-v1"
            ),
            "session_date": claim.session_date.isoformat(),
            "target_cohort_id": str(options_cohort_id),
            "package_nonce": str(package_nonce),
            "authorization_reference": authorization_reference,
            "source_capture_semantic_sha256": (
                capture["semantic_sha256"]
            ),
            "admission": prospective_opening_admission_payload(
                final_admission
            ),
            "admitted_contracts": [
                row.contract_ticker
                for row in final_admission.contracts
            ],
            "readiness_sha256": final_readiness.readiness_sha256,
            "session_acquisition": authority_payload[
                "session_acquisition"
            ],
        }
        prefix = (
            f"advanced-options:{options_cohort_id}:"
            f"{claim.session_date.isoformat()}"
        )
        package = {
            "schema": "advanced-options-v3-continuous-session-v1",
            "authorization_reference": authorization_reference,
            "validation_mode": "PRODUCTION_STRICT",
            "package_nonce": str(package_nonce),
            "window": {
                "session_date": claim.session_date.isoformat(),
                "start_utc": (
                    final_session.acquisition_start.isoformat()
                ),
                "stop_utc": final_session.acquisition_stop.isoformat(),
            },
            "cohort": {
                "cohort_id": str(options_cohort_id),
                "underlyings": list(claim.option_underlyings),
            },
            "orchestration": {
                "plan_id": str(plan_id),
                "catalog_version": STAGE_CATALOG_VERSION_V5,
                "stage_order": list(OPTIONS_V3_STAGE_ORDER),
            },
            "owners": {
                "processes": [
                    {
                        "kind": "INGRESS",
                        "owner_name": "advanced-options-ingress-v1",
                        "lease_resource_key": (
                            "massive:options:websocket"
                        ),
                    },
                    {
                        "kind": "MARKET_STATE",
                        "owner_name": (
                            "market-state-materializer-v1"
                        ),
                        "lease_resource_key": (
                            f"{prefix}:market-state"
                        ),
                    },
                    {
                        "kind": "FLOW",
                        "owner_name": "option_flow_stream_v1",
                        "lease_resource_key": f"{prefix}:flow",
                    },
                    {
                        "kind": "WINDOW",
                        "owner_name": "advanced-options-window-v1",
                        "lease_resource_key": f"{prefix}:window",
                    },
                ],
            },
            "equity_input_binding": {
                "symbols": list(claim.option_underlyings),
            },
            "v3_history_binding": {
                "binding": advanced_options_history_binding_payload(
                    history_binding
                ),
                "evidence": history_evidence,
            },
            "history_binding": {
                "source_cohort_id": str(history_binding.source_cohort_id),
                "source_manifest_sha256": (
                    history_binding.source_manifest_sha256
                ),
                "history_before_utc": history_binding.history_before.isoformat(),
            },
            "v3_pre_session_authority": pre_session_authority,
            "v3_authorities": {
                "session_acquisition": authority_payload[
                    "session_acquisition"
                ],
            },
            "v3_admitted_contracts": [
                row.contract_ticker
                for row in final_admission.contracts
            ],
        }
        package["package_sha256"] = canonical_sha256(package)
        acquisition = build_acquisition_binding(
            source_sha256=capture["semantic_sha256"],
            backend_image_id=self._backend_image_id,
            authority=final_session,
            contract_tickers=tuple(
                row.contract_ticker
                for row in final_admission.contracts
            ),
            connection_attempt_ceiling=self._connection_attempt_ceiling,
            decoded_message_ceiling=self._decoded_message_ceiling,
            decoded_byte_ceiling=self._decoded_byte_ceiling,
            # O-1 (Nov 15): the binding carries the session's underlyings (the only Equity names Options reads),
            # not the October validation nine.
            equity_tickers=tuple(claim.option_underlyings),
        )
        selection_plan = self._selection_plan(
            claim,
            admission=final_admission,
            readiness=final_readiness,
            reference=reference,
            acquisition=acquisition,
            capture=capture,
            allocation=allocation,
        )
        repository = PostgresContinuousSessionStateRepository(
            self._provider,
            session_date=claim.session_date,
        )
        session_binding = repository.activate_session_from_documents(
            package=package,
            pre_session_authority=pre_session_authority,
            acquisition_binding=acquisition,
            sealed_selection=capture,
            written_at=final_prepared_at,
            selection_plan=selection_plan,
            package_path_reference="postgres://advanced-options/session",
        )
        return AdvancedOptionsStageResult(
            watermark={
                "session_binding_id": str(session_binding.binding_id),
                "session_binding_sha256": (
                    session_binding.binding_sha256
                ),
            },
            evidence={
                "package_sha256": package["package_sha256"],
                "acquisition_binding": (
                    acquisition_binding_payload(acquisition)
                ),
                "selection_generation_sha256": (
                    selection_plan.generation_sha256
                ),
                "selection_profile": (
                    selection_plan.admission_profile_version
                ),
                "status": "ACTIVE",
            },
            session_binding_id=session_binding.binding_id,
        )

    def _persist_session_prerequisites(self, claim, **inputs):
        """The activation's SERIALIZABLE prerequisites transaction, repeated whole on a serialization failure or a
        deadlock (r207 small [1], `ACTIVATION_CONFLICT_ATTEMPTS`): one log line per retry naming the SQLSTATE, a
        RECOVERED fault when a retry succeeded, RETRY_EXHAUSTED and the last error raised when none did."""
        hard_stop = inputs["hard_stop"]

        def retryable(error):
            return (
                _activation_conflict_sqlstate(error)
                in ACTIVATION_CONFLICT_SQLSTATES
                and self._clock() < hard_stop
            )

        def log_retry(attempt, error, delay_seconds):
            _LOGGER.warning(
                "advanced_options_activation_retry unit=session-prerequisites session=%s revision=%s "
                "attempt=%d/%d sqlstate=%s error=%s backoff_base_s=%.2f",
                claim.session_date.isoformat(),
                claim.revision_id,
                attempt,
                ACTIVATION_CONFLICT_ATTEMPTS,
                _activation_conflict_sqlstate(error),
                type(error).__name__,
                delay_seconds,
            )

        return retry_transient(
            lambda: self._persist_session_prerequisites_once(
                claim,
                **inputs,
            ),
            name="options-session-activation-prerequisites",
            service="options-lifecycle",
            attempts=ACTIVATION_CONFLICT_ATTEMPTS,
            base_delay_seconds=ACTIVATION_CONFLICT_BASE_DELAY_SECONDS,
            maximum_delay_seconds=(
                ACTIVATION_CONFLICT_MAXIMUM_DELAY_SECONDS
            ),
            wait=_activation_conflict_wait,
            classify=retryable,
            on_retry=log_retry,
        )

    def _persist_session_prerequisites_once(
        self,
        claim,
        *,
        admission,
        readiness,
        options_cohort_id,
        prepared_at,
        reference_known_at,
        hard_stop,
        authorization_reference,
        capture,
    ):
        with self._provider.transaction(
            APP_ROLE,
            isolation_level="SERIALIZABLE",
        ) as unit:
            cursor = unit.cursor
            cursor.execute(
                "SELECT manifest.manifest_id::text,"
                "manifest.manifest_sha256,manifest.profile_id::text,"
                "profile.schema_sha256,profile.capabilities_sha256,"
                "profile.security_policy_sha256 "
                "FROM rt.cohorts AS cohort "
                "JOIN rt.subscription_manifests AS manifest "
                "USING(manifest_id) "
                "JOIN rt.capability_profiles AS profile "
                "USING(profile_id) WHERE cohort.cohort_id=%s",
                (str(claim.source_equity_cohort_id),),
            )
            source = cursor.fetchone()
            if source is None:
                raise AdvancedOptionsPreparationRetryable(
                    "READY Equity source cohort is unavailable"
                )
            # G102 universe sizing (O-4, Nov 15): each underlying needs a READY Equity member of this revision (its
            # history is backfilled by Equity preparation), not membership in the previous session's cohort: a name
            # onboarded and READY before the session is processed that session.
            cursor.execute(
                "SELECT intent.ticker,binding.instrument_id "
                "FROM rt.realtime_desired_member_intents AS intent "
                "JOIN rt.realtime_desired_member_bindings AS binding "
                "USING(intent_id) "
                "JOIN rt.realtime_desired_intent_readiness AS readiness "
                "USING(intent_id) "
                "WHERE intent.revision_id=%s AND intent.enabled "
                "AND intent.member_kind IN ('EQUITY','SECTOR_ETF') "
                "AND readiness.status='READY' "
                "AND intent.ticker=ANY(%s)",
                (
                    str(claim.revision_id),
                    list(claim.option_underlyings),
                ),
            )
            equity_instruments = {
                str(row[0]): int(row[1]) for row in cursor.fetchall()
            }
            if not set(claim.option_underlyings).issubset(equity_instruments):
                raise AdvancedOptionsPreparationRetryable(
                    "READY Equity instrument bindings are incomplete: "
                    + ",".join(sorted(
                        set(claim.option_underlyings) - set(equity_instruments)
                    ))
                )
            # O-2: the scope is the underlyings only (the control plan rebuilds the same form).
            universe_sha256 = advanced_options_market_universe(
                claim.option_underlyings
            ).sha256
            profile_id = uuid5(
                NAMESPACE_URL,
                f"stockscreener:c8-options-profile:{claim.revision_id}",
            )
            profile_sha256 = canonical_sha256({
                "profile_id": profile_id,
                "universe_sha256": universe_sha256,
                "prepared_at": prepared_at,
            })
            cursor.execute(
                "INSERT INTO rt.capability_profiles ("
                "profile_id,config_sha256,schema_sha256,account_alias,"
                "capabilities_sha256,universe_sha256,checked_at,"
                "expires_at,status,profile_sha256,provider_tier,"
                "security_policy_sha256,preflight_mode,"
                "provider_requests,action_authorized"
                ") VALUES (%s,%s,%s,'MASSIVE_ADVANCED',%s,%s,%s,%s,"
                "'PASS',%s,'MASSIVE_ADVANCED',%s,'PASSIVE',false,false) "
                "ON CONFLICT (profile_id) DO NOTHING",
                (
                    str(profile_id),
                    canonical_sha256({
                        "revision_id": claim.revision_id,
                        "kind": "OPTIONS",
                    }),
                    source[3],
                    source[4],
                    universe_sha256,
                    prepared_at,
                    hard_stop,
                    profile_sha256,
                    source[5],
                ),
            )
            manifest_id = uuid5(
                NAMESPACE_URL,
                f"stockscreener:c8-options-manifest:{claim.revision_id}",
            )
            manifest_sha256 = canonical_sha256({
                "manifest_id": manifest_id,
                "underlyings": claim.option_underlyings,
                "profile_sha256": profile_sha256,
            })
            cursor.execute(
                "INSERT INTO rt.subscription_manifests ("
                "manifest_id,manifest_sha256,universe_sha256,"
                "session_date,effective_at,profile_id,manifest_kind,"
                "stock_count,option_underlying_count,member_count,"
                "allocation_policy_sha256"
                ") VALUES (%s,%s,%s,%s,%s,%s,'MARKET_OPTIONS',"
                "%s,%s,%s,%s) ON CONFLICT (manifest_id) DO NOTHING",
                (
                    str(manifest_id),
                    manifest_sha256,
                    universe_sha256,
                    claim.session_date,
                    prepared_at,
                    str(profile_id),
                    len(claim.option_underlyings),
                    len(claim.option_underlyings),
                    len(claim.option_underlyings),
                    canonical_sha256({
                        "kind": "C8_OPTIONS_ALLOCATION",
                        "revision_id": claim.revision_id,
                    }),
                ),
            )
            for priority, ticker in enumerate(
                claim.option_underlyings,
                start=1,
            ):
                cursor.execute(
                    "INSERT INTO rt.subscription_members ("
                    "manifest_id,instrument_id,channel,priority,"
                    "purpose,option_underlying"
                    ") VALUES (%s,%s,'AM',%s,'PRIMARY',true) "
                    "ON CONFLICT DO NOTHING",
                    (
                        str(manifest_id),
                        equity_instruments[ticker],
                        priority,
                    ),
                )
            cohort_sha256 = canonical_sha256({
                "cohort_id": options_cohort_id,
                "manifest_sha256": manifest_sha256,
                "revision_id": claim.revision_id,
            })
            cursor.execute(
                "INSERT INTO rt.cohorts ("
                "cohort_id,cohort_sha256,manifest_id,"
                "configuration_sha256,model_bundle_sha256,"
                "valuation_sha256,effective_at,mode"
                ") VALUES (%s,%s,%s,%s,%s,%s,%s,'LIVE') "
                "ON CONFLICT (cohort_id) DO NOTHING",
                (
                    str(options_cohort_id),
                    cohort_sha256,
                    str(manifest_id),
                    canonical_sha256({
                        "revision_id": claim.revision_id,
                        "configuration": "C8",
                    }),
                    _C8_MODEL_BUNDLE_SHA256,
                    _C8_VALUATION_POLICY_SHA256,
                    prepared_at,
                ),
            )
            # R18 (Nov 10): the Options cohort's provider-tier binding, as the
            # P8 enrollment writes it. rt.option_packages references it, so
            # without it the first selected O1 package failed its window.
            persist_tier_cohort_binding_cursor(
                cursor,
                c8_options_tier_binding(
                    cohort_id=options_cohort_id,
                    profile_id=profile_id,
                    manifest_sha256=manifest_sha256,
                    effective_at=prepared_at,
                ),
            )
            cursor.execute(
                "INSERT INTO rt.slot_set_versions ("
                "cohort_id,version,kind,effective_at,policy_sha256,"
                "member_sha256,primary_contract_count,"
                "reserve_contract_count"
                ") VALUES (%s,1,'PRE_SESSION',%s,%s,%s,%s,0) "
                "ON CONFLICT (cohort_id,version) DO NOTHING",
                (
                    str(options_cohort_id),
                    readiness.ready_at,
                    readiness.slot_set_policy_sha256,
                    readiness.slot_set_member_sha256,
                    len(readiness.slots),
                ),
            )
            for priority, slot in enumerate(
                readiness.slots,
                start=1,
            ):
                (
                    instrument_id,
                    _contract_id,
                    _ticker,
                    catalog_version_id,
                    channels,
                ) = slot
                for channel in channels:
                    cursor.execute(
                        "INSERT INTO rt.slot_set_members ("
                        "cohort_id,version,instrument_id,channel,"
                        "purpose,priority,catalog_version_id"
                        ") VALUES (%s,1,%s,%s,'PRIMARY',%s,%s) "
                        "ON CONFLICT DO NOTHING",
                        (
                            str(options_cohort_id),
                            instrument_id,
                            channel,
                            priority,
                            catalog_version_id,
                        ),
                    )
            cursor.execute(
                "INSERT INTO rt.slot_set_current ("
                "cohort_id,version,activated_at"
                ") VALUES (%s,1,%s) ON CONFLICT (cohort_id) "
                "DO UPDATE SET version=EXCLUDED.version,"
                "activated_at=EXCLUDED.activated_at",
                (str(options_cohort_id), readiness.ready_at),
            )
            plan_id = uuid5(
                NAMESPACE_URL,
                f"stockscreener:c8-options-plan:{claim.revision_id}",
            )
            cursor.execute(
                "INSERT INTO rt.service_plans ("
                "plan_id,cohort_id,session_date,"
                "stage_catalog_version,enabled_stages,config_sha256,"
                "deadline,scope_reference"
                ") VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (plan_id) DO NOTHING",
                (
                    str(plan_id),
                    str(options_cohort_id),
                    claim.session_date,
                    STAGE_CATALOG_VERSION_V5,
                    list(OPTIONS_V3_STAGE_ORDER),
                    canonical_sha256({
                        "revision_id": claim.revision_id,
                        "plan": "C8_OPTIONS",
                    }),
                    hard_stop,
                    authorization_reference,
                ),
            )
            history_evidence = self._history_evidence(
                cursor,
                claim,
                options_cohort_id=options_cohort_id,
                prepared_at=prepared_at,
            )
            history_source_cohort_id = UUID(
                history_evidence["source_cohort_id"]
            )
            history_source_manifest_sha256 = history_evidence[
                "source_manifest"
            ]["manifest_sha256"]
            history_binding = build_advanced_options_history_binding(
                target_cohort_id=options_cohort_id,
                source_cohort_id=history_source_cohort_id,
                history_before=OptionExchangeCalendar(
                    "XNYS"
                ).session_open(claim.session_date),
                source_manifest_sha256=(
                    history_source_manifest_sha256
                ),
                authorization_reference=authorization_reference,
                evidence_sha256=history_evidence["evidence_sha256"],
                source_provider_tier=ProviderTier(
                    history_evidence["source_manifest"]["provider_tier"]
                ),
            )
            cursor.execute(
                "INSERT INTO rt.cohort_history_bindings ("
                "target_cohort_id,source_cohort_id,"
                "source_provider_tier,history_before,"
                "source_manifest_sha256,authorization_reference,"
                "binding_sha256"
                ") VALUES (%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (target_cohort_id) DO NOTHING",
                (
                    str(options_cohort_id),
                    str(history_binding.source_cohort_id),
                    history_binding.source_provider_tier.value,
                    history_binding.history_before,
                    history_binding.source_manifest_sha256,
                    history_binding.authorization_reference,
                    history_binding.binding_sha256,
                ),
            )
            reference = self._persist_reference_state(
                cursor,
                claim,
                admission=admission,
                readiness=readiness,
                manifest_sha256=manifest_sha256,
                capture=capture,
                known_at=reference_known_at,
                hard_stop=hard_stop,
                history_source_cohort_id=history_source_cohort_id,
            )
        return plan_id, history_binding, history_evidence, reference

    def _history_evidence(
        self,
        cursor,
        claim,
        *,
        options_cohort_id,
        prepared_at,
    ):
        history = {
            ticker: self._load_completed_evidence(
                claim,
                "HISTORY",
                ticker=ticker,
            )
            for ticker in claim.option_underlyings
        }
        latest = min(
            row["sessions"][-1] for row in history.values()
        )
        source_cohort_ids = {
            row["source_cohort_id"] for row in history.values()
        }
        if len(source_cohort_ids) != 1:
            raise AdvancedOptionsPreparationTerminal(
                "Options history sources diverged"
            )
        source_cohort_id = next(iter(source_cohort_ids))
        cursor.execute(
            "SELECT manifest.manifest_sha256,profile.provider_tier "
            "FROM rt.cohorts AS cohort "
            "JOIN rt.subscription_manifests AS manifest "
            "USING(manifest_id) "
            "JOIN rt.capability_profiles AS profile USING(profile_id) "
            "WHERE cohort.cohort_id=%s",
            (source_cohort_id,),
        )
        source_manifest = cursor.fetchone()
        if source_manifest is None:
            raise AdvancedOptionsPreparationRetryable(
                "Options history source manifest is unavailable"
            )
        evidence = {
            "schema": "advanced-options-v3-history-evidence-v1",
            "target_cohort_id": str(options_cohort_id),
            "source_cohort_id": source_cohort_id,
            "session_date": claim.session_date.isoformat(),
            "known_at_utc": prepared_at.isoformat(),
            "source_manifest": {
                "manifest_sha256": str(source_manifest[0]),
                "provider_tier": str(source_manifest[1]),
            },
            "coverage": {
                "underlyings": list(claim.option_underlyings),
                "members": history,
            },
            "readiness": {
                "status": "READY",
                "required_through_session": latest,
                "latest_covered_session": latest,
            },
        }
        evidence["evidence_sha256"] = canonical_sha256(evidence)
        return evidence

    def _persist_reference_state(
        self,
        cursor,
        claim,
        *,
        admission,
        readiness,
        manifest_sha256,
        capture,
        known_at,
        hard_stop,
        history_source_cohort_id,
    ):
        cursor.execute(
            "SELECT state.state_id::text,state.state_sha256,"
            "state.reference_generation,state.session_date,"
            "state.known_at,state.valid_until,"
            "state.reference_policy_sha256,"
            "state.contract_scope_sha256 "
            "FROM rt.advanced_options_reference_session_freezes "
            "AS session_freeze "
            "JOIN rt.advanced_options_reference_states AS state "
            "USING(state_id) WHERE session_freeze.session_date=%s",
            (claim.session_date,),
        )
        existing_row = cursor.fetchone()
        if existing_row is not None:
            cursor.execute(
                "SELECT state_document FROM "
                "rt.advanced_options_reference_states "
                "WHERE state_id=%s",
                (str(existing_row[0]),),
            )
            document_row = cursor.fetchone()
            try:
                decoded_existing = (
                    decode_advanced_options_reference_state(
                        state_id=UUID(str(existing_row[0])),
                        state_sha256=str(existing_row[1]),
                        document=document_row[0],
                    )
                )
            except ValueError:
                decoded_existing = None
            if (
                decoded_existing is not None
                and set(decoded_existing.underlyings)
                == set(claim.option_underlyings)
                and {
                    row.contract_ticker
                    for row in decoded_existing.open_interest
                }
                == {
                    row.contract_ticker
                    for row in admission.contracts
                }
            ):
                return OpeningReferenceEvidence.from_reference_state(
                    decoded_existing
                )
            cursor.execute(
                "SELECT member_sha256,member_document,availability "
                "FROM rt.advanced_options_reference_state_members "
                "WHERE state_id=%s AND member_kind='OPEN_INTEREST' "
                "ORDER BY member_key",
                (str(existing_row[0]),),
            )
            stored_oi = tuple(cursor.fetchall())
            existing_oi = tuple(
                OpeningOpenInterestEvidence(
                    contract_id=int(row[1]["contract_id"]),
                    contract_ticker=str(
                        row[1]["contract_ticker"]
                    ),
                    underlyer=str(row[1]["underlyer"]),
                    open_interest=int(row[1]["open_interest"]),
                    known_at=existing_row[4],
                    member_sha256=str(row[0]),
                )
                for row in stored_oi
                if str(row[2]) == "AVAILABLE"
            )
            if (
                {
                    str(row[1]["contract_ticker"])
                    for row in stored_oi
                }
                == {
                    row.contract_ticker
                    for row in admission.contracts
                }
            ):
                return OpeningReferenceEvidence(
                    state_id=UUID(str(existing_row[0])),
                    state_sha256=str(existing_row[1]),
                    reference_generation=int(existing_row[2]),
                    session_date=existing_row[3],
                    known_at=existing_row[4],
                    valid_until=existing_row[5],
                    reference_policy_sha256=str(existing_row[6]),
                    contract_scope_sha256=str(existing_row[7]),
                    open_interest_sha256=canonical_sha256(tuple(
                        str(row[0])
                        for row in sorted(
                            stored_oi,
                            key=lambda value: int(
                                value[1]["contract_id"]
                            ),
                        )
                    )),
                    open_interest=existing_oi,
                )
            raise AdvancedOptionsPreparationRetryable(
                "stored reference membership differs: "
                f"stored={sorted(str(row[1]['contract_ticker']) for row in stored_oi)},"
                f"prepared={sorted(row.contract_ticker for row in admission.contracts)}"
            )
        # The flow role only records the policy after activation, and the
        # contract scope below references it, so activation records it first.
        flow_policy = load_advanced_options_flow_policy()
        persist_option_flow_policy_cursor(cursor, flow_policy)
        flow_policy_sha256 = flow_policy.sha256
        contract_scope_sha256 = canonical_sha256({
            "session_date": claim.session_date,
            "manifest_sha256": manifest_sha256,
            "slot_sha256": readiness.slot_set_member_sha256,
            "flow_policy_sha256": flow_policy_sha256,
        })
        cursor.execute(
            "INSERT INTO rt.option_flow_contract_scopes ("
            "contract_scope_sha256,scope_version,session_date,"
            "manifest_sha256,slot_sha256,"
            "advanced_flow_policy_sha256"
            ") VALUES (%s,'advanced-options-contract-scope-v1',"
            "%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (
                contract_scope_sha256,
                claim.session_date,
                manifest_sha256,
                readiness.slot_set_member_sha256,
                flow_policy_sha256,
            ),
        )
        snapshots = capture["selected_snapshots"]
        captured_at = datetime.fromisoformat(capture["captured_at_utc"])
        settlement = OptionExchangeCalendar(
            "XNYS"
        ).previous_session_date(claim.session_date)
        def open_interest_reference(row):
            if row.open_interest is None:
                return AdvancedOptionsOpenInterestReference(
                    contract_id=row.contract_id,
                    contract_ticker=row.contract_ticker,
                    underlyer=row.underlyer,
                    availability=ReferenceAvailability.UNAVAILABLE,
                    known_at=known_at,
                    reason_codes=("MISSING_PRIOR_OPEN_INTEREST",),
                )
            return AdvancedOptionsOpenInterestReference(
                contract_id=row.contract_id,
                contract_ticker=row.contract_ticker,
                underlyer=row.underlyer,
                availability=ReferenceAvailability.AVAILABLE,
                known_at=known_at,
                baseline_id=uuid5(
                    NAMESPACE_URL,
                    f"stockscreener:c8-oi:{row.contract_ticker}:"
                    f"{claim.session_date}",
                ),
                settlement_session=settlement,
                observed_session=claim.session_date,
                open_interest=row.open_interest,
                source="massive",
                date_basis="PROVIDER_CHAIN_SNAPSHOT_PRIOR_SESSION",
                observed_at=captured_at,
                received_at=captured_at,
                payload_sha256=canonical_sha256(
                    snapshots[row.contract_ticker]
                ),
            )
        oi = tuple(
            open_interest_reference(row)
            for row in admission.contracts
        )
        volatility, valuations, metrics = self._opening_reference_inputs(
            cursor,
            claim,
            admission=admission,
            known_at=known_at,
            hard_stop=hard_stop,
            history_source_cohort_id=history_source_cohort_id,
        )
        cursor.execute(
            "SELECT COALESCE(MAX(reference_generation),0)+1 "
            "FROM rt.advanced_options_reference_states"
        )
        generation = int(cursor.fetchone()[0])
        state = build_advanced_options_reference_state(
            reference_generation=generation,
            session_date=claim.session_date,
            known_at=known_at,
            valid_until=hard_stop,
            reference_policy_sha256=canonical_sha256({
                "policy": "C8_OPTIONS_REFERENCE",
                "flow_policy_sha256": flow_policy_sha256,
            }),
            data_membership_sha256=None,
            contract_scope_sha256=contract_scope_sha256,
            underlyings=claim.option_underlyings,
            open_interest=oi,
            historical_volatility=volatility,
            valuation_inputs=valuations,
            equity_metrics=metrics,
        )
        persist_advanced_options_reference_state_cursor(cursor, state)
        first_cycle_id = uuid5(
            NAMESPACE_URL,
            f"stockscreener:c8-reference-freeze:{claim.session_date}",
        )
        cursor.execute(
            "INSERT INTO rt.advanced_options_reference_session_freezes ("
            "session_date,state_id,first_cycle_id,consumed_at"
            ") VALUES (%s,%s,%s,%s) ON CONFLICT (session_date) "
            "DO NOTHING",
            (
                claim.session_date,
                str(state.state_id),
                str(first_cycle_id),
                known_at,
            ),
        )
        return OpeningReferenceEvidence.from_reference_state(state)

    def _opening_reference_inputs(
        self,
        cursor,
        claim,
        *,
        admission,
        known_at,
        hard_stop,
        history_source_cohort_id,
    ):
        cursor.execute(
            "SELECT intent.ticker,binding.security_id::text "
            "FROM rt.realtime_desired_member_intents AS intent "
            "JOIN rt.realtime_desired_member_bindings AS binding "
            "USING(intent_id) "
            "WHERE intent.revision_id=%s "
            "AND intent.ticker=ANY(%s) "
            "AND intent.member_kind IN ('EQUITY','SECTOR_ETF')",
            (
                str(claim.revision_id),
                list(claim.option_underlyings),
            ),
        )
        security_ids = {
            str(row[0]): UUID(str(row[1])) for row in cursor.fetchall()
        }
        spots = {
            row.underlyer: (row.spot, security_ids[row.underlyer])
            for row in admission.contracts
        }
        if set(spots) != set(claim.option_underlyings):
            raise AdvancedOptionsPreparationRetryable(
                "opening reference needs an admitted contract "
                "per Options underlying"
            )
        with cursor.connection.cursor(
            cursor_factory=RealDictCursor,
        ) as reference_cursor:
            try:
                (
                    volatility,
                    valuations,
                    metrics,
                    missing,
                ) = load_opening_reference_inputs_cursor(
                    reference_cursor,
                    session_date=claim.session_date,
                    known_at=known_at,
                    valid_until=hard_stop,
                    underlyings=claim.option_underlyings,
                    contracts=admission.contracts,
                    spots=spots,
                    history_cohort_id=UUID(str(history_source_cohort_id)),
                    model_bundle_sha256=_C8_MODEL_BUNDLE_SHA256,
                    valuation_policy_sha256=_C8_VALUATION_POLICY_SHA256,
                )
            except ValueError as error:
                raise AdvancedOptionsPreparationRetryable(
                    f"opening reference inputs rejected: {error}"
                ) from error
        if missing:
            raise AdvancedOptionsPreparationRetryable(
                "opening reference inputs unavailable: "
                + ",".join(missing)
            )
        return volatility, valuations, metrics

    def _selection_plan(
        self,
        claim,
        *,
        admission,
        readiness,
        reference,
        acquisition,
        capture,
        allocation,
    ):
        policy = load_advanced_options_selection_c6_policy()
        flow_policy = load_advanced_options_flow_policy()
        catalog_members = {
            row.contract_ticker: C6SelectionMember(
                contract_id=row.contract_id,
                contract_ticker=row.contract_ticker,
                underlying=row.underlyer,
                expiration=row.expiration_date,
                strike=row.strike,
                option_side=(
                    OptionSide.CALL
                    if row.contract_type == "CALL"
                    else OptionSide.PUT
                ),
                multiplier=Decimal("100"),
                deliverable="STANDARD",
                catalog_version_id=row.catalog_version_id,
                catalog_payload_sha256=row.catalog_payload_sha256,
                matching_strategies=(),
                contract_roles=("ALLOCATED_CONTRACT",),
                selection_reasons=("C8_DESIRED_STATE",),
                evidence_references=tuple(
                    value
                    for value in (
                        row.snapshot_payload_sha256,
                        row.open_interest_member_sha256,
                    )
                    if value is not None
                ),
                # O-3 (Nov 15): every underlying has a flow tier (the policy's default tier for names it does not
                # list), so flow eligibility depends on the DTE lane only.
                flow_eligible=(
                    flow_policy.lane_for(
                        (row.expiration_date - claim.session_date).days
                    )
                    is not None
                ),
            )
            for row in admission.contracts
        }
        if allocation is None:
            if (
                not self._exact_four_compatibility
                or len(catalog_members) != 4
            ):
                raise AdvancedOptionsPreparationTerminal(
                    "unprofiled selection is limited to explicit "
                    "exact-four compatibility"
                )
            members = tuple(catalog_members.values())
            active_budget = len(members)
            quote_contract_ceiling = 1000
            quote_slot_reserve = (
                quote_contract_ceiling - active_budget
            )
            admission_profile_version = None
            admission_profile_sha256 = None
            allocation_document = None
            allocation_coverage = ()
        else:
            members = c6_members_from_activity_allocation(
                allocation,
                catalog_members=catalog_members,
            )
            if {
                row.contract_ticker for row in members
            } != {
                row.contract_ticker
                for row in admission.contracts
            }:
                raise AdvancedOptionsPreparationTerminal(
                    "allocated membership diverges from opening admission"
                )
            active_budget = allocation.active_contract_budget
            quote_contract_ceiling = (
                allocation.quote_contract_ceiling
            )
            quote_slot_reserve = allocation.quote_slot_reserve
            admission_profile_version = allocation.profile_version
            admission_profile_sha256 = allocation.profile_sha256
            allocation_document = (
                activity_momentum_allocation_payload(allocation)
            )
            allocation_coverage = (
                c6_coverage_from_activity_allocation(allocation)
            )
        capacity = C6ConnectionCapacity(
            account_alias="MASSIVE_ADVANCED",
            provider_cluster="OPTIONS",
            configured_cluster_connection_limit=1,
            provider_cluster_connection_limit=1,
            active_cluster_connections=0,
            proposed_physical_connections=1,
            quote_contract_ceiling=quote_contract_ceiling,
            active_quote_contract_budget=active_budget,
            quote_slot_reserve=quote_slot_reserve,
            maximum_contracts_per_logical_shard=(
                self._maximum_contracts_per_logical_shard
            ),
        )
        selection_observed_at = max(
            admission.prepared_at,
            reference.known_at,
        )
        missing_oi_underlyings = {
            row.underlyer
            for row in admission.contracts
            if row.open_interest is None
        }
        return build_c6_selection_plan(
            session_date=claim.session_date,
            desired_revision_id=claim.revision_id,
            desired_snapshot_sha256=claim.desired_snapshot_sha256,
            selection_policy=policy,
            members=members,
            readiness=tuple(
                C6UnderlyingReadiness(
                    underlying=ticker,
                    catalog=C6ReadinessState.AVAILABLE,
                    open_interest=(
                        C6ReadinessState.NOT_REQUIRED
                        if ticker in missing_oi_underlyings
                        else C6ReadinessState.AVAILABLE
                    ),
                    history=C6ReadinessState.AVAILABLE,
                    feed_states=(
                        ("OPTION_QUOTE", C6ReadinessState.AVAILABLE),
                        ("OPTION_TRADE", C6ReadinessState.AVAILABLE),
                    ),
                    reason_codes=(
                        ("MISSING_PRIOR_OPEN_INTEREST",)
                        if ticker in missing_oi_underlyings
                        else ()
                    ),
                    observed_at=selection_observed_at,
                    source_as_of=reference.known_at,
                )
                for ticker in claim.option_underlyings
            ),
            capacity=capacity,
            strategy_policies=(
                load_strategy_policy_identity(
                    _C6_STRATEGY_POLICY_PATH
                ),
            ),
            catalog_identity=readiness.slot_set_member_sha256,
            reference_identity=reference.state_sha256,
            source_as_of=selection_observed_at,
            admission_profile_version=admission_profile_version,
            admission_profile_sha256=admission_profile_sha256,
            allocation_document=allocation_document,
            allocation_coverage=allocation_coverage,
            physical_owner_id=acquisition.owner_id,
            journal_generation=acquisition.authority.journal_generation,
        )
