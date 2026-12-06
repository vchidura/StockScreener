"""Provider-free Ticker Workspace contracts over retained realtime evidence."""
from collections import Counter
from collections.abc import Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
import json
import os
from math import isfinite
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5
from zoneinfo import ZoneInfo

import exchange_calendars

from equity.domain import (
    BarAvailabilityMode, BarSessionScope, BarSourceKind, EquityBarRevision,
    EvidenceType, SecurityReferenceRevision,
)
from equity.derivation import derive_advanced_sparse_minute_window
from equity.materialization import CHANNEL_VERSION, PATTERN_VERSION, SETUP_VERSION, _json_safe, bars_to_frame
from equity.polygon import canonical_json as evidence_canonical_json
from equity.ticker_contracts import (
    PATTERN_WATCH_INTERVALS, PATTERN_WATCH_POLICY, RETIRED_PATTERN_WATCH_INTERVALS,
    build_ticker_confluence_zones, setup_summary_row,
    sort_pattern_watch_rows,
)
from research.forming_patterns import detect_forming_patterns, summarize_cross_frame_patterns
from research.price_channels import detect_price_channel

from .contracts import canonical_json, canonical_sha256
from research.gics_sectors import effective_sector
from .equity_bar_adapter import RealtimeEquityBarFact
from .equity_interval_derivation import derive_realtime_interval_facts
from .equity_materialization_adapter import (
    RealtimeEquityMaterializationResult,
    materialize_realtime_equity_evidence,
)
from .equity_intraday_history import BoundedIntradayCounts, resolve_intraday_history_window
from .equity_portal_history import build_realtime_equity_portal_history_plan
from .pattern_watch_live import FORMING_INTERVALS, extend_publication, forming_bar_mode, forming_pattern_analysis
from .lineage_head import (
    BOUNDED_WORKSPACE_PAYLOAD_BYTES, assemble_lineage_head, group_head, reference_set, require_bounded_manifest,
    require_bounded_payload,
    revision_chain_sha256, rows_identity, workspace_set,
)
from .reference_continuity import source_manifest_continuity_fields
from .preflight import ProviderTier
from .portal_projection import build_portal_snapshot
from .screening_projection import RealtimeScreeningInput, produce_realtime_screening
from .ticker_references import chart_basis, chart_group_key, evidence_ref


TICKER_WORKSPACE_VERSION = "TICKER_WORKSPACE_V1"
TICKER_WORKSPACE_SUMMARY_VERSION = "TICKER_WORKSPACE_SUMMARY_V1"
PATTERN_WATCH_PUBLICATION_VERSION = "PATTERN_WATCH_V1"
SETUP_INTERVALS = ("30m", "1h", "1d", "1wk", "1mo")
# R78 (Nov 14): REALTIME_V2_PATTERN_WATCH=LIGHT - Pattern Watch's 30m and 1h frames run pattern and price-channel
# detection only on their 300-bar window, not the full evidence pipeline (features, scanners, portal strategies, EMA
# confirmation) a second time beside the 500-bar setup of the same interval. The rows are the same functions on the
# same frame, serialized as the evidence payloads were. They are not stored as evidence: the view becomes RELEASE_ONLY
# like the retired 5m/15m frames (its rows live in the release). Unset: today's behaviour.
PATTERN_WATCH_SWITCH = "REALTIME_V2_PATTERN_WATCH"
LIGHT_PATTERN_INTERVALS = ("30m", "1h")
# Review P2-2 (Nov 15): the mode is part of what a cycle's workspaces are (LIGHT frames name no pattern evidence), but
# not of its input identity. The stage that projects a cycle records it on the cycle's receipt (`build_id` suffix, so
# a FULL receipt is unchanged), and recovery projects in the recorded mode (`pattern_watch_mode`) instead of the
# current switch: a switch changed between the two stages would otherwise rebuild other workspaces (FULL -> LIGHT) or
# name evidence that was never written (LIGHT -> FULL).
PATTERN_WATCH_LIGHT_BUILD_SUFFIX = "+pattern-watch-light"
_PATTERN_WATCH_LIGHT: ContextVar = ContextVar("pattern_watch_light", default=None)


def pattern_watch_light(environ=None) -> bool:
    """The mode bound by `pattern_watch_mode` (a stage, recovery), else the switch. The projection reads it in the
    calling thread; R75-v2 shard workers read the switch, which is the value the computing stage bound."""
    if environ is None:
        bound = _PATTERN_WATCH_LIGHT.get()
        if bound is not None:
            return bound
    return (os.environ if environ is None else environ).get(PATTERN_WATCH_SWITCH, "").strip().upper() == "LIGHT"


@contextmanager
def pattern_watch_mode(light: bool):
    token = _PATTERN_WATCH_LIGHT.set(bool(light))
    try:
        yield
    finally:
        _PATTERN_WATCH_LIGHT.reset(token)


def bind_pattern_watch_build_id(build_id: str, light: bool) -> str:
    """The receipt's build identity with the projection's Pattern Watch mode (FULL: unchanged)."""
    if build_id.endswith(PATTERN_WATCH_LIGHT_BUILD_SUFFIX):
        raise ValueError("build identity already carries a Pattern Watch mode")
    return f"{build_id}{PATTERN_WATCH_LIGHT_BUILD_SUFFIX}" if light else build_id


def split_pattern_watch_build_id(build_id: str) -> tuple[str, bool]:
    """(producer build identity, light) of a receipt's build identity."""
    if build_id.endswith(PATTERN_WATCH_LIGHT_BUILD_SUFFIX):
        return build_id[:-len(PATTERN_WATCH_LIGHT_BUILD_SUFFIX)], True
    return build_id, False


def light_pattern_rows(window):
    """Pattern Watch rows of one interval window without the evidence pipeline: `detect_forming_patterns` and
    `detect_price_channel` on the frame `materialize_equity_evidence` builds (revisions ordered by bar start), each
    payload normalized as an evidence payload is (`_json_safe`, canonical JSON), so the rows equal the full path's."""
    revisions = tuple(fact.revision for fact in sorted(window, key=lambda fact: fact.revision.bar_start))
    frame = bars_to_frame(revisions)
    patterns = [json.loads(evidence_canonical_json(_json_safe(dict(pattern))))
                for pattern in detect_forming_patterns(frame, input_includes_forming_bar=False)]
    channel = detect_price_channel(frame)
    return patterns, (json.loads(evidence_canonical_json(_json_safe(dict(channel)))) if channel else None)
# The chart bodies the summary reads. They are not part of the stored workspace payload, which carries only
# references; the projection hands them to the summary producer in process.
SUMMARY_CHART_INTERVALS = ("1d", "1wk")
MISSING_PRODUCERS = {
    "1m": "NATIVE_1M_HISTORY_NOT_RETAINED",
    "fundamentals": "REALTIME_FUNDAMENTAL_REPORT_PRODUCER_UNAVAILABLE",
    "profile_fields": "REALTIME_EXTENDED_SECURITY_REFERENCE_UNAVAILABLE",
    "calendar": "REALTIME_TICKER_CALENDAR_PROJECTION_UNAVAILABLE",
}

CALENDAR_MODEL_VERSION = "realtime_ticker_calendar_v1"
OPTIONS_DATA_TIER = "15-MINUTE DELAYED RESEARCH DATA"


class TickerProjectionCancelled(RuntimeError):
    """The owning stage abandoned a projection before it could have effects."""


def _check_cancelled(
    should_stop: Callable[[], bool] | None,
) -> None:
    if should_stop is not None and should_stop():
        raise TickerProjectionCancelled("ticker projection was cancelled")


@dataclass(frozen=True, slots=True)
class RealtimeTickerWorkspaceProjection:
    """`snapshots` are the compact, by-reference workspaces that get hashed and stored. `summary_charts`
    (ticker -> interval -> chart points, only `SUMMARY_CHART_INTERVALS`) is the in-process side of what
    they reference: it feeds the summary producer and is never stored. `screening_generation` is the
    screening generation the workspaces' `cohort.generation` names; the compute stage persists it so the
    reader's current mode can resolve the cohort."""

    snapshots: tuple
    materializations: tuple[RealtimeEquityMaterializationResult, ...]
    pattern_materializations: tuple[RealtimeEquityMaterializationResult, ...] = ()
    summary_charts: dict = field(default_factory=dict)
    screening_generation: object = None
    unavailable_members: tuple = ()
    # Pattern Watch forming-bar analysis (REALTIME_V2_PATTERN_WATCH_FORMING_BAR RECORD / ON, in-session windows):
    # ticker -> interval -> patterns measured with today's developing bar. In process only, like `summary_charts`:
    # never part of a stored workspace, so the per-ticker workspace and its evidence are unchanged.
    pattern_forming: dict = field(default_factory=dict)


class TickerProjectionState:
    """In-process incremental state for the Ticker Workspace projection (V2-9, R0).

    A content-addressed memo, never a source of truth: every entry is keyed by a digest of the exact
    inputs it was computed from, and the projection recomputes that key from the current inputs each
    cycle, so a stale entry cannot be returned. Entries unused by the latest successful cycle are
    dropped, which bounds memory to one cycle's working set; a failed cycle keeps the previous set
    untouched. One projection runs at a time per deployment: the state is not thread-safe.
    """

    def __init__(self):
        self._previous = {}
        self._current = {}
        self.stats = Counter()

    @contextmanager
    def cycle(self):
        self._current = {}
        self.stats = Counter()
        completed = False
        try:
            yield self
            completed = True
        finally:
            if completed:
                self._previous = self._current
            self._current = {}

    def known(self, kind, key):
        slot = (kind, key)
        return slot in self._current or slot in self._previous

    def remember(self, kind, key, build):
        slot = (kind, key)
        if slot in self._current:
            return self._current[slot]
        if slot in self._previous:
            value = self._previous[slot]
            self.stats[f"{kind}_reused"] += 1
        else:
            value = build()
            self.stats[f"{kind}_built"] += 1
        self._current[slot] = value
        return value

    def facts(self, rows, inputs, *, should_stop=None):
        """Bar facts for rows, rebuilding only revisions not seen in the previous cycle. A revision is
        immutable, so (tier, revision id, payload hash) fully identifies the fact."""
        current, previous, tier = self._current, self._previous, inputs.provider_tier.value
        built = reused = 0
        prices = {}  # one ticker's facts share their Decimal prices
        facts = []
        for index, row in enumerate(rows):
            if index % 256 == 0:
                _check_cancelled(should_stop)
            slot = ("fact", tier, row["bar_revision_id"], row["payload_sha256"])
            fact = current.get(slot)
            if fact is None:
                fact = previous.get(slot)
                if fact is None:
                    fact = _fact(row, inputs, prices)
                    built += 1
                else:
                    reused += 1
                current[slot] = fact
            facts.append(fact)
        self.stats["fact_built"] += built
        self.stats["fact_reused"] += reused
        return tuple(facts)

    def __len__(self):
        return len(self._previous)


def _security(member):
    def decimal_value(name):
        value = member.get(name)
        return Decimal(str(value)) if value is not None else None

    return SecurityReferenceRevision(
        security_revision_id=UUID(str(member["security_revision_id"])),
        security_id=UUID(str(member["security_id"])), ticker=member["ticker"],
        active=bool(member.get("active", True)),
        company_name=member["company_name"], security_type=member["security_type"],
        primary_exchange=member["exchange"], effective_from=member["effective_from"],
        observed_at=member["observed_at"], payload_sha256=member["payload_sha256"],
        source="REALTIME_REFERENCE_V1", raw_payload_json="{}",
        cik=member.get("cik"), composite_figi=member.get("composite_figi"),
        share_class_figi=member.get("share_class_figi"), sic_code=member.get("sic_code"),
        sic_description=member.get("sic_description"), sector=effective_sector(member["ticker"], member.get("sector")),
        industry=member.get("industry"), list_date=member.get("list_date"),
        delisted_date=member.get("delisted_date"), weighted_shares=decimal_value("weighted_shares"),
        free_float=decimal_value("free_float"),
        free_float_percent=float(member["free_float_percent"]) if member.get("free_float_percent") is not None else None,
        market_cap=decimal_value("market_cap"),
    )


def _uuid(value):
    # Rows read from the database already carry UUID objects; only other representations are parsed.
    return value if type(value) is UUID else UUID(str(value))


def _price(value, prices):
    """Decimal(str(value)), sharing one Decimal per distinct non-zero float within `prices` (one ticker's facts):
    prices repeat across a ticker's bars, so most of a fact's Decimals become references. Zero keeps its sign
    (-0.0 == 0.0 as a key) and any other type is converted directly."""
    if type(value) is float and value:
        decimal = prices.get(value)
        if decimal is None:
            decimal = prices[value] = Decimal(str(value))
        return decimal
    return Decimal(str(value))


def _fact(row, inputs, prices=None):
    prices = {} if prices is None else prices
    vwap = row.get("vwap")
    return RealtimeEquityBarFact(
        cohort_id=_uuid(row["cohort_id"]),
        provider_tier=ProviderTier(row["provider_tier"]),
        instrument_id=row["instrument_id"],
        journal_generation=row.get("journal_generation"), stream_session_id=row.get("stream_session_id"),
        source_offset=row.get("source_offset"),
        revision=EquityBarRevision(
            bar_revision_id=_uuid(row["bar_revision_id"]),
            security_id=_uuid(row["security_id"]), ticker=row["ticker"],
            interval=row["interval"], session_date=row["session_date"],
            bar_start=row["bar_start"], bar_end=row["bar_end"],
            open_price=_price(row["open"], prices), high_price=_price(row["high"], prices),
            low_price=_price(row["low"], prices), close_price=_price(row["close"], prices),
            volume=Decimal(str(row["volume"])),
            vwap=_price(vwap, prices) if vwap is not None else None,
            transaction_count=row.get("transaction_count"), source_kind=BarSourceKind(row["source_kind"]),
            availability_mode=BarAvailabilityMode(row["availability_mode"]),
            is_final=row["is_final"], system_observed_at=row["observed_at"],
            replay_available_at=row["replay_available_at"],
            provider_published_at=row.get("provider_published_at"),
            adjusted=row["adjustment_basis"] == "ADJUSTED", payload_sha256=row["payload_sha256"],
            ingestion_segment_id=row["ingestion_segment_id"],
            source_bar_revision_ids=tuple([_uuid(value) for value in row["source_revision_ids"]]),
            session_scope=BarSessionScope(row["session_scope"]),
            quality_codes=tuple(row.get("quality_codes") or ()),
        ),
    )


def _close(left, right, rtol=1e-8, atol=1e-8):
    """`numpy.isclose` for two floats (finite values by tolerance, others only when equal)."""
    if isfinite(left) and isfinite(right):
        return abs(left - right) <= atol + rtol * abs(right)
    return left == right


def _same_aggregate(actual, expected):
    left, right = actual.revision, expected.revision
    return (
        (left.bar_start, left.bar_end, left.adjusted, left.source_bar_revision_ids)
        == (right.bar_start, right.bar_end, right.adjusted, right.source_bar_revision_ids)
        and _close(float(left.open_price), float(right.open_price))
        and _close(float(left.high_price), float(right.high_price))
        and _close(float(left.low_price), float(right.low_price))
        and _close(float(left.close_price), float(right.close_price))
        and _close(float(left.volume), float(right.volume))
    )


def _chart_point(fact):
    bar = fact.revision
    return dict(
        time=int(bar.bar_start.timestamp()), open=round(float(bar.open_price), 2),
        high=round(float(bar.high_price), 2), low=round(float(bar.low_price), 2),
        close=round(float(bar.close_price), 2), volume=int(bar.volume),
    )


def _manifest_value(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {key: _manifest_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_manifest_value(item) for item in value]
    return value


class _RowsBySecurity:
    """One cycle's rows grouped by security id, so a ticker reads its own rows instead of rescanning the whole
    cohort's (an O(N^2) cost over N tickers: every list holds about 90 rows per ticker). `of(security_id)` returns
    exactly what the filter it replaces returned, in the same order: with `shared_none` the rows without a
    security (cohort-wide events) are included, interleaved with the ticker's own at their original positions."""

    def __init__(self, rows, *, shared_none=False):
        self._own: dict[str, list] = {}
        self._shared: list = []
        for position, row in enumerate(rows):
            security_id = row.get("security_id") if shared_none else row["security_id"]
            if security_id is None:
                if shared_none:
                    self._shared.append((position, row))
            else:
                self._own.setdefault(str(security_id), []).append((position, row))

    def of(self, security_id: str) -> list:
        own = self._own.get(security_id, ())
        if not self._shared:
            return [row for _, row in own]
        return [row for _, row in sorted((*self._shared, *own), key=_position)]


def _position(entry):
    return entry[0]


def _calendar_projection(security, inputs, market_events, market_event_coverage):
    cutoff = inputs.cutoff
    decision_start = cutoff - timedelta(days=1)
    decision_end = cutoff + timedelta(hours=72)
    horizon_end = cutoff + timedelta(days=120)
    security_id = str(security.security_id)
    events = []
    for row in market_events:
        row_security_id = str(row["security_id"]) if row.get("security_id") is not None else None
        if row_security_id not in {None, security_id}:
            continue
        if (
            row["observed_at"] > cutoff or row["received_at"] > cutoff
            or row["valid_until"] <= cutoff
        ):
            raise ValueError("Ticker calendar event availability drift")
        if not decision_start.date() <= row["event_date"] <= horizon_end.date():
            continue
        event_timezone = ZoneInfo(row["event_timezone"])
        scheduled_time = datetime.combine(row["event_date"], time(12), event_timezone).astimezone(timezone.utc)
        events.append(dict(
            market_event_id=str(row["revision_id"]), event_type=row["event_type"],
            affected_underlying=security.ticker if row_security_id is not None else None,
            scheduled_time=scheduled_time.isoformat(), source=row["source"], source_key=row["event_key"],
            announcement_time=row["announced_at"].isoformat() if row.get("announced_at") else None,
            source_observed_at=row["observed_at"].isoformat(),
            first_observed_at=row["received_at"].isoformat(), confidence=row["time_precision"],
            status=row["status"], payload_sha256=row["payload_sha256"],
        ))
    events.sort(key=lambda row: (row["scheduled_time"], row["event_type"], row["source_key"]))

    coverage = []
    coverage_verdicts = {}
    for row in market_event_coverage:
        row_security_id = str(row["security_id"]) if row.get("security_id") is not None else None
        if row_security_id not in {None, security_id}:
            continue
        if row["checked_at"] > cutoff or row["valid_until"] <= cutoff:
            raise ValueError("Ticker calendar coverage availability drift")
        if row["window_start"] > decision_end.date() or row["window_end"] < decision_start.date():
            continue
        affected_underlying = security.ticker if row_security_id is not None else None
        coverage.append(dict(
            coverage_id=str(row["coverage_id"]), event_type=row["event_type"],
            affected_underlying=affected_underlying, window_start=str(row["window_start"]),
            window_end=str(row["window_end"]), source=row["source"],
            source_key=str(row["coverage_id"]), source_observed_at=row["checked_at"].isoformat(),
            first_observed_at=row["checked_at"].isoformat(), payload_sha256=row["evidence_sha256"],
        ))
        coverage_verdicts.setdefault(row["event_type"], set()).add(row["verdict"])
    coverage.sort(key=lambda row: (row["event_type"], row["source"], row["coverage_id"]))

    decision_events = [
        row for row in events
        if row["status"] != "CANCELED"
        and datetime.fromisoformat(row["scheduled_time"]).date() <= decision_end.date()
    ]

    def state(event_type, *, not_applicable=False):
        if not_applicable:
            return "NOT_APPLICABLE"
        verdicts = coverage_verdicts.get(event_type, set())
        if not verdicts or verdicts == {"UNAVAILABLE"}:
            return "UNAVAILABLE"
        if any(row["event_type"] == event_type for row in decision_events):
            return "BLOCKED"
        return "CLEAR"

    asset_type = "ETF" if security.security_type == "ETF" else "STOCK"
    earnings_state = state("EARNINGS", not_applicable=asset_type == "ETF")
    fed_state = state("FED_RATE_DECISION")
    available = fed_state != "UNAVAILABLE" and (asset_type == "ETF" or earnings_state != "UNAVAILABLE")
    observed_values = [
        datetime.fromisoformat(row["first_observed_at"])
        for row in events + coverage
    ]
    sources = sorted({row["source"] for row in events + coverage})
    return dict(
        available=available,
        reason=None if available else "EVENT_CALENDAR_COVERAGE_INCOMPLETE",
        data_tier=OPTIONS_DATA_TIER, generated_at=cutoff.isoformat(), as_of=cutoff.isoformat(),
        observed_at=max(observed_values).isoformat() if observed_values else None,
        policy_sha256=canonical_sha256((CALENDAR_MODEL_VERSION, events, coverage)),
        model_version=CALENDAR_MODEL_VERSION, provider_fetch_performed=False,
        execution_permission=False,
        data=dict(
            underlyer=security.ticker, asset_type=asset_type,
            configured_source=", ".join(sources) if sources else None,
            decision_window_start=decision_start.isoformat(), decision_window_end=decision_end.isoformat(),
            earnings_state=earnings_state, fed_state=fed_state, events=events, coverage=coverage,
        ),
    )


def _fundamental_projection(security, inputs, fundamental_reports):
    reports = []
    for row in fundamental_reports:
        if str(row["security_id"]) != str(security.security_id):
            continue
        if row["availability_time"] > inputs.cutoff or row["observed_at"] > inputs.cutoff:
            raise ValueError("Ticker fundamental report availability drift")
        metrics = dict(row["metrics"])
        reports.append(dict(
            fundamental_report_id=str(row["report_id"]), timeframe=row["timeframe"],
            fiscal_year=row.get("fiscal_year"), fiscal_quarter=row.get("fiscal_quarter"),
            period_end=str(row["period_end"]),
            filing_date=str(row["filing_date"]) if row.get("filing_date") else None,
            availability_time=row["availability_time"].isoformat(), source=row["source"],
            quality_codes=list(row.get("quality_codes") or ()), **metrics,
        ))
    reports.sort(
        key=lambda row: (row["availability_time"], row["period_end"], row["fundamental_report_id"]),
        reverse=True,
    )
    return _recent_fundamental_periods(reports)


# Nov 10 (G37): the Financials tab shows 8 quarters, 5 fiscal years and 8 TTM periods, each against the year before;
# keep that much (newest filing per period) so every window's workspace stays small once statements are loaded.
FUNDAMENTAL_PERIODS_KEPT = {"quarterly": 12, "annual": 6, "trailing_twelve_months": 12}


def _recent_fundamental_periods(reports):
    """`reports` newest availability first: the newest filing per (timeframe, period end), then the most recent periods
    of each timeframe, in the same order."""
    newest_filing, seen = [], set()
    for row in reports:
        key = (row["timeframe"], row["period_end"])
        if key not in seen:
            seen.add(key)
            newest_filing.append(row)
    keep = set()
    for timeframe in {row["timeframe"] for row in newest_filing}:
        periods = sorted({row["period_end"] for row in newest_filing if row["timeframe"] == timeframe}, reverse=True)
        keep.update((timeframe, period) for period in periods[:FUNDAMENTAL_PERIODS_KEPT.get(timeframe, 12)])
    return [row for row in newest_filing if (row["timeframe"], row["period_end"]) in keep]


def _fit_fundamentals_to_bound(payload, *, name, limit=BOUNDED_WORKSPACE_PAYLOAD_BYTES):
    """Nov 10 (G37 on live): with Financials loaded, 15 of 16 stock workspaces measured 134-149 KB against the
    128 KiB by-reference bound and every window dropped them. The bound stays (it guards against embedded bar and
    evidence bodies); a workspace over it keeps the newest Financials periods that fit and says so (INV-8). Any
    other oversize still fails the ticker as before."""
    size = len(canonical_json(payload).encode("ascii"))
    reports = payload["profile"]["fundamental_reports"]
    if size <= limit or not reports:
        return require_bounded_payload(payload, name=name, limit=limit)
    label = dict(fundamental_reports_status="TRIMMED_TO_WORKSPACE_BOUND", fundamental_reports_available=len(reports))
    excess = size - limit + len(canonical_json(label).encode("ascii")) + 2
    by_age = sorted(range(len(reports)), key=lambda index: (reports[index]["period_end"], -index))
    dropped = set()
    for index in by_age:
        if excess <= 0:
            break
        dropped.add(index)
        excess -= len(canonical_json(reports[index]).encode("ascii")) + 1
    trimmed = dict(payload, profile=dict(
        payload["profile"], **label,
        fundamental_reports=[row for index, row in enumerate(reports) if index not in dropped],
    ))
    return require_bounded_payload(trimmed, name=name, limit=limit)


def _has_fundamental_coverage(security, inputs, fundamental_coverage):
    rows = [
        row for row in fundamental_coverage
        if str(row["security_id"]) == str(security.security_id)
    ]
    if any(row["checked_at"] > inputs.cutoff or row["valid_until"] <= inputs.cutoff for row in rows):
        raise ValueError("Ticker fundamental coverage availability drift")
    return bool(rows)


def materialize_ticker_interval(
    inputs, security, bars, confirmations=(), *, interval, basis, policy_sha256, state=None,
):
    observed_at = max(fact.revision.system_observed_at for fact in (*bars, *confirmations))

    def source_identity(facts):
        return tuple((fact.cohort_id, fact.provider_tier.value, fact.instrument_id,
            fact.revision.bar_revision_id, fact.revision.payload_sha256) for fact in facts)

    identity = canonical_sha256((
        "ticker-materialization-input-v2",
        inputs.cohort_id, inputs.provider_tier.value, security.security_revision_id,
        security.payload_sha256, bars[0].instrument_id,
        interval, basis, policy_sha256,
        source_identity(bars), source_identity(confirmations), observed_at,
    ))

    def build():
        return materialize_realtime_equity_evidence(
            analysis_run_id=uuid5(NAMESPACE_URL, f"ticker-workspace:{identity}"),
            security=security, bars=bars, confirmation_bars=confirmations, observed_at=observed_at,
            target_cohort_id=inputs.cohort_id,
            target_provider_tier=inputs.provider_tier,
            target_instrument_id=bars[0].instrument_id,
        )

    result = build() if state is None else state.remember("materialization", identity, build)
    return identity, result


def completed_ticker_decision_windows(
    session,
    *,
    include_session_close: bool = True,
):
    calendar = exchange_calendars.get_calendar("XNYS")
    if not calendar.is_session(str(session)):
        raise ValueError("Ticker evidence history requires an XNYS session")
    opened = calendar.session_open(str(session)).to_pydatetime()
    closed = calendar.session_close(str(session)).to_pydatetime()
    windows = []
    for interval, width in (("30m", 30), ("1h", 60)):
        end = min(opened + timedelta(minutes=width), closed)
        while True:
            windows.append((interval, end))
            if end == closed:
                break
            end = min(end + timedelta(minutes=width), closed)
    if include_session_close:
        windows.append(("1d", closed))
        following = calendar.next_session(str(session)).date()
        if following.isocalendar()[:2] != session.isocalendar()[:2]:
            windows.append(("1wk", closed))
        if (following.year, following.month) != (session.year, session.month):
            windows.append(("1mo", closed))
    return tuple(sorted(windows, key=lambda row: (row[1], SETUP_INTERVALS.index(row[0]))))


def _fact_chain(group):
    return revision_chain_sha256((fact.revision.bar_revision_id, fact.revision.payload_sha256) for fact in group)


_INTRADAY_WIDTH_MINUTES = {
    "1m": 1,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "1h": 60,
}


@lru_cache(maxsize=1)
def _history_calendar():
    from options.calendar import OptionExchangeCalendar

    return OptionExchangeCalendar("XNYS")


def _listed_periods(sessions, interval, list_date):
    """G86 (Nov 15): the plan's adjusted periods that contain a trading day on or after the listing date (all of
    them when the listing date is unknown or before the depth)."""
    from .equity_history import adjusted_period_listed

    sessions = tuple(sessions)
    # Sessions ascend, so a listed first period means all are listed (the common case: one check per ticker).
    if list_date is None or not sessions or adjusted_period_listed(_history_calendar(), interval, sessions[0], list_date):
        return sessions
    return tuple(
        session for session in sessions
        if adjusted_period_listed(_history_calendar(), interval, session, list_date)
    )


def _listed_history_complete(interval, plan_sessions, stored, list_date):
    """G86 (Nov 23): the stored adjusted periods are the plan's, or (a member listed inside the depth: SNDK, SPCX) its
    listed periods, possibly without the first-trade gap periods right after the listing (`listed_history_matches`)."""
    from .equity_history import listed_history_matches

    return listed_history_matches(
        _history_calendar(), interval, plan_sessions,
        tuple(fact.revision.session_date for fact in stored), list_date,
    )


def _intraday_expected_count(calendar, plan, session, cutoff, interval):
    expected = plan.expected_count(interval, "RAW_UNADJUSTED")
    session_open = calendar.session_open(str(session)).to_pydatetime()
    session_close = calendar.session_close(str(session)).to_pydatetime()
    if cutoff >= session_close:
        return expected
    width = _INTRADAY_WIDTH_MINUTES[interval]
    duration = int((session_close - session_open).total_seconds() // 60)
    elapsed = max(0, int((cutoff - session_open).total_seconds() // 60))
    full_session_count = (duration + width - 1) // width
    return expected - full_session_count + elapsed // width


def _session_slices(group):
    slices = {}
    for fact in group:
        slices.setdefault(fact.revision.session_date, []).append(fact)
    return slices


def _bar_key(fact):
    return fact.revision.interval, fact.revision.adjusted, fact.revision.bar_start


def _keep_bar_key_winners(buckets, facts, ticker):
    """R96 (Nov 17): keeps one fact per bar key in `buckets` (in place) and returns the superseded source revisions.

    A provider correction of a finalized minute is a second final revision of its bar key (CVX and INTC 14:49, re-sent
    at 14:51:01 after the 5m bar 14:45 was derived from the first one). The window load lists every winner, one per
    bar key, before the source closure of the derived bars (`load_full_bars`, `_RetainedBars.result`), so the first
    fact of a bar key is its winner and a later one is a superseded revision a stored derived bar still names. Charts,
    counts and lineage heads keep the winners (what the current-bar view composes); the superseded revisions only verify
    the stored derived bars that name them (`_as_named_by`). A second revision no bar names is not a source closure
    row and still fails the ticker. Without a repeated bar key `buckets` is left untouched (the normal case)."""
    superseded = []
    for key, rows in buckets.items():
        if len({fact.revision.bar_start for fact in rows}) == len(rows):
            continue
        winners, seen = [], set()
        for fact in rows:
            if fact.revision.bar_start in seen:
                superseded.append(fact)
            else:
                seen.add(fact.revision.bar_start)
                winners.append(fact)
        buckets[key] = winners
    if superseded:
        named = {source for fact in facts for source in fact.revision.source_bar_revision_ids}
        stray = next((fact for fact in superseded if fact.revision.bar_revision_id not in named), None)
        if stray is not None:
            raise ValueError(
                f"duplicate canonical source window: {ticker} {stray.revision.interval} "
                f"bar_start={stray.revision.bar_start.isoformat()} revision {stray.revision.bar_revision_id} "
                "is not a derived bar's source"
            )
    return tuple(superseded)


def _as_named_by(sources, superseded, stored):
    """`sources` with a winner replaced by the superseded revision of its bar key that a `stored` derived bar names
    (R96), so each stored bar is re-derived from exactly the sources it was derived from. `sources` itself when no
    stored bar names a superseded revision."""
    if not superseded:
        return sources
    named = {source for fact in stored for source in fact.revision.source_bar_revision_ids}
    replacements = {_bar_key(fact): fact for fact in superseded if fact.revision.bar_revision_id in named}
    if not replacements:
        return sources
    return tuple(replacements.get(_bar_key(fact), fact) for fact in sources)


class _DerivationVerifier:
    """Verifies one ticker's stored derived intervals against their source bars, reusing verdicts.

    Intraday derivation (5m to 15m, 30m, 1h and 1d) is computed per session, so a verdict is keyed by
    (security revision, interval, session, source chain, stored chain): a new bar re-derives only its
    own session, never the retained history. Weekly derivation spans sessions and keeps one verdict
    per whole group. A verdict that raised is never stored.
    """

    def __init__(self, state, security, inputs, segment):
        self._state, self._security, self._inputs, self._segment = state, security, inputs, segment
        self._derived = {}
        self._slices = {}

    def _sparse_minute_expectation(self, stored, minutes):
        """CRWD empty minute (Nov 11): the stream finalizer derives a 5m window that had minutes without a trade by the
        sparse policy (MASSIVE_ADVANCED with gap-free stream coverage; the bar records `missing_no_trade_starts`), so
        it has fewer than five 1m sources and the dense re-derivation has no bar for it. Verify such a bar with the
        same sparse policy over the stored minutes of its window; anything else still has no expectation."""
        bar = stored.revision
        if not 1 <= len(bar.source_bar_revision_ids) < 5:
            return None
        window = tuple(
            fact.revision for fact in minutes
            if fact.revision.interval == "1m" and bar.bar_start <= fact.revision.bar_start < bar.bar_end
        )
        if not window:
            return None
        return SimpleNamespace(revision=derive_advanced_sparse_minute_window(
            self._security, window, window_start=bar.bar_start, window_end=bar.bar_end,
            observed_at=self._inputs.cutoff, ingestion_segment_id=self._segment,
        ))

    def _derive(self, interval, sources):
        if not sources:
            return ()
        return derive_realtime_interval_facts(
            self._security, sources, target_interval=interval,
            observed_at=self._inputs.cutoff, ingestion_segment_id=self._segment,
        )

    def _derive_identity_groups(self, interval, sources):
        by_identity = {}
        for fact in sources:
            by_identity.setdefault(
                (
                    fact.cohort_id,
                    fact.provider_tier,
                    fact.instrument_id,
                ),
                [],
            ).append(fact)
        return tuple(
            derived
            for rows in by_identity.values()
            for derived in self._derive(interval, tuple(rows))
        )

    def _sliced(self, label, group):
        if label not in self._slices:
            by_session = _session_slices(group)
            self._slices[label] = (by_session, {s: _fact_chain(rows) for s, rows in by_session.items()})
        return self._slices[label]

    def _prefetch(self, interval, source_by_session, sessions):
        todo = [session for session in sessions if (interval, session) not in self._derived]
        if not todo:
            return
        for session in todo:
            self._derived[(interval, session)] = []
        by_identity = {}
        for session in todo:
            rows = tuple(source_by_session.get(session, ()))
            identities = {
                (
                    fact.cohort_id,
                    fact.provider_tier,
                    fact.instrument_id,
                )
                for fact in rows
            }
            if len(identities) > 1:
                raise ValueError(
                    "Ticker derivation session mixes cohort, tier or instrument"
                )
            if rows:
                by_identity.setdefault(identities.pop(), []).extend(rows)
        for rows in by_identity.values():
            for fact in self._derive(interval, tuple(rows)):
                self._derived.setdefault(
                    (interval, fact.revision.session_date),
                    [],
                ).append(fact)

    def _sessions_total(self, kind, interval, source_label, sources, stored_label=None, stored=None):
        source_by, source_chain = self._sliced(source_label, sources)
        stored_by, stored_chain = self._sliced(stored_label, stored) if stored is not None else ({}, {})
        sessions = sorted(source_by.keys() | stored_by.keys())
        revision = self._security.security_revision_id
        keys = {s: (revision, interval, s, source_chain.get(s), stored_chain.get(s)) for s in sessions}
        self._prefetch(interval, source_by, [s for s in sessions if not self._state.known(kind, keys[s])])

        def build(session):
            expected = self._derived[(interval, session)]
            if stored is not None:
                rows = stored_by.get(session, ())
                by_start = {fact.revision.bar_start: fact for fact in expected}
                if len({fact.revision.bar_start for fact in rows}) != len(rows):
                    raise ValueError("Ticker interval source windows are duplicated")
                for fact in rows:
                    expected_fact = by_start.get(fact.revision.bar_start)
                    if expected_fact is None and interval == "5m":
                        expected_fact = self._sparse_minute_expectation(fact, source_by.get(session, ()))
                    if (
                        fact.revision.source_kind is not BarSourceKind.DERIVED
                        or expected_fact is None
                        or not _same_aggregate(fact, expected_fact)
                    ):
                        raise ValueError(
                            f"Ticker derived interval lineage/aggregate drift: {interval} "
                            f"session={session} bar_start={fact.revision.bar_start.isoformat()} "
                            f"source_kind={fact.revision.source_kind.value}"
                        )
            return len(expected)

        return sum(self._state.remember(kind, keys[s], lambda s=s: build(s)) for s in sessions)

    def windows(self, interval, source_label, sources):
        """Number of complete derived windows the sources support."""
        return self._sessions_total("derived_windows", interval, source_label, sources)

    def verify_sessions(self, interval, source_label, sources, stored_label, stored):
        """Check stored per-session derived bars; returns the expected window count."""
        return self._sessions_total("lineage_session", interval, source_label, sources, stored_label, stored)

    def verify_whole(self, interval, sources, stored):
        def build():
            expected = self._derive_identity_groups(interval, sources)
            by_start = {fact.revision.bar_start: fact for fact in expected}
            if len({fact.revision.bar_start for fact in stored}) != len(stored):
                raise ValueError("Ticker interval source windows are duplicated")
            if any(fact.revision.source_kind is not BarSourceKind.DERIVED
                   or fact.revision.bar_start not in by_start
                   or not _same_aggregate(fact, by_start[fact.revision.bar_start]) for fact in stored):
                raise ValueError(f"Ticker derived interval lineage/aggregate drift: {interval}")
            return len(expected)

        key = (self._security.security_revision_id, interval, _fact_chain(sources), _fact_chain(stored))
        return self._state.remember("lineage", key, build)

    def verify_mixed_whole(self, interval, sources, stored, native_source_kinds):
        def build():
            expected = self._derive_identity_groups(interval, sources)
            by_start = {fact.revision.bar_start: fact for fact in expected}
            if len({fact.revision.bar_start for fact in stored}) != len(stored):
                raise ValueError("Ticker interval source windows are duplicated")
            for fact in stored:
                if fact.revision.source_kind in native_source_kinds:
                    continue
                if (
                    fact.revision.source_kind is not BarSourceKind.DERIVED
                    or fact.revision.bar_start not in by_start
                    or not _same_aggregate(
                        fact,
                        by_start[fact.revision.bar_start],
                    )
                ):
                    raise ValueError(
                        f"Ticker mixed interval lineage/aggregate drift: {interval}"
                    )
            return len(expected)

        key = (
            self._security.security_revision_id,
            f"{interval}:mixed",
            _fact_chain(sources),
            _fact_chain(stored),
        )
        return self._state.remember("lineage", key, build)


def project_realtime_ticker_evidence_history(inputs):
    plan = build_realtime_equity_portal_history_plan(inputs.session, equity_ticker_count=len(inputs.members))
    if any(
        row["bar_end"] > inputs.cutoff or row["observed_at"] > inputs.recorded_by
        or any(row.get(key) is not None and row[key] > inputs.recorded_by
               for key in ("created_at", "replay_available_at", "provider_published_at"))
        for row in inputs.bars
    ):
        raise ValueError("Ticker evidence history exceeds its actual known-by time")
    results = []
    for member in sorted(inputs.members, key=lambda row: row["ticker"]):
        security = _security(member)
        facts = tuple(_fact(row, inputs) for row in inputs.bars if row["ticker"] == security.ticker)
        for interval, market_cutoff in completed_ticker_decision_windows(inputs.session):
            basis = "ADJUSTED" if interval in {"1d", "1wk", "1mo"} else "RAW_UNADJUSTED"
            primary = tuple(sorted((fact for fact in facts
                if fact.revision.interval == interval and fact.revision.adjusted == (basis == "ADJUSTED")
                and fact.revision.bar_end <= market_cutoff), key=lambda fact: fact.revision.bar_start))
            if interval in {"30m", "1h"}:
                primary = primary[-500:]
            elif interval == "1d":
                primary = primary[-len(plan.adjusted_sessions):]
            if len(primary) < 50 or primary[-1].revision.bar_end != market_cutoff:
                raise ValueError(f"Ticker history lacks completed {interval} coverage for {security.ticker}")
            confirmation_interval = {"1h": "1d", "1d": "1h", "1wk": "1d", "1mo": "1wk"}.get(interval)
            confirmations = tuple(sorted((fact for fact in facts
                if fact.revision.interval == confirmation_interval
                and fact.revision.adjusted == (confirmation_interval != "1h")
                and fact.revision.bar_end <= market_cutoff), key=lambda fact: fact.revision.bar_start))
            if confirmation_interval == "1d":
                confirmations = confirmations[-len(plan.adjusted_sessions):]
            results.append(materialize_ticker_interval(
                inputs, security, primary, confirmations, interval=interval, basis=basis,
                policy_sha256=plan.policy_sha256,
            )[1])
    return tuple(results)


@lru_cache(maxsize=1)
def _ticker_code_sha256():
    return canonical_sha256(Path(__file__).read_text(encoding="utf-8"))


def project_realtime_ticker_workspace(
    inputs: RealtimeScreeningInput, *, market_events=(), market_event_coverage=(),
    fundamental_reports=(), fundamental_coverage=(), state: TickerProjectionState | None = None,
    should_stop: Callable[[], bool] | None = None, member_filter=None, screening_override=None,
    intraday_depth=None, screening_quality_by_instrument=None,
    complete_session_history: bool | None = None,
):
    """Pass a long-lived `state` to reuse unchanged facts, derivation checks and interval
    materializations across cycles. The result is identical with or without it.

    R75-v2 (Nov 14, `ticker_projection_shards`): `member_filter` projects only those tickers' workspaces (an empty
    set: the shared prologue and the screening only), and `screening_override` supplies the cycle's screening
    generation instead of computing it. Both default to the serial cycle, unchanged.

    R83-0 (Nov 17, `equity_intraday_history`): `intraday_depth` (the depth the input was loaded with; None = the
    full history, unchanged) charts the depth's 1m/5m/15m sessions and re-verifies derived bars only inside it."""
    state = TickerProjectionState() if state is None else state
    _check_cancelled(should_stop)
    with state.cycle():
        return _project_realtime_ticker_workspace(
            inputs, market_events=market_events, market_event_coverage=market_event_coverage,
            fundamental_reports=fundamental_reports, fundamental_coverage=fundamental_coverage,
            state=state, should_stop=should_stop, member_filter=member_filter,
            screening_override=screening_override, intraday_depth=intraday_depth,
            screening_quality_by_instrument=screening_quality_by_instrument,
            complete_session_history=complete_session_history,
        )


def _project_realtime_ticker_workspace(
    inputs, *, market_events, market_event_coverage, fundamental_reports, fundamental_coverage, state,
    should_stop, member_filter=None, screening_override=None, intraday_depth=None,
    screening_quality_by_instrument=None,
    complete_session_history=None,
):
    _check_cancelled(should_stop)
    calendar = exchange_calendars.get_calendar("XNYS")
    if (
        complete_session_history is not None
        and type(complete_session_history) is not bool
    ):
        raise TypeError(
            "complete_session_history must be bool or None"
        )
    close = calendar.session_close(str(inputs.session)).to_pydatetime()
    if (
        complete_session_history is True
        and inputs.cutoff < close
    ):
        raise ValueError(
            "completed ticker history requires the session close"
        )
    before_session_close = inputs.cutoff < close
    exclude_session_close_decisions = (
        complete_session_history is False
        or (
            complete_session_history is None
            and before_session_close
        )
    )
    history_session = (
        calendar.previous_session(str(inputs.session)).date()
        if exclude_session_close_decisions
        else inputs.session
    )
    plan = build_realtime_equity_portal_history_plan(
        history_session,
        equity_ticker_count=len(inputs.members),
    )
    intraday_plan = (
        build_realtime_equity_portal_history_plan(
            inputs.session,
            equity_ticker_count=len(inputs.members),
        )
        if exclude_session_close_decisions
        else plan
    )
    # R83-0: the bounded 1m/5m/15m sessions and their expected counts (None: the plan's, unchanged).
    intraday_window = (
        None if intraday_depth is None else resolve_intraday_history_window(inputs.session, intraday_depth)
    )
    intraday_counts = intraday_plan if intraday_window is None else BoundedIntradayCounts(intraday_plan, intraday_window)
    allowed = {(interval, basis) for interval, basis, _ in plan.expected_counts_per_ticker}
    if any((row["interval"], row["adjustment_basis"]) not in allowed for row in inputs.bars):
        raise ValueError("Ticker retained interval/basis contract drift")
    keys = [str(row["bar_revision_id"]) for row in inputs.bars]
    indexed = dict(zip(keys, inputs.bars))
    screening_sessions = frozenset(plan.adjusted_sessions[-283:])
    selected = {
        key for key, row in indexed.items()
        if row["interval"] == "1d" and row["adjustment_basis"] == "ADJUSTED"
        and row["session_date"] in screening_sessions
        or row["interval"] == "1d" and row["session_date"] >= plan.raw_sessions[-20]
        or row["interval"] == "1h"
        and row["session_date"] >= intraday_plan.raw_sessions[-20]
    }
    pending = list(selected)
    while pending:
        _check_cancelled(should_stop)
        row = indexed[pending.pop()]
        for source in row["source_revision_ids"]:
            key = str(source)
            if key not in indexed:
                if intraday_window is not None:
                    continue  # R83-0: outside the verified depth the stored lineage is accepted (not loaded)
                raise ValueError("Ticker causal bar evidence is missing")
            if key not in selected:
                selected.add(key)
                pending.append(key)
    # Reuse the established exact-reference, action, split, scale and daily-cohort gates.
    screening = screening_override if screening_override is not None else produce_realtime_screening(
        replace(inputs, bars=tuple(row for key, row in zip(keys, inputs.bars) if key in selected)),
        **(
            {"quality_by_instrument": screening_quality_by_instrument}
            if screening_quality_by_instrument
            else {}
        ),
    )
    _check_cancelled(should_stop)
    code_sha256 = _ticker_code_sha256()
    adjusted_session_set = frozenset(plan.adjusted_sessions)
    raw_session_sets = {
        "1m": frozenset(intraday_plan.one_minute_sessions),
        "5m": frozenset(intraday_plan.raw_sessions),
        "15m": frozenset(intraday_plan.raw_sessions),
        "30m": frozenset(intraday_plan.raw_sessions),
        "1h": frozenset(intraday_plan.raw_sessions),
        "1d": frozenset(plan.raw_sessions),
    }
    if intraday_window is not None:
        raw_session_sets.update(intraday_window.session_sets())
    rows_by_ticker = {}
    for row in inputs.bars:
        rows_by_ticker.setdefault(row["ticker"], []).append(row)
    snapshots = []
    materializations = []
    pattern_materializations = []
    summary_charts = {}
    pattern_forming = {}
    forming_mode = forming_bar_mode() if before_session_close else "OFF"
    # Grouped once per cycle: each ticker reads only its own rows (see _RowsBySecurity).
    actions_by_security = _RowsBySecurity(inputs.actions)
    coverage_by_security = _RowsBySecurity(inputs.coverage)
    events_by_security = _RowsBySecurity(market_events, shared_none=True)
    event_coverage_by_security = _RowsBySecurity(market_event_coverage, shared_none=True)
    reports_by_security = _RowsBySecurity(fundamental_reports)
    fundamental_coverage_by_security = _RowsBySecurity(fundamental_coverage)
    provider_tier, cutoff = inputs.provider_tier.value, inputs.cutoff
    native_source_kinds = {BarSourceKind.NATIVE_REST}
    if provider_tier == "MASSIVE_ADVANCED":
        native_source_kinds.add(BarSourceKind.REALTIME_STREAM)
    recorded_by = inputs.recorded_by  # known_by, else the cutoff: the bound of every recording clock below
    # Per-ticker outcome (G102 A2, Nov 7): a member screening could not compute, or whose workspace fails a
    # check, gets no workspace this window and is recorded with the reason; the other members publish. Only a
    # ValueError (a data check) is a per-ticker outcome; cancellation and programming errors still fail the cycle.
    screening_unavailable = {
        item["ticker"]: item["reason"] for item in screening.manifest.get("source_unavailable_members") or ()
    }
    unavailable_members = []
    for member in sorted(inputs.members, key=lambda row: row["ticker"]):
        if member_filter is not None and member["ticker"] not in member_filter:
            continue  # R75: another worker's block (or the parent's screening-only pass)
        _check_cancelled(should_stop)
        if member["ticker"] in screening_unavailable:
            unavailable_members.append(dict(
                ticker=member["ticker"], security_id=str(member["security_id"]), stage="SCREENING",
                reason=screening_unavailable[member["ticker"]],
            ))
            continue
        marks = (len(snapshots), len(materializations), len(pattern_materializations))
        try:
            security = _security(member)
            own_security_id = str(security.security_id)
            own = rows_by_ticker.get(security.ticker, [])
            security_text, cohort_text = str(security.security_id), str(inputs.cohort_id)
            for row in own:
                row_security, row_cohort = row["security_id"], row["cohort_id"]
                target_identity = (
                    (
                        row_cohort == inputs.cohort_id
                        if type(row_cohort) is UUID
                        else str(row_cohort) == cohort_text
                    )
                    and row["provider_tier"] == provider_tier
                )
                history_identity = (
                    inputs.history_source_cohort_id is not None
                    and inputs.history_source_provider_tier is not None
                    and inputs.history_before is not None
                    and inputs.history_binding_sha256 is not None
                    and (
                        row_cohort == inputs.history_source_cohort_id
                        if type(row_cohort) is UUID
                        else str(row_cohort)
                        == str(inputs.history_source_cohort_id)
                    )
                    and row["provider_tier"]
                    == inputs.history_source_provider_tier.value
                    and row["bar_end"] < inputs.history_before
                ) or any(scope.matches(row) for scope in inputs.history_scopes)
                replay, published, created = (
                    row.get("replay_available_at"), row.get("provider_published_at"), row.get("created_at"))
                if (
                    (row_security != security.security_id if type(row_security) is UUID else str(row_security) != security_text)
                    or not (target_identity or history_identity)
                    or row["instrument_id"] != member["instrument_id"]
                    or not row["is_final"] or row["session_scope"] != "RTH"
                    or row["bar_end"] > cutoff or row["observed_at"] > recorded_by
                    or (replay is not None and replay > recorded_by)
                    or (published is not None and published > recorded_by)
                    or (created is not None and created > recorded_by)
                ):
                    raise ValueError(f"Ticker source identity/availability drift: {security.ticker}")
            facts = state.facts(
                own,
                inputs,
                should_stop=should_stop,
            )
            if len({fact.revision.bar_revision_id for fact in facts}) != len(facts):
                raise ValueError("Ticker source revisions are duplicated")
            buckets = {}
            for fact in facts:
                buckets.setdefault((fact.revision.interval, fact.revision.adjusted), []).append(fact)
            superseded = _keep_bar_key_winners(buckets, facts, security.ticker)  # R96
            groups = {
                (interval, basis): tuple(sorted(
                    (fact for fact in buckets.get((interval, basis == "ADJUSTED"), ())
                     if (
                         (interval, basis) != ("1d", "ADJUSTED")
                         or fact.revision.session_date in adjusted_session_set
                     )
                     and (
                         basis != "RAW_UNADJUSTED"
                         or interval not in raw_session_sets
                         or fact.revision.session_date in raw_session_sets[interval]
                     )),
                    key=lambda fact: fact.revision.bar_start,
                ))
                for interval, basis, _ in plan.expected_counts_per_ticker
            }
            chains = {
                key: revision_chain_sha256(
                    (fact.revision.bar_revision_id, fact.revision.payload_sha256) for fact in group
                ) for key, group in groups.items() if group
            }
            missing = dict(MISSING_PRODUCERS)
            own_reports = reports_by_security.of(own_security_id)
            own_fundamental_coverage = fundamental_coverage_by_security.of(own_security_id)
            own_events = events_by_security.of(own_security_id)
            own_event_coverage = event_coverage_by_security.of(own_security_id)
            profile_reports = _fundamental_projection(security, inputs, own_reports)
            fundamentals_covered = _has_fundamental_coverage(security, inputs, own_fundamental_coverage)
            if profile_reports and not fundamentals_covered:
                raise ValueError("Ticker fundamental reports require retained coverage")
            if fundamentals_covered:
                missing.pop("fundamentals")
            available = {}
            five = groups[("5m", "RAW_UNADJUSTED")]
            five_sessions = intraday_plan.raw_sessions if intraday_window is None else intraday_window.sessions("5m")
            five_expected = _intraday_expected_count(
                calendar, intraday_counts, inputs.session, inputs.cutoff, "5m",
            )
            if five:
                five_visible_expected = _intraday_expected_count(
                    calendar,
                    intraday_counts,
                    inputs.session,
                    min(inputs.cutoff, five[-1].revision.bar_end),
                    "5m",
                )
                if len(five) != five_visible_expected:
                    missing["raw_history"] = "NATIVE_5M_HISTORY_INCOMPLETE"
                elif tuple(sorted({fact.revision.session_date for fact in five})) != five_sessions:
                    raise ValueError("Ticker native 5m sessions drift")
                elif any(
                    fact.revision.source_kind not in native_source_kinds
                    and not (
                        # Stream sessions keep their derived 5m. The identity gate above bounds each
                        # row to this cohort or its bound history, and the lineage check below proves it.
                        provider_tier == "MASSIVE_ADVANCED"
                        and fact.provider_tier == inputs.provider_tier
                        and fact.revision.source_kind is BarSourceKind.DERIVED
                        # CRWD empty minute (Nov 11): a quiet minute (no provider bar) leaves fewer than five
                        # 1m sources; the verifier below re-derives each session from the stored minutes.
                        and 1 <= len(fact.revision.source_bar_revision_ids) <= 5
                    )
                    for fact in five
                ):
                    raise ValueError("Ticker 5m history source drift")
                else:
                    available["5m"] = five
                    if five_visible_expected < five_expected:
                        missing["raw_history"] = "LATEST_5M_FINALIZATION_PENDING"
            else:
                missing["raw_history"] = "NATIVE_5M_HISTORY_NOT_RETAINED"
            one = groups[("1m", "RAW_UNADJUSTED")]
            one_sessions = (
                intraday_plan.one_minute_sessions if intraday_window is None else intraday_window.sessions("1m")
            )
            one_expected = _intraday_expected_count(
                calendar, intraday_counts, inputs.session, inputs.cutoff, "1m",
            )
            if (
                len(one) == one_expected
                and tuple(sorted({fact.revision.session_date for fact in one})) == one_sessions
                and all(fact.revision.source_kind in native_source_kinds for fact in one)
            ):
                available["1m"] = one
                missing.pop("1m")
            else:
                missing["chart:1m"] = "NATIVE_1M_HISTORY_INCOMPLETE"
            monthly = groups[("1mo", "ADJUSTED")]
            own_actions = actions_by_security.of(own_security_id)
            if any(row["action_type"] == "SPLIT" and plan.raw_start <= row["effective_date"] <= plan.raw_end
                   for row in own_actions):
                # G95 (Nov 6): a split inside the raw window mixes price scales in this ticker's raw intraday history.
                # Label it for review on this ticker instead of failing every member's window (CRWD 1:4 on 2026-07-02).
                missing["raw_history"] = "RAW_SPLIT_WINDOW_REVIEW"
            adjusted = groups[("1d", "ADJUSTED")]
            segment = uuid5(NAMESPACE_URL, f"ticker-lineage-check:{inputs.cohort_id}:{security.ticker}")
            verifier = _DerivationVerifier(state, security, inputs, segment)
            stream_five = tuple(
                fact for fact in five
                if fact.revision.source_kind is BarSourceKind.DERIVED
                # R83-0: re-derived from their minutes inside the 1m sessions; older ones keep their stored lineage
                and (intraday_window is None or fact.revision.session_date in raw_session_sets["1m"])
            )
            if stream_five:
                # The source closure holds the parents of sessions older than the 1m chart window.
                stream_sessions = {fact.revision.session_date for fact in stream_five}
                stream_minutes = tuple(sorted(
                    (
                        # R96: each stored 5m is re-derived from the minutes it names, a superseded one included
                        fact for fact in _as_named_by(buckets.get(("1m", False), ()), superseded, stream_five)
                        if fact.revision.session_date in stream_sessions
                        and fact.revision.source_kind in native_source_kinds
                    ),
                    key=lambda fact: fact.revision.bar_start,
                ))
                if {fact.revision.session_date for fact in stream_minutes} != stream_sessions:
                    raise ValueError("Ticker derived 5m requires native minute history")
                verifier.verify_sessions(
                    "5m",
                    "1m:session",
                    stream_minutes,
                    "5m:session",
                    stream_five,
                )
            complete_raw_sessions = len(five_sessions) - int(before_session_close)
            if (
                "5m" in available
                and verifier.windows("1d", "5m", available["5m"]) != complete_raw_sessions
            ):
                raise ValueError("Ticker native 5m session windows are incomplete")
            adjusted_sources = tuple(sorted(buckets.get(("1d", True), ()), key=lambda fact: fact.revision.bar_start))
            # G86 (Nov 15): a ticker listed inside the history depth (SNDK, ARM) has weekly and monthly bars from its
            # listing period only; the periods before the listing do not exist and are not required. G86 (Nov 23): the
            # first-trade gap periods right after the listing (SNDK when-issued weeks) have no bar either.
            if (
                _listed_history_complete("1mo", plan.monthly_sessions, monthly, security.list_date)
                and all(
                    fact.revision.source_kind in (
                        *native_source_kinds,
                        BarSourceKind.DERIVED,
                    )
                    for fact in monthly
                )
            ):
                verifier.verify_mixed_whole(
                    "1mo",
                    adjusted_sources,
                    monthly,
                    native_source_kinds,
                )
                available["1mo"] = monthly
            else:
                missing["chart:1mo"] = (
                    "NATIVE_ADJUSTED_MONTHLY_HISTORY_INCOMPLETE"
                )
            for interval, basis, expected_count in plan.expected_counts_per_ticker:
                if (interval, basis) == ("1d", "ADJUSTED") or interval in {"1m", "5m", "1mo"}:
                    continue
                stored = groups[(interval, basis)]
                sources = (
                    adjusted_sources
                    if basis == "ADJUSTED"
                    else tuple(sorted(
                        (
                            fact
                            for fact in buckets.get(("5m", False), ())
                            if fact.revision.session_date in raw_session_sets["1d"]
                        ),
                        key=lambda fact: fact.revision.bar_start,
                    ))
                    if interval == "1d"
                    else available.get("5m", ())
                )
                source_label = "5m:daily" if interval == "1d" and basis == "RAW_UNADJUSTED" else "5m"
                if not stored or not sources:
                    missing[f"chart:{interval}"] = "RETAINED_INTERVAL_UNAVAILABLE"
                    continue
                if interval == "1wk" and any(
                    fact.revision.source_kind in native_source_kinds for fact in stored
                ):
                    if not (
                        len(stored) == expected_count
                        and tuple(fact.revision.session_date for fact in stored) == plan.weekly_sessions
                        or _listed_history_complete("1wk", plan.weekly_sessions, stored, security.list_date)
                    ):
                        raise ValueError("Ticker native adjusted weekly history drift")
                    verifier.verify_mixed_whole(
                        interval,
                        sources,
                        stored,
                        native_source_kinds,
                    )
                    available[interval] = stored
                    continue
                stored_expected_count = (
                    _intraday_expected_count(
                        calendar, intraday_counts, inputs.session, inputs.cutoff, interval,
                    )
                    if basis == "RAW_UNADJUSTED" and interval in _INTRADAY_WIDTH_MINUTES
                    else expected_count
                )
                expected_windows = (
                    verifier.verify_mixed_whole(
                        interval,
                        sources,
                        stored,
                        native_source_kinds,
                    )
                    if any(
                        fact.revision.source_kind in native_source_kinds
                        for fact in stored
                    )
                    else verifier.verify_whole(interval, sources, stored)
                    if basis == "ADJUSTED"
                    else verifier.verify_sessions(
                        interval,
                        source_label,
                        sources,
                        f"{interval}:{basis}",
                        # R83-0: the sessions with 5m sources; older bars keep their stored lineage
                        stored if intraday_window is None else intraday_window.verified(stored),
                    )
                )
                if len(stored) != stored_expected_count:
                    if interval == "1wk" and len(stored) == expected_windows:
                        available[interval] = stored
                        missing["weekly_200"] = "NATIVE_ADJUSTED_WEEKLY_HISTORY_UNAVAILABLE"
                        continue
                    missing[f"chart:{interval}"] = "RETAINED_INTERVAL_INCOMPLETE"
                    continue
                available[interval] = stored

            if not (
                len(adjusted) == plan.expected_count("1d", "ADJUSTED")
                and tuple(fact.revision.session_date for fact in adjusted) == plan.adjusted_sessions
                # G86 (Nov 23): a member listed inside the 283 sessions (SPCX, 2026-06-12) has its listed days only.
                or _listed_history_complete("1d", plan.adjusted_sessions, adjusted, security.list_date)
            ):
                raise ValueError("Ticker adjusted daily chart history drift")
            available["1d"] = adjusted

            setups, metrics, errors, evidence_index, pattern_results, channels, pattern_refs = {}, {}, {}, {}, {}, {}, {}

            def compute(interval, bars, confirmations=(), *, basis, persisted):
                # Only persisted technical and pattern materializations enter the evidence index.
                identity, result = materialize_ticker_interval(
                    inputs, security, bars, confirmations, interval=interval,
                    basis=basis, policy_sha256=plan.policy_sha256, state=state,
                )
                if persisted:
                    evidence_index[identity] = [evidence_ref(row) for row in result.materialization.evidence]
                return result

            for interval in SETUP_INTERVALS:
                _check_cancelled(should_stop)
                bars = adjusted if interval == "1d" else available.get(interval, ())
                basis = "ADJUSTED" if interval in {"1d", "1wk", "1mo"} else "RAW_UNADJUSTED"
                if interval in {"30m", "1h"} and missing.get("raw_history") == "RAW_SPLIT_WINDOW_REVIEW":
                    # TP6 (F6): raw intraday bars on both sides of a split mix price scales; withhold the setup with
                    # the reason instead of computing levels and indicators across the split.
                    errors[interval] = "RAW_SPLIT_WINDOW_REVIEW"
                    missing[f"setup:{interval}"] = errors[interval]
                    continue
                if len(bars) < 50:
                    errors[interval] = "SETUP_HISTORY_SHORT" if bars else "RETAINED_INTERVAL_UNAVAILABLE"
                    missing[f"setup:{interval}"] = errors[interval]
                    continue
                if interval in {"30m", "1h"}:
                    bars = bars[-500:]
                confirmation_interval = {"1h": "1d", "1d": "1h", "1wk": "1d", "1mo": "1wk"}.get(interval)
                confirmations = (
                    adjusted if interval == "1wk" else available.get(confirmation_interval, ())
                ) if confirmation_interval else ()
                result = compute(interval, bars, confirmations, basis=basis, persisted=True)
                materializations.append(result)
                setup_evidence = next(row for row in result.materialization.evidence if row.evidence_type is EvidenceType.TRADE_SETUP)
                setups[interval] = json.loads(setup_evidence.payload_json)
                setups[interval]["computed_at"] = inputs.cutoff.isoformat()
                metrics[interval] = dict(
                    status="READY", read_mode="MATERIALIZED", source="MATERIALIZED_CURRENT_PROJECTION",
                    process_started_at=inputs.cutoff.isoformat(), analysis_run_id=str(setup_evidence.analysis_run_id),
                    evidence_id=str(setup_evidence.evidence_id), market_time=setup_evidence.market_time.isoformat(),
                    observed_at=setup_evidence.observed_at.isoformat(), published_at=inputs.cutoff.isoformat(),
                    is_serveable=True, price_basis=basis,
                )
            light_patterns = pattern_watch_light()
            for interval in PATTERN_WATCH_INTERVALS:
                _check_cancelled(should_stop)
                bars = available.get(interval, ())
                if interval in {"30m", "1h"} and missing.get("raw_history") == "RAW_SPLIT_WINDOW_REVIEW":
                    missing[f"patterns:{interval}"] = "RAW_SPLIT_WINDOW_REVIEW"  # TP6 (F6): mixed price scales
                    continue
                if len(bars) < 50:
                    missing[f"patterns:{interval}"] = "PATTERN_HISTORY_UNAVAILABLE"
                    continue
                if light_patterns and interval in LIGHT_PATTERN_INTERVALS:
                    window = bars[-300:]
                    key = canonical_sha256((security.security_revision_id, interval, PATTERN_VERSION, CHANNEL_VERSION,
                                            _fact_chain(window)))
                    patterns, channel = state.remember("light_patterns", key, lambda window=window: light_pattern_rows(window))
                    last_close = round(float(window[-1].revision.close_price), 2)
                    pattern_results[interval] = dict(
                        ticker=security.ticker, interval=interval, status="FORMING_RESEARCH",
                        last_close=last_close, patterns=patterns, computed_at=inputs.cutoff.isoformat(),
                    )
                    channels[interval] = dict(
                        ticker=security.ticker, interval=interval, status="CHANNEL_RESEARCH",
                        last_close=last_close, channel=channel, computed_at=inputs.cutoff.isoformat(),
                    )
                    continue
                basis = "ADJUSTED" if interval in {"1d", "1wk", "1mo"} else "RAW_UNADJUSTED"
                result = compute(interval, bars[-300:], basis=basis, persisted=interval in SETUP_INTERVALS)
                if interval in SETUP_INTERVALS:
                    pattern_materializations.append(result)
                    pattern_refs[interval] = [dict(
                        cohort_id=str(inputs.cohort_id), evidence_id=str(row.evidence_id),
                        evidence_type=row.evidence_type.value, market_time=row.market_time.isoformat(),
                        observed_at=row.observed_at.isoformat(), payload_sha256=row.payload_sha256,
                    ) for row in result.materialization.evidence if row.evidence_type in {
                        EvidenceType.FEATURE_SNAPSHOT, EvidenceType.PATTERN_OBSERVATION, EvidenceType.PRICE_CHANNEL,
                    }]
                patterns = [json.loads(row.payload_json) for row in result.materialization.evidence
                            if row.evidence_type is EvidenceType.PATTERN_OBSERVATION]
                channel = next((json.loads(row.payload_json) for row in result.materialization.evidence
                                if row.evidence_type is EvidenceType.PRICE_CHANNEL), None)
                last_close = round(float(bars[-1].revision.close_price), 2)
                pattern_results[interval] = dict(
                    ticker=security.ticker, interval=interval, status="FORMING_RESEARCH",
                    last_close=last_close, patterns=patterns, computed_at=inputs.cutoff.isoformat(),
                )
                channels[interval] = dict(
                    ticker=security.ticker, interval=interval, status="CHANNEL_RESEARCH",
                    last_close=last_close, channel=channel, computed_at=inputs.cutoff.isoformat(),
                )
            if forming_mode != "OFF":
                # Nov 23 (user): 1d / 1wk / 1mo also measured with today's developing bar. Research only: it never
                # fails the ticker (a failure is a reason) and nothing of it enters the workspace or the evidence.
                pattern_forming[security.ticker] = forming_pattern_analysis(
                    intervals={interval: available[interval] for interval in FORMING_INTERVALS
                               if interval in pattern_results and interval in available},
                    session=inputs.session, cutoff=inputs.cutoff, five_minute=five, daily=adjusted,
                    actions=own_actions,
                )
            for interval in RETIRED_PATTERN_WATCH_INTERVALS:
                _check_cancelled(should_stop)
                missing[f"patterns:{interval}"] = "PATTERN_INTERVAL_RETIRED"
                bars = available.get(interval, ())[-300:]
                if len(bars) < 50:
                    missing[f"channel:{interval}"] = "CHANNEL_HISTORY_UNAVAILABLE"
                    continue
                key = canonical_sha256((security.security_revision_id, interval, CHANNEL_VERSION, _fact_chain(bars)))
                channel = state.remember("short_channel", key, lambda: _json_safe(detect_price_channel(
                    bars_to_frame(tuple(fact.revision for fact in bars)))))
                channels[interval] = dict(ticker=security.ticker, interval=interval, status="CHANNEL_RESEARCH",
                    last_close=round(float(bars[-1].revision.close_price), 2), channel=channel,
                    computed_at=inputs.cutoff.isoformat())
            cross_rows = [
                dict(ticker=security.ticker, sector=security.sector, interval=interval,
                     last_close=response["last_close"], pattern=pattern, channel=channels[interval]["channel"])
                for interval, response in pattern_results.items() for pattern in response["patterns"]
            ]
            sort_pattern_watch_rows(cross_rows)
            raw_daily = groups[("1d", "RAW_UNADJUSTED")]
            latest = (available.get("5m") or raw_daily)[-1].revision
            previous = next((fact.revision for fact in reversed(raw_daily) if fact.revision.session_date < latest.session_date), None)
            previous_close = round(float(previous.close_price), 2) if previous else None
            price = round(float(latest.close_price), 2)
            change = round(price - previous_close, 2) if previous_close is not None else None
            screening_row = next(row.payload for row in screening.rows if row.ticker == security.ticker)
            values = screening_row["values"]
            frames = {
                interval: dict(
                    status="READY" if interval in setups else "UNAVAILABLE",
                    reason=None if interval in setups else errors[interval],
                    evidence_id=metrics[interval]["evidence_id"] if interval in setups else None,
                    market_time=metrics[interval]["market_time"] if interval in setups else None,
                    available_at=inputs.cutoff.isoformat(),
                    trend=setups[interval]["ema_alignment"]["primary"] if interval in setups else None,
                    momentum=setups[interval]["momentum"]["state"] if interval in setups else None,
                    close=setups[interval]["last_close"] if interval in setups else None,
                ) for interval in ("1d", "1h", "30m")
            }
            # A chart is the whole retained history of one lineage-head group, which the manifest's bar_lineage
            # already identifies, so the payload only names the group and the reader composes the points.
            if any(bars is not groups[(interval, chart_basis(interval))] for interval, bars in available.items()):
                raise ValueError("Ticker chart history is not a lineage-head group")
            chart_refs = {interval: chart_group_key(interval) for interval in available}
            summary_charts[security.ticker] = {
                interval: [_chart_point(fact) for fact in available[interval]]
                for interval in SUMMARY_CHART_INTERVALS if interval in available
            }
            payload = dict(
                version=TICKER_WORKSPACE_VERSION, ticker=security.ticker, missing_producers=missing,
                pattern_policy=PATTERN_WATCH_POLICY, pattern_intervals=list(PATTERN_WATCH_INTERVALS),
                provider_fetch_performed=False, execution_permission=False,
                profile=dict(ticker=security.ticker, security={
                    key: (
                        float(getattr(security, key))
                        if isinstance(getattr(security, key), Decimal)
                        else getattr(security, key)
                    ) for key in (
                        "company_name", "security_type", "primary_exchange", "sector", "industry",
                        "sic_description", "list_date", "market_cap", "free_float", "free_float_percent",
                        "weighted_shares", "cik", "composite_figi", "share_class_figi",
                    )
                }, fundamental_reports=profile_reports, missing_producers=missing),
                calendar=_calendar_projection(security, inputs, own_events, own_event_coverage),
                chart_refs=chart_refs,
                chart_market_times={interval: bars[-1].revision.bar_end.isoformat() for interval, bars in available.items()},
                quote=dict(ticker=security.ticker, price=price, previous_close=previous_close, change=change,
                           change_percent=round(change / previous_close * 100, 2) if previous_close else None,
                           as_of=latest.bar_end.isoformat(), trade_date=str(latest.session_date),
                           source="5m" if latest.interval == "5m" else "daily"),
                multi=dict(ticker=security.ticker, setups=setups, errors=errors, setup_read_metrics=metrics,
                           setup_sources={interval: "MATERIALIZED_CURRENT_PROJECTION" for interval in setups},
                           confluence_zones=build_ticker_confluence_zones({key: value for key, value in setups.items() if key in {"1h", "1d", "1wk"}}),
                           as_of=inputs.cutoff.isoformat()),
                patterns=pattern_results, channels=channels, pattern_evidence_refs=pattern_refs,
                cross_patterns=dict(interval="all", scanned=1, matched_tickers=1 if cross_rows else 0,
                                    results=cross_rows, cross_frame=summarize_cross_frame_patterns(cross_rows),
                                    computed_at=inputs.cutoff.isoformat(), missing_intervals=sorted(set(PATTERN_WATCH_INTERVALS) - pattern_results.keys()),
                                    pattern_policy=PATTERN_WATCH_POLICY, retired_intervals=list(RETIRED_PATTERN_WATCH_INTERVALS)),
                context=dict(
                    schema="stock_equity_context_v1", as_of=inputs.cutoff.isoformat(), status="READY",
                    cohort=dict(generation=screening.manifest["generation"], universe=screening.manifest["universe"],
                                expected_members=len(inputs.members), eligible_ranked=screening.manifest["rank_population"],
                                session=str(inputs.session), market_time=screening.manifest["market_time"],
                                available_at=inputs.cutoff.isoformat(), ranking="RAW_12_MINUS_1_MOMENTUM_PERCENTILE", status="READY"),
                    rows=[dict(security_id=str(security.security_id), ticker=security.ticker,
                               company_name=security.company_name, sector=security.sector,
                               daily=dict(status="READY" if values.get("momentum_percentile") is not None else "UNAVAILABLE",
                                          percentile=values.get("momentum_percentile"), momentum=values.get("momentum_12_1"),
                                          price=values["price"], trend=values.get("discovery_trend"), state=values.get("discovery_state")),
                               frames=frames)], execution_permission=False,
                ),
                evidence_index=evidence_index,
            )
            input_identity = dict(
                reference=_manifest_value(dict(member)),
                actions=rows_identity(own_actions),
                coverage=rows_identity(coverage_by_security.of(own_security_id)),
                market_events=rows_identity(own_events),
                market_event_coverage=rows_identity(own_event_coverage),
                fundamental_reports=rows_identity(own_reports),
                fundamental_coverage=rows_identity(own_fundamental_coverage),
                bar_lineage=assemble_lineage_head({
                    f"{interval}:{basis}": group_head(
                        count=len(group), first_revision_id=group[0].revision.bar_revision_id,
                        last_revision_id=group[-1].revision.bar_revision_id,
                        first_bar_start=group[0].revision.bar_start, last_bar_end=group[-1].revision.bar_end,
                        chain_sha256=chains[(interval, basis)],
                    ) for (interval, basis), group in groups.items() if group
                }),
            )
            source_manifest = dict(
                version=TICKER_WORKSPACE_VERSION, cohort_id=str(inputs.cohort_id),
                provider_tier=inputs.provider_tier.value, source_generation=inputs.source_generation,
                source_manifest_sha256=inputs.source_manifest_sha256,
                # Per ticker: a change to one ticker's bars no longer changes every other ticker's hash.
                input_sha256=canonical_sha256(dict(
                    input_identity, session=inputs.session, cutoff=inputs.cutoff,
                    history_plan_sha256=plan.sha256,
                )),
                history_policy_sha256=plan.policy_sha256, history_plan_sha256=plan.sha256,
                setup_version=SETUP_VERSION,
                analysis_windows=dict(intraday_setup_bars=500, finalized_pattern_bars=300),
                code_sha256=code_sha256, **input_identity,
            )
            if inputs.history_binding_sha256 is not None:
                source_manifest.update(
                    history_binding_sha256=inputs.history_binding_sha256,
                    history_source_cohort_id=str(
                        inputs.history_source_cohort_id
                    ),
                    history_source_provider_tier=(
                        inputs.history_source_provider_tier.value
                    ),
                    history_before=inputs.history_before.isoformat(),
                )
            source_manifest.update(source_manifest_continuity_fields(inputs))
            # r203a (Dec 1 live, stockscreener-6b): the history scope chain grew past 10 KiB; 16 KiB until r204 item A.
            require_bounded_manifest(source_manifest, name=f"Ticker workspace {security.ticker}", limit=16 * 1024)
            payload = _fit_fundamentals_to_bound(payload, name=f"Ticker workspace {security.ticker}")
            snapshots.append(build_portal_snapshot(
                cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier,
                snapshot_type=TICKER_WORKSPACE_VERSION, snapshot_key=security.ticker,
                source_generation=inputs.source_generation, source_manifest=source_manifest,
                payload=payload, generated_at=inputs.cutoff,
            ))
        except ValueError as error:
            del snapshots[marks[0]:], materializations[marks[1]:], pattern_materializations[marks[2]:]
            summary_charts.pop(member["ticker"], None)
            pattern_forming.pop(member["ticker"], None)
            unavailable_members.append(dict(
                ticker=member["ticker"], security_id=str(member["security_id"]), stage="TICKER_WORKSPACE",
                reason=str(error)[:300],
            ))
            continue
    if member_filter is None and unavailable_members and len(unavailable_members) == len(inputs.members):
        first = unavailable_members[0]
        raise ValueError(f"Ticker workspaces have no available member: {first['ticker']}: {first['reason']}")
    _check_cancelled(should_stop)
    return RealtimeTickerWorkspaceProjection(
        snapshots=tuple(snapshots), materializations=tuple(materializations),
        pattern_materializations=tuple(pattern_materializations), summary_charts=summary_charts,
        screening_generation=screening, unavailable_members=tuple(unavailable_members),
        pattern_forming=pattern_forming,
    )


def produce_realtime_ticker_workspace(
    inputs: RealtimeScreeningInput, *, market_events=(), market_event_coverage=(),
    fundamental_reports=(), fundamental_coverage=(),
):
    return project_realtime_ticker_workspace(
        inputs,
        market_events=market_events,
        market_event_coverage=market_event_coverage,
        fundamental_reports=fundamental_reports,
        fundamental_coverage=fundamental_coverage,
    ).snapshots


def produce_realtime_pattern_watch_publication(
    inputs,
    snapshots,
    *,
    should_stop: Callable[[], bool] | None = None,
    hold_source: dict | None = None,
    forming: dict | None = None,
):
    """Nov 23 (user): rows carry the live price at the cutoff beside the completed-bar analysis, and optionally the
    forming-bar analysis and the hold state (`pattern_watch_live`). `hold_source` is the stage's bounded read of the
    newest earlier publication; `forming` is the projection's in-process `pattern_forming`."""
    _check_cancelled(should_stop)
    snapshots = tuple(sorted(snapshots, key=lambda snapshot: snapshot.snapshot_key))
    member_tickers = {member["ticker"] for member in inputs.members}
    snapshot_tickers = {snapshot.snapshot_key for snapshot in snapshots}
    # Per-ticker outcome (G102 A2): a member without a workspace this window is listed in every view and the other
    # members publish. Nov 9: this check still required all of them, so one dropped ticker failed every Equity window.
    if (not snapshots or len(snapshot_tickers) != len(snapshots) or not snapshot_tickers <= member_tickers
            or any(snapshot.snapshot_type != TICKER_WORKSPACE_VERSION or snapshot.cohort_id != inputs.cohort_id
                   or snapshot.provider_tier != inputs.provider_tier or snapshot.source_generation != inputs.source_generation
                   for snapshot in snapshots)):
        raise ValueError("Pattern Watch publication requires unique same-generation workspaces of the cycle's members")
    without_workspace = member_tickers - snapshot_tickers
    views = {}
    for interval in PATTERN_WATCH_INTERVALS:
        # R78: a light 30m/1h frame (REALTIME_V2_PATTERN_WATCH=LIGHT) carries no stored analysis receipt; its rows live
        # in the release (RELEASE_ONLY), as the retired frames' do. Decided from the workspaces themselves (not the
        # switch), so a rehydration or reconstruction reads what the cycle produced; a mix is refused.
        with_patterns = [snapshot for snapshot in snapshots if interval in snapshot.payload["patterns"]]
        light = (interval in LIGHT_PATTERN_INTERVALS and bool(with_patterns)
                 and not any(snapshot.payload["pattern_evidence_refs"].get(interval) for snapshot in with_patterns))
        if light and not all(interval not in snapshot.payload["pattern_evidence_refs"] for snapshot in with_patterns):
            raise ValueError("Pattern Watch light and stored frames are mixed in one cycle")
        receipts = interval in SETUP_INTERVALS and not light
        _check_cancelled(should_stop)
        rows, missing, market_times, analysis_refs = [], [], [], {}
        for snapshot in snapshots:
            _check_cancelled(should_stop)
            payload = snapshot.payload
            patterns = payload["patterns"].get(interval)
            channel = payload["channels"].get(interval)
            if patterns is None or channel is None:
                missing.append(snapshot.snapshot_key)
                continue
            market_times.append(payload["chart_market_times"][interval])
            if receipts:
                refs = payload["pattern_evidence_refs"].get(interval, ())
                if sum(ref["evidence_type"] == EvidenceType.FEATURE_SNAPSHOT.value for ref in refs) != 1:
                    raise ValueError("Pattern Watch completed analysis receipt is missing")
                analysis_refs[snapshot.snapshot_key] = list(refs)
            rows.extend(dict(ticker=snapshot.snapshot_key, sector=effective_sector(snapshot.snapshot_key, payload["profile"]["security"].get("sector")),
                             interval=interval, last_close=patterns["last_close"], pattern=pattern, channel=channel["channel"])
                        for pattern in patterns["patterns"])
        sort_pattern_watch_rows(rows)
        views[interval] = dict(
            interval=interval, status="UNAVAILABLE" if missing else "COMPLETE",
            unavailable_tickers=sorted(without_workspace.union(missing)),
            scanned=len(snapshots), matched_tickers=len({row["ticker"] for row in rows}),
            results=rows, cross_frame=None, computed_at=inputs.cutoff.isoformat(),
            market_time=min(market_times) if market_times else None, analysis_refs=analysis_refs,
            evidence_storage="IMMUTABLE_EVIDENCE" if receipts else "RELEASE_ONLY",
        )
    _check_cancelled(should_stop)
    extra = extend_publication(views, inputs=inputs, snapshots=snapshots, hold_source=hold_source, forming=forming)
    references = [snapshot.source_manifest["reference"] for snapshot in snapshots]
    workspaces = [dict(ticker=snapshot.snapshot_key, snapshot_id=str(snapshot.snapshot_id),
                       payload_sha256=snapshot.payload_sha256) for snapshot in snapshots]
    manifest = dict(
        version=PATTERN_WATCH_PUBLICATION_VERSION, cohort_id=str(inputs.cohort_id),
        pattern_policy=PATTERN_WATCH_POLICY, pattern_intervals=list(PATTERN_WATCH_INTERVALS),
        provider_tier=inputs.provider_tier.value, source_generation=inputs.source_generation,
        source_manifest_sha256=inputs.source_manifest_sha256,
        reference_set=reference_set(references), workspace_set=workspace_set(workspaces),
        window_policy="realtime-pattern-watch-input-v1", primary_window=300,
    )
    manifest.update(source_manifest_continuity_fields(inputs))
    require_bounded_manifest(manifest, name="Pattern Watch")
    return build_portal_snapshot(
        cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier,
        snapshot_type=PATTERN_WATCH_PUBLICATION_VERSION, snapshot_key="PLATFORM",
        source_generation=inputs.source_generation, source_manifest=manifest,
        payload=dict(version=PATTERN_WATCH_PUBLICATION_VERSION, cohort_id=str(inputs.cohort_id),
                     pattern_policy=PATTERN_WATCH_POLICY, pattern_intervals=list(PATTERN_WATCH_INTERVALS),
                     views=views, references=references, workspaces=workspaces,
                     provider_fetch_performed=False, execution_permission=False, **extra),
        generated_at=inputs.cutoff,
    )


# Nov 24 (user): Sector Intelligence showed only the one-session column; its 5 / 10 / 21 / 63-session rotation, the
# leaders / laggards horizons and the 5 / 20-session returns had no source in the stored summary.
# REALTIME_V2_SUMMARY_PERIOD_RETURNS (unset, blank or OFF = the summary rows as they were, byte for byte; ON adds one
# key, `period_returns`, to every overview row). Read per summary; anything else raises.
SUMMARY_PERIOD_RETURNS_SWITCH = "REALTIME_V2_SUMMARY_PERIOD_RETURNS"
SUMMARY_PERIOD_RETURN_SESSIONS = (2, 3, 5, 10, 20, 21, 63)


def summary_period_returns_enabled(environ=None) -> bool:
    import os

    raw = (os.environ if environ is None else environ).get(SUMMARY_PERIOD_RETURNS_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{SUMMARY_PERIOD_RETURNS_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def summary_period_returns(chart, *, running=False, change_percent=None):
    """Per horizon n, the percent return over the last n sessions, the newest being the row's own session (the one
    chg_pct is for), on the chart's adjusted basis: the two closes the canonical sector research compares.

    At a close the 1d chart ends with that session: close[-1] over close[-1 - n]. While the session runs
    (`running`), the chart still ends with the session before it and chg_pct is the live move from that close, so
    the n-session return is that move chained onto the n - 1 completed sessions before it:
    (1 + chg_pct) x close[-1] / close[-n] - 1. None when the chart is too short for the horizon (a recent listing),
    the base close is not positive, or a running session has no chg_pct."""
    result = {}
    for sessions in SUMMARY_PERIOD_RETURN_SESSIONS:
        value = None
        if running:
            if change_percent is not None and len(chart) >= sessions:
                base = float(chart[-sessions]["close"])
                if base > 0:
                    value = ((1 + float(change_percent) / 100) * float(chart[-1]["close"]) / base - 1) * 100
        elif len(chart) > sessions:
            base = float(chart[-1 - sessions]["close"])
            if base > 0:
                value = (float(chart[-1]["close"]) / base - 1) * 100
        result[str(sessions)] = None if value is None else round(value, 4) + 0.0
    return result


# Nov 25 (user): the Dashboard and Market Conditions showed yesterday's close as today's price. While a session runs,
# the 1d chart still ends with the session before it, and the overview row took close / 52-week distances from that
# bar while its date and chg_pct were already today's (the quote's).
# REALTIME_V2_SUMMARY_RUNNING_CLOSE (unset, blank or OFF = the rows as they were, byte for byte). ON, and only while
# the session runs (the quote is dated after the 1d chart's last session, the test the period returns use):
# - close = the quote's price (the newest 5m close);
# - high_52w / low_52w include it, and pct_from_high / pct_from_low / dist_200 / dist_200w are measured from it, on
#   the chart's own basis (the chart's last close moved by chg_pct, so an adjusted chart stays adjusted);
# - open / high / low / volume stay the last completed session's, and one key, `bar_date`, says which session that
#   is. Nothing is invented for today's range or volume.
# At the close the chart ends with the session itself and the row is as before. Anything but OFF / ON raises.
SUMMARY_RUNNING_CLOSE_SWITCH = "REALTIME_V2_SUMMARY_RUNNING_CLOSE"


def summary_running_close_enabled(environ=None) -> bool:
    import os

    raw = (os.environ if environ is None else environ).get(SUMMARY_RUNNING_CLOSE_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{SUMMARY_RUNNING_CLOSE_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def summary_running_price(quote, last_close):
    """(the price to show, the same price on the chart's basis) for a running session, or None when the quote has no
    usable price. The chart-basis price is the chart's last close moved by the quote's chg_pct; without a chg_pct
    (no previous close) it is the quote's price itself."""
    price = quote.get("price")
    if isinstance(price, bool) or not isinstance(price, (int, float)) or not price > 0:
        return None
    change_percent = quote.get("change_percent")
    if isinstance(change_percent, (int, float)) and not isinstance(change_percent, bool) and float(last_close) > 0:
        return float(price), float(last_close) * (1 + float(change_percent) / 100)
    return float(price), float(price)


def _without_negative_zero(row):
    # jsonb has no negative zero, so a stored -0.0 would read back as 0.0 and fail its payload checksum.
    return {key: value + 0.0 if isinstance(value, float) else value for key, value in row.items()}


def _unavailable_reasons(details, tickers):
    by_ticker = {}
    for item in details or ():
        ticker = str(item.get("ticker", ""))
        if ticker in tickers and ticker not in by_ticker:
            by_ticker[ticker] = dict(ticker=ticker, stage=str(item.get("stage") or "UNKNOWN"),
                                     reason=str(item.get("reason") or "")[:300])
    return [by_ticker.get(ticker) or dict(ticker=ticker, stage="UNKNOWN", reason="")
            for ticker in sorted(tickers)]


def produce_realtime_ticker_workspace_summary(
    inputs,
    snapshots,
    charts,
    *,
    should_stop: Callable[[], bool] | None = None,
    unavailable_details=(),
):
    """`charts` is the projection's `summary_charts`: the 1d and 1wk chart points the stored workspaces
    only reference. `unavailable_details` is the projection's `unavailable_members` (ticker, stage, reason)."""
    _check_cancelled(should_stop)
    snapshots = tuple(sorted(snapshots, key=lambda snapshot: snapshot.snapshot_key))
    member_tickers = {member["ticker"] for member in inputs.members}
    snapshot_tickers = {snapshot.snapshot_key for snapshot in snapshots}
    # Per-ticker outcome (G102 A2, Nov 7): a member without a workspace this window is listed as unavailable
    # instead of failing the summary for every member.
    if (
        not snapshots
        or len(snapshot_tickers) != len(snapshots)
        or not snapshot_tickers <= member_tickers
        or any(snapshot.snapshot_type != TICKER_WORKSPACE_VERSION for snapshot in snapshots)
    ):
        raise ValueError("Ticker Workspace summary requires unique snapshots of the cycle's members")
    overview, setup_rows = [], []
    references, workspaces = [], []
    period_returns = summary_period_returns_enabled()
    running_close = summary_running_close_enabled()
    for snapshot in snapshots:
        _check_cancelled(should_stop)
        payload = snapshot.payload
        chart = charts[snapshot.snapshot_key]["1d"]
        weekly = charts[snapshot.snapshot_key]["1wk"]
        quote = payload["quote"]
        profile = payload["profile"]["security"]
        setup = payload["multi"]["setups"]["1d"]
        technicals = setup["technicals"]
        latest = chart[-1]
        recent = chart[-252:]
        weekly_closes = [float(point["close"]) for point in weekly]
        wsma50 = sum(weekly_closes[-50:]) / 50 if len(weekly_closes) >= 50 else None
        wsma200 = sum(weekly_closes[-200:]) / 200 if len(weekly_closes) >= 200 else None
        high = max(point["high"] for point in recent)
        low = min(point["low"] for point in recent)
        ma200 = technicals.get("ma200")
        close = basis = float(latest["close"])
        # The session is running when the quote is dated after the 1d chart's last session.
        running = str(quote["trade_date"]) > str(payload["chart_market_times"]["1d"])[:10]
        live = summary_running_price(quote, close) if running_close and running else None
        if live is not None:
            close, basis = live
            high, low = max(high, basis), min(low, basis)
        overview.append(_without_negative_zero(dict(
            ticker=payload["ticker"], sector=effective_sector(payload["ticker"], profile.get("sector")), date=quote["trade_date"],
            open=latest["open"], high=latest["high"], low=latest["low"], close=close,
            volume=int(latest["volume"]), chg_pct=quote.get("change_percent"),
            rel_vol=technicals.get("relative_volume"), high_52w=round(high, 2),
            pct_from_high=round((basis / high - 1) * 100, 2) if high else None,
            low_52w=round(low, 2), pct_from_low=round((basis / low - 1) * 100, 2) if low else None,
            sma_20=technicals.get("ma20"), sma_50=technicals.get("ma50"), sma_200=ma200,
            dist_200=round((basis / ma200 - 1) * 100, 2) if ma200 else None,
            wsma_50=round(wsma50, 4) if wsma50 is not None else None,
            wsma_200=round(wsma200, 4) if wsma200 is not None else None,
            dist_200w=round((basis / wsma200 - 1) * 100, 2) if wsma200 else None,
        )))
        if live is not None:
            # open / high / low / volume above are the last completed session's: say which.
            overview[-1]["bar_date"] = str(payload["chart_market_times"]["1d"])[:10]
        if period_returns:
            overview[-1]["period_returns"] = summary_period_returns(
                chart, running=running, change_percent=quote.get("change_percent"))
        setup_rows.append(setup_summary_row({"ticker": payload["ticker"], "payload": setup}))
        references.append(snapshot.source_manifest["reference"])
        workspaces.append(dict(
            ticker=snapshot.snapshot_key, snapshot_id=str(snapshot.snapshot_id),
            payload_sha256=snapshot.payload_sha256,
        ))
    market_time = min(snapshot.payload["chart_market_times"]["1d"] for snapshot in snapshots)
    payload = dict(
        version=TICKER_WORKSPACE_SUMMARY_VERSION,
        cohort_id=str(inputs.cohort_id), session=str(inputs.session),
        market_time=market_time, generated_at=inputs.cutoff.isoformat(),
        overview=overview,
        setup=dict(
            interval="1d", source=TICKER_WORKSPACE_VERSION, analysis_run_id=None,
            computed_at=inputs.cutoff.isoformat(), market_time=market_time,
            count=len(setup_rows), results=setup_rows,
        ),
        missing_producers={
            "dashboard": "DASHBOARD_PUBLICATION_UNAVAILABLE",
            "weekly_200": "WEEKLY_200_HISTORY_UNAVAILABLE" if any(row["wsma_200"] is None for row in overview) else None,
        },
        references=references, workspaces=workspaces,
        unavailable_members=sorted(member_tickers - snapshot_tickers),
        provider_fetch_performed=False, execution_permission=False,
    )
    if member_tickers - snapshot_tickers:
        # R15 (Nov 11): why each member has no workspace (stage and reason, bounded), so a dropped workspace is
        # explained by the stored summary instead of a projection rerun (R13 took one on Nov 10). Only when a member
        # is missing, so a complete summary is unchanged.
        payload["unavailable_reasons"] = _unavailable_reasons(unavailable_details, member_tickers - snapshot_tickers)
    manifest = dict(
        version=TICKER_WORKSPACE_SUMMARY_VERSION,
        cohort_id=str(inputs.cohort_id), provider_tier=inputs.provider_tier.value,
        source_generation=inputs.source_generation,
        source_manifest_sha256=inputs.source_manifest_sha256,
        reference_set=reference_set(references), workspace_set=workspace_set(workspaces),
    )
    manifest.update(source_manifest_continuity_fields(inputs))
    require_bounded_manifest(manifest, name="Ticker Workspace summary")
    return build_portal_snapshot(
        cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier,
        snapshot_type=TICKER_WORKSPACE_SUMMARY_VERSION, snapshot_key="PLATFORM",
        source_generation=inputs.source_generation, source_manifest=manifest,
        payload=payload, generated_at=inputs.cutoff,
    )


# r202 (Dec 1), permanent since r205 (Dec 3; was REALTIME_V2_TICKER_QUOTES_SNAPSHOT=ON on the Equity scheduler, live
# from Dec 1; the key is no longer read and a value still set is ignored): the process that publishes a window adds,
# when it persists the cycle (`ticker_repository.persist_realtime_ticker_cycle_cursor`), one platform-wide
# TICKER_QUOTES_V1 snapshot to the window's release (about 1 KB per member): per published workspace the payload
# fields the batch quote and 5m chart reads take, with the workspace's snapshot id and hashes. The API
# (`ticker_batch_reads.read_members_compact`) answers `/api/stocks/quotes` and `/api/stocks/session-bars` from it
# instead of loading every member's payload after each publication, and serves a member from it only while the
# release names exactly that workspace.
TICKER_QUOTES_VERSION = "TICKER_QUOTES_V1"
TICKER_QUOTES_CHART_INTERVAL = "5m"  # the batch chart route (`/api/stocks/session-bars`) serves only 5m


def _ticker_quotes_chart(payload, manifest):
    """What the 5m chart read takes from a workspace (`ticker_batch_reads._Batch.charts`): its 5m chart reference and
    market time, the two missing-producer keys the gap fallback looks at, and the 5m lineage-head group(s). None when
    the workspace embeds its charts or its lineage head does not verify: the reader then loads that member's payload,
    which answers (or refuses) as before."""
    interval = TICKER_QUOTES_CHART_INTERVAL
    refs, lineage = payload.get("chart_refs"), manifest.get("bar_lineage")
    if not isinstance(refs, dict) or not isinstance(lineage, dict):
        return None
    groups = lineage.get("groups")
    if not isinstance(groups, dict) or canonical_sha256(groups) != lineage.get("sha256"):
        return None
    keys = {chart_group_key(interval)}
    if isinstance(refs.get(interval), str):
        keys.add(refs[interval])
    times, missing = payload.get("chart_market_times"), payload.get("missing_producers")
    return dict(
        chart_refs={key: value for key, value in refs.items() if key == interval},
        chart_market_times=None if not isinstance(times, dict) else {
            key: value for key, value in times.items() if key == interval},
        missing_producers=None if not isinstance(missing, dict) else {
            key: value for key, value in missing.items() if key in ("raw_history", f"chart:{interval}")},
        groups={key: groups[key] for key in sorted(keys) if key in groups},
    )


def ticker_quotes_member(snapshot):
    """One member of TICKER_QUOTES_V1, from its workspace snapshot exactly as it is persisted."""
    payload, manifest = snapshot.payload, snapshot.source_manifest
    reference = manifest["reference"]
    return dict(
        ticker=snapshot.snapshot_key, snapshot_id=str(snapshot.snapshot_id),
        source_manifest_sha256=snapshot.source_manifest_sha256, payload_sha256=snapshot.payload_sha256,
        provider_tier=manifest["provider_tier"],
        reference=dict(instrument_id=reference["instrument_id"], security_id=str(reference["security_id"]),
                       ticker=reference["ticker"]),
        payload=dict(ticker=payload["ticker"], quote=payload["quote"]),
        chart_5m=_ticker_quotes_chart(payload, manifest),
    )


def produce_realtime_ticker_quotes_snapshot(inputs, snapshots, summary):
    """TICKER_QUOTES_V1 for one window: every workspace of `snapshots` (the cycle's, as persisted) by ticker. It names
    the window's summary snapshot; the reader trusts no member row without its own release entry."""
    snapshots = tuple(sorted(snapshots, key=lambda snapshot: snapshot.snapshot_key))
    if (
        not snapshots
        or len({snapshot.snapshot_key for snapshot in snapshots}) != len(snapshots)
        or any(snapshot.snapshot_type != TICKER_WORKSPACE_VERSION or snapshot.cohort_id != inputs.cohort_id
               for snapshot in snapshots)
    ):
        raise ValueError("Ticker quotes snapshot requires unique workspaces of the cycle's cohort")
    members = [ticker_quotes_member(snapshot) for snapshot in snapshots]
    workspaces = [dict(ticker=member["ticker"], snapshot_id=member["snapshot_id"],
                       payload_sha256=member["payload_sha256"]) for member in members]
    payload = dict(
        version=TICKER_QUOTES_VERSION, cohort_id=str(inputs.cohort_id), session=str(inputs.session),
        generated_at=inputs.cutoff.isoformat(), chart_interval=TICKER_QUOTES_CHART_INTERVAL,
        summary=dict(snapshot_id=str(summary.snapshot_id), payload_sha256=summary.payload_sha256),
        members=members, provider_fetch_performed=False, execution_permission=False,
    )
    manifest = dict(
        version=TICKER_QUOTES_VERSION, cohort_id=str(inputs.cohort_id), provider_tier=inputs.provider_tier.value,
        source_generation=inputs.source_generation, source_manifest_sha256=inputs.source_manifest_sha256,
        workspace_set=workspace_set(workspaces),
    )
    require_bounded_manifest(manifest, name="Ticker quotes snapshot")
    return build_portal_snapshot(
        cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier,
        snapshot_type=TICKER_QUOTES_VERSION, snapshot_key="PLATFORM",
        source_generation=inputs.source_generation, source_manifest=manifest,
        payload=payload, generated_at=inputs.cutoff,
    )
