"""Offline screening projection over exact realtime-owned, split-qualified inputs."""
from __future__ import annotations

from dataclasses import InitVar, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping
from uuid import UUID

import exchange_calendars
import numpy as np
import pandas as pd

from equity.screening_hourly import hourly_slots, project_hourly
from equity.screening_projection import finalize, project_security
from research.screening import FIELDS, GAP_CATALOG, HOURLY_CATALOG, HOURLY_FIELDS, PATTERNS, digest

from .contracts import canonical_sha256
from .equity_bar_adapter import MAXIMUM_HISTORY_BINDING_DEPTH
from .equity_screening_history import REALTIME_SCREENING_HISTORY_POLICY
from .equity_history import EquityHistoryScope, listed_history_matches
from .lineage_head import (
    assemble_lineage_head, bar_group_head, id_set_identity, inputs_sha256, require_bounded_screening_manifest,
    revision_chain_sha256,
)
from .portal_projection import RealtimeScreeningGeneration, build_screening_generation
from .preflight import ProviderTier
from .reference_continuity import source_manifest_continuity_fields

SCREENING_LINEAGE_VERSION = "screening_lineage_head_v1"
# R78 (Nov 14): how the derived bars of an input were checked. LOADED: their sources are in the input and
# `_validate_bars` re-verifies every derived aggregate (the window load). STORED_ACCEPTED: the daily products job
# reads daily and 1h bars without their 5m/1m sources and accepts the stored lineage (the window projection
# verifies those aggregates every window); a derived bar must still name its sources.
SOURCE_LINEAGE_LOADED = "LOADED"
STORED_LINEAGE_ACCEPTED = "STORED_ACCEPTED"
SOURCE_LINEAGE_MODES = (SOURCE_LINEAGE_LOADED, STORED_LINEAGE_ACCEPTED)
DAILY_ADJUSTED_GROUP = "1d:ADJUSTED"
DAILY_RAW_GROUP = "1d:RAW_UNADJUSTED"
HOURLY_RAW_GROUP = "1h:RAW_UNADJUSTED"


SCREENING_BASIS = {
    "policy_sha256": REALTIME_SCREENING_HISTORY_POLICY.sha256,
    "historical_price_basis": "PROVIDER_SPLIT_ADJUSTED",
    "historical_daily_sessions": 253,
    "retained_daily_sessions": 283,
    "current_quote_basis": "RAW_ACTION_GATED",
    "hourly_price_basis": "RAW_ACTION_GATED",
    "discovery_liquidity_basis": "RAW_LAST_20_SESSIONS",
    "current_scale_max_relative_difference": 0.001,
}
# The quality overlay is opt-in; the default producer keeps r208's manifest identity byte-for-byte.
LEGACY_PROJECTION_CODE_SHA256 = (
    "1ccc8580c47f3f4d554097cd7c110522dbc5496388fbfcf9ed31c7a1a37a2fb5"
)
# G82: the endpoint's raw daily close is derived from the stream's last minute bar while the adjusted
# one is the official closing-auction print, so a normal auction move (AMZN 0.119% on Nov 5) is not a
# scale error; a split moves the scale by 30% or more. Kept out of SCREENING_BASIS on purpose: the API
# compares that block for equality with every stored publication.
ENDPOINT_CLOSE_SCALE_MAX_RELATIVE_DIFFERENCE = 0.01
REALTIME_FIELDS = {
    name: dict(spec, source="rt.bar_revisions" if spec["source"] == "canonical_daily_bars" else spec["source"],
               price_basis="RAW_ACTION_GATED" if name in {"price", "volume"} else
               "DATED_REFERENCE" if name == "instrument_type" else "PROVIDER_SPLIT_ADJUSTED")
    for name, spec in FIELDS.items()
}
REALTIME_GAP_CATALOG = dict(GAP_CATALOG, fields={
    name: dict(spec, price_basis="PROVIDER_SPLIT_ADJUSTED") for name, spec in GAP_CATALOG["fields"].items()
})


@dataclass(frozen=True)
class RealtimeScreeningInput:
    """`cutoff` is the market boundary (a bar must have ended by it) and the identity of the input.
    `known_by` (optional, timezone-aware, not before the cutoff; None means the cutoff) is when the system
    must have recorded a bar: observed_at, created_at, replay_available_at and provider_published_at are
    checked against `recorded_by`, bar_end and every market time against `cutoff`.

    `known_by` is an InitVar on purpose: it is not a dataclass field, so it stays out of equality, repr and
    `canonical_json`/`canonical_sha256` (every input hash and payload hash is byte-identical with and without
    it), yet `dataclasses.replace` carries it (it reads the instance attribute set below).
    History scopes use the shared binding-depth bound and must match the first bound source."""

    cohort_id: UUID
    provider_tier: ProviderTier
    source_manifest_sha256: str
    source_generation: int
    session: date
    cutoff: datetime
    members: tuple[Mapping[str, object], ...]
    bars: tuple[Mapping[str, object], ...]
    actions: tuple[Mapping[str, object], ...]
    coverage: tuple[Mapping[str, object], ...]
    history_source_cohort_id: UUID | None = None
    history_source_provider_tier: ProviderTier | None = None
    history_before: datetime | None = None
    history_binding_sha256: str | None = None
    identity_continuity_sha256: str | None = None
    known_by: InitVar[datetime | None] = None
    history_scopes: InitVar[tuple[EquityHistoryScope, ...]] = ()
    # R78: an InitVar like known_by (out of equality and every hash, carried by `replace`).
    source_lineage: InitVar[str] = SOURCE_LINEAGE_LOADED

    def __post_init__(self, known_by, history_scopes, source_lineage):
        if source_lineage not in SOURCE_LINEAGE_MODES:
            raise ValueError("Screening source lineage mode is invalid")
        object.__setattr__(self, "source_lineage", source_lineage)
        if self.cutoff.tzinfo is None or self.cutoff.utcoffset() is None:
            raise ValueError("Screening cutoff must be timezone-aware")
        object.__setattr__(self, "cutoff", self.cutoff.astimezone(timezone.utc))
        if known_by is not None:
            if known_by.tzinfo is None or known_by.utcoffset() is None:
                raise ValueError("Screening known_by must be timezone-aware")
            known_by = known_by.astimezone(timezone.utc)
            if known_by < self.cutoff:
                raise ValueError("Screening known_by must not precede the cutoff")
        object.__setattr__(self, "known_by", known_by)
        if len(history_scopes) > MAXIMUM_HISTORY_BINDING_DEPTH or (
            history_scopes and (
                history_scopes[0].cohort_id != self.history_source_cohort_id
                or history_scopes[0].provider_tier != self.history_source_provider_tier
                or history_scopes[0].history_before != self.history_before
                or history_scopes[0].binding_sha256 != self.history_binding_sha256
            )
        ):
            raise ValueError("Screening history scope chain diverged")
        object.__setattr__(self, "history_scopes", tuple(history_scopes))

    @property
    def recorded_by(self) -> datetime:
        """The instant by which every bar must have been recorded: `known_by`, else the cutoff."""
        return self.cutoff if self.known_by is None else self.known_by


_LISTING_CALENDAR = None


def _listing_calendar():
    global _LISTING_CALENDAR
    if _LISTING_CALENDAR is None:
        from options.calendar import OptionExchangeCalendar

        _LISTING_CALENDAR = OptionExchangeCalendar("XNYS")
    return _LISTING_CALENDAR


def _listing_date(member) -> date | None:
    value = member.get("list_date")
    if value is None or value == "":
        return None
    return value if isinstance(value, date) and not isinstance(value, datetime) else date.fromisoformat(str(value)[:10])


def _chain(bars):
    return revision_chain_sha256((bar["bar_revision_id"], bar["payload_sha256"]) for bar in bars)


def _daily_lineage(member, row, adjusted, raw, actions, coverage):
    """What the generation keeps of one member's daily source: the lineage heads of the adjusted and raw daily
    bars the row was computed from (count, first/last revision and bar time, ordered chain hash over revision id
    and payload hash), the two continuity chains the new-membership comparison of consecutive generations needs
    (the adjusted history without its oldest and without its latest bar) and identities of the action and
    split-coverage evidence. Never a per-bar or per-revision list: the bars are reachable through rt.bar_current
    at exactly these heads."""
    return {
        "historical_price_basis": "PROVIDER_SPLIT_ADJUSTED",
        "bar_lineage": assemble_lineage_head({
            DAILY_ADJUSTED_GROUP: bar_group_head(adjusted), DAILY_RAW_GROUP: bar_group_head(raw),
        }),
        "adjusted_without_oldest_sha256": _chain(adjusted[1:]),
        "adjusted_without_latest_sha256": _chain(adjusted[:-1]),
        "current_quote_bar_id": row["source_bar_id"],
        "previous_quote_bar_id": str(raw[-2]["bar_revision_id"]),
        "actions": id_set_identity(action["action_id"] for action in actions),
        "split_coverage": id_set_identity(item["coverage_id"] for item in coverage),
        "action_evidence_sha256": canonical_sha256(actions),
        "split_coverage_sha256": canonical_sha256(coverage),
        "reference_id": str(member["security_revision_id"]),
        "reference_sha256": member["payload_sha256"],
        "instrument_id": member["instrument_id"],
    }


def _hourly_lineage(hourly, selected):
    """The lineage head of the hourly window a row's hourly context was computed from and the selected bar."""
    return {
        "bar_lineage": assemble_lineage_head({HOURLY_RAW_GROUP: bar_group_head(hourly)}) if hourly else None,
        "selected_bar_id": str(selected["bar_revision_id"]) if selected else None,
    }


def _validate_bars(rows, member, inputs):
    indexed = {str(row["bar_revision_id"]): row for row in rows}
    if len(indexed) != len(rows):
        raise ValueError("Screening bar revisions are duplicated")
    recorded_by = inputs.recorded_by
    lineage_accepted = getattr(inputs, "source_lineage", SOURCE_LINEAGE_LOADED) == STORED_LINEAGE_ACCEPTED
    for row in rows:
        target_identity = (
            str(row["cohort_id"]) == str(inputs.cohort_id)
            and row["provider_tier"] == inputs.provider_tier.value
        )
        history_identity = (
            inputs.history_source_cohort_id is not None
            and inputs.history_source_provider_tier is not None
            and inputs.history_before is not None
            and inputs.history_binding_sha256 is not None
            and str(row["cohort_id"])
            == str(inputs.history_source_cohort_id)
            and row["provider_tier"]
            == inputs.history_source_provider_tier.value
            and row["bar_end"] < inputs.history_before
        ) or any(scope.matches(row) for scope in inputs.history_scopes)
        if (
            not (target_identity or history_identity)
            or str(row["security_id"]) != str(member["security_id"])
            or row["instrument_id"] != member["instrument_id"]
            or row["ticker"] != member["ticker"]
            or row["session_scope"] != "RTH" or not row["is_final"]
            or row["observed_at"] > recorded_by or row["bar_end"] > inputs.cutoff
            or row.get("replay_available_at") is not None and row["replay_available_at"] > recorded_by
        ):
            raise ValueError(f"Screening source identity/availability drift: {member['ticker']}")
        prices = np.array([row[key] for key in ("open", "high", "low", "close", "volume")], dtype=float)
        if (not np.isfinite(prices).all() or (prices[:4] <= 0).any() or prices[4] < 0
            or prices[1] < max(prices[0], prices[2], prices[3])
            or prices[2] > min(prices[0], prices[1], prices[3])):
            raise ValueError(f"Invalid screening bar: {member['ticker']}")
        if row["source_kind"] in {"DERIVED", "RECONCILED"} and not row["source_revision_ids"]:
            raise ValueError("Derived screening source lineage is missing")
        if row["source_kind"] == "DERIVED":
            if lineage_accepted and str(row["source_revision_ids"][0]) not in indexed:
                continue  # R78: sources not read (stored lineage accepted); skip resolving every source id
            sources = [indexed.get(str(source)) for source in row["source_revision_ids"]]
            if any(source is None for source in sources):
                if lineage_accepted:
                    continue
                raise ValueError("Derived screening causal source is missing")
            sources.sort(key=lambda source: source["bar_start"])
            contiguous = not any(a["bar_end"] != b["bar_start"] for a, b in zip(sources, sources[1:]))
            if row["interval"] in {"1wk", "1mo"}:
                session = row["session_date"]
                if row["interval"] == "1wk":
                    first = session - timedelta(days=session.weekday())
                    last = first + timedelta(days=4)
                else:
                    first = session.replace(day=1)
                    last = date(session.year + session.month // 12, session.month % 12 + 1, 1) - timedelta(days=1)
                calendar = exchange_calendars.get_calendar("XNYS")
                expected = tuple(
                    (calendar.session_open(day).to_pydatetime(), calendar.session_close(day).to_pydatetime())
                    for day in calendar.sessions_in_range(str(first), str(last))
                )
                contiguous = (
                    all(source["interval"] == "1d" for source in sources)
                    and tuple((source["bar_start"], source["bar_end"]) for source in sources) == expected
                )
            # Quiet minutes (CRWD empty minute, Nov 11): an intraday bar derived from 1m bars may skip a minute the
            # provider has no bar for (e.g. only odd lots traded, which its aggregation excludes; its own 5m bar then
            # equals ours). The 1m sources must still be ordered, non-overlapping and inside the bar's window, and the
            # aggregate check below still holds. FUTURE: accept only minutes recorded as provider-confirmed empty.
            quiet_minutes = (
                row["interval"] in {"5m", "15m", "30m", "1h"}
                and all(source["interval"] == "1m" for source in sources)
                and sources[0]["bar_start"] >= row["bar_start"] and sources[-1]["bar_end"] <= row["bar_end"]
                and all(a["bar_end"] <= b["bar_start"] for a, b in zip(sources, sources[1:]))
            )
            if (not quiet_minutes and (
                    sources[0]["bar_start"] != row["bar_start"] or sources[-1]["bar_end"] != row["bar_end"]
                    or not contiguous)
                or any(s["adjustment_basis"] != row["adjustment_basis"] for s in sources)):
                raise ValueError("Derived screening source window/basis drift")
            expected = [sources[0]["open"], max(s["high"] for s in sources),
                        min(s["low"] for s in sources), sources[-1]["close"], sum(s["volume"] for s in sources)]
            if not np.allclose(prices, expected, rtol=1e-8, atol=1e-8):
                raise ValueError("Derived screening source aggregate drift")


def produce_realtime_screening(
    inputs: RealtimeScreeningInput,
    *,
    quality_by_instrument: Mapping[int, tuple[str, ...]] | None = None,
) -> RealtimeScreeningGeneration:
    if inputs.cutoff.tzinfo is None or inputs.cutoff.utcoffset() is None:
        raise ValueError("Screening cutoff must be timezone-aware")
    if len(inputs.source_manifest_sha256) != 64 or any(c not in "0123456789abcdef" for c in inputs.source_manifest_sha256):
        raise ValueError("Screening manifest hash is invalid")
    if type(inputs.source_generation) is not int or inputs.source_generation < 1:
        raise ValueError("Screening source generation must be positive")
    members = inputs.members
    requested_quality = {
        int(instrument_id): tuple(dict.fromkeys(str(code) for code in codes if str(code)))
        for instrument_id, codes in dict(quality_by_instrument or {}).items()
    }
    member_by_instrument = {int(member["instrument_id"]): str(member["ticker"]) for member in members}
    if set(requested_quality) - set(member_by_instrument):
        raise ValueError("Screening quality names an instrument outside the cohort")
    bars_by_ticker = {}
    for bar in inputs.bars:
        bars_by_ticker.setdefault(bar["ticker"], []).append(bar)
    if not 0 < len(members) <= 1000 or len({str(m["security_id"]) for m in members}) != len(members) or len({m["ticker"] for m in members}) != len(members):
        raise ValueError("Full unique screening manifest membership is required")
    if set(bars_by_ticker) - {m["ticker"] for m in members}:
        raise ValueError("Screening bars extend beyond the exact manifest")
    calendar = exchange_calendars.get_calendar("XNYS")
    session = inputs.session
    session_close = calendar.session_close(str(session)).to_pydatetime()
    partial_session = inputs.cutoff < session_close
    daily_session = (
        calendar.previous_session(str(session)).date()
        if partial_session else session
    )
    sessions = [
        stamp.date()
        for stamp in calendar.sessions_in_range(
            calendar.session_offset(str(daily_session), -282),
            str(daily_session),
        )
    ]
    ordinals = {stamp: index for index, stamp in enumerate(sessions)}
    market_time = inputs.cutoff if partial_session else session_close
    slots = hourly_slots(calendar, market_time)
    rows, lineage, hourly_lineage, unavailable = [], {}, {}, []
    # Grouped once (an O(members x rows) rescan per member otherwise), original order kept.
    coverage_by_security, actions_by_security = {}, {}
    for item in inputs.coverage:
        coverage_by_security.setdefault(str(item["security_id"]), []).append(item)
    for item in inputs.actions:
        actions_by_security.setdefault(str(item["security_id"]), []).append(item)
    for member in sorted(members, key=lambda m: m["ticker"]):
        ticker, identity = member["ticker"], str(member["security_id"])
        try:
            if not member.get("security_revision_id") or member.get("security_type") not in {"CS", "ETF", "ETV"}:
                raise ValueError(f"Screening reference identity/type unavailable: {ticker}")
            if (
                member["observed_at"] > inputs.cutoff
                and inputs.identity_continuity_sha256 is None
            ):
                raise ValueError(f"Screening reference is not available: {ticker}")
            own = [dict(bar) for bar in bars_by_ticker.get(ticker, ())]
            _validate_bars(own, member, inputs)
            adjusted = sorted((
                b for b in own
                if b["interval"] == "1d" and b["adjustment_basis"] == "ADJUSTED"
                and b["session_date"] in ordinals
            ), key=lambda b: b["session_date"])
            raw = sorted((b for b in own if b["interval"] == "1d" and b["adjustment_basis"] == "RAW_UNADJUSTED"), key=lambda b: b["session_date"])
            first_retained = sessions[0]
            if [b["session_date"] for b in adjusted] != sessions and listed_history_matches(
                _listing_calendar(), "1d", sessions, [b["session_date"] for b in adjusted], _listing_date(member),
            ):
                # G86 (Nov 23): a member listed inside the 283 sessions (SPCX, 2026-06-12) screens on its listed days;
                # a field needing more history than it has is INSUFFICIENT_HISTORY (project_security), not a failure.
                first_retained = adjusted[0]["session_date"]
            elif [b["session_date"] for b in adjusted] != sessions:
                observed = [b["session_date"] for b in adjusted]
                mismatch = next(
                    (
                        (index, expected, actual)
                        for index, (expected, actual) in enumerate(
                            zip(sessions, observed)
                        )
                        if expected != actual
                    ),
                    None,
                )
                raise ValueError(
                    "Screening adjusted history requires exact 283 retained sessions: "
                    f"{ticker}; observed={len(observed)} "
                    f"{observed[:1]}..{observed[-1:]}; mismatch={mismatch}"
                )
            if [b["session_date"] for b in raw[-20:]] != sessions[-20:]:
                observed = [b["session_date"] for b in raw]
                raise ValueError(
                    "Screening nominal current/liquidity history unavailable: "
                    f"{ticker}; observed={len(observed)} "
                    f"{observed[-20:-19]}..{observed[-1:]}"
                )
            own_coverage = [c for c in coverage_by_security.get(identity, ()) if c["action_type"] == "SPLIT"
                            and c["window_start"] <= first_retained and c["window_end"] >= session
                            and c["received_at"] <= inputs.cutoff]
            if not own_coverage:
                raise ValueError(f"Screening split/action evidence unavailable: {ticker}")
            actions = [dict(a) for a in actions_by_security.get(identity, ())]
            if any(a["received_at"] > inputs.cutoff or a["ticker"] != ticker for a in actions):
                raise ValueError(f"Screening action evidence drift: {ticker}")
            if any(a["action_type"] == "SPLIT" and (
                not np.isfinite([float(a["split_from"]), float(a["split_to"])]).all()
                or float(a["split_from"]) <= 0 or float(a["split_to"]) <= 0
            ) for a in actions):
                raise ValueError(f"Invalid screening split evidence: {ticker}")
            own_coverage = [c for c in own_coverage if (
                c["response_action_count"] == sum(a["action_type"] == "SPLIT" and c["window_start"] <= a["effective_date"] <= c["window_end"] for a in actions)
                and all(a["received_at"] <= c["received_at"] for a in actions
                        if a["action_type"] == "SPLIT" and c["window_start"] <= a["effective_date"] <= c["window_end"])
            )]
            if not own_coverage:
                raise ValueError(f"Screening split/action coverage drift: {ticker}")
            split_dates = {a["effective_date"] for a in actions if a["action_type"] == "SPLIT"}
            for previous, current in zip(adjusted, adjusted[1:]):
                change = float(current["close"]) / float(previous["close"]) - 1
                if current["session_date"] in split_dates and (change <= -.38 or change >= .60):
                    raise ValueError(f"Screening adjusted split/action drift: {ticker}")
            # The historical basis must meet the nominal current scale at its endpoint.
            endpoint_scale_difference = abs(
                float(raw[-1]["close"]) / float(adjusted[-1]["close"]) - 1
            )
            if endpoint_scale_difference > ENDPOINT_CLOSE_SCALE_MAX_RELATIVE_DIFFERENCE:
                raise ValueError(f"Screening current adjusted/raw scale drift: {ticker}")
            historical = [dict(b) for b in adjusted[-253:]]
            nominal = {b["session_date"]: b for b in raw}
            for bar in historical:
                nominal_bar = nominal.get(bar["session_date"])
                bar["raw_close"] = float(nominal_bar["close"]) if nominal_bar else np.nan
                bar["raw_volume"] = float(nominal_bar["volume"]) if nominal_bar else np.nan
            selected = dict(member, selected_bar_revision_id=historical[-1]["bar_revision_id"], status="SELECTED")
            row = project_security(selected, historical, actions, daily_session, ordinals, split_adjusted=True)
            row["source_bar_id"] = str(raw[-1]["bar_revision_id"])
            row["values"].update(price=float(raw[-1]["close"]), volume=float(raw[-1]["volume"]))
            row["quality"] = ["SPLIT_COVERAGE_VERIFIED_OTHER_KNOWN_ACTIONS_ONLY"]
            hourly = sorted((b for b in own if b["interval"] == "1h" and b["adjustment_basis"] == "RAW_UNADJUSTED"), key=lambda b: b["bar_end"])
            hourly = [b for b in hourly if slots[0][0] <= b["bar_start"] and b["bar_end"] <= market_time]
            if any(b["source_kind"] not in {"DERIVED", "RECONCILED"} for b in hourly):
                raise ValueError(f"Screening hourly context must use raw derived bars: {ticker}")
            if len({b["bar_end"] for b in hourly}) != len(hourly):
                raise ValueError(f"Screening hourly revisions are ambiguous: {ticker}")
            selected_hourly = next((b for b in hourly if b["bar_end"] == slots[-1][1]), None)
            row["hourly"] = project_hourly(identity, selected_hourly["bar_revision_id"] if selected_hourly else None, hourly, actions, slots)
            member_lineage = _daily_lineage(member, row, adjusted, raw, actions, own_coverage)
            member_hourly_lineage = _hourly_lineage(hourly, selected_hourly)
        except ValueError as error:
            # Per-ticker outcome (G102 A2, Nov 7). On Nov 6 one ticker's missing split evidence (B4, AMD) failed
            # every Equity window for all 25. The member keeps a full-shape row with every value missing, as the
            # legacy screening does for an unavailable source member (equity/screening_projection.py), and is
            # listed in source_unavailable_members with the reason. It has no bar lineage, so reads never verify
            # bars for it, and the row count still equals the expected members everywhere downstream.
            reason = str(error)[:300]
            unavailable.append(dict(ticker=ticker, security_id=identity, status="UNAVAILABLE", reason=reason))
            placeholder = project_security(
                dict(member, selected_bar_revision_id=None, status="UNAVAILABLE"),
                [], [], daily_session, ordinals, split_adjusted=True,
            )
            placeholder["values"].update(price=None, volume=None)
            placeholder["quality"] = ["MEMBER_UNAVAILABLE"]
            placeholder["hourly"] = project_hourly(identity, None, [], [], slots)
            rows.append(placeholder)
            continue
        rows.append(row)
        lineage[identity] = member_lineage
        hourly_lineage[identity] = member_hourly_lineage
    if unavailable and len(unavailable) == len(members):
        raise ValueError(
            f"Screening has no available member: {unavailable[0]['ticker']}: {unavailable[0]['reason']}"
        )
    if requested_quality:
        quality_by_ticker = {
            member_by_instrument[instrument_id]: codes
            for instrument_id, codes in requested_quality.items()
        }
        for row in rows:
            codes = quality_by_ticker.get(str(row["ticker"]), ())
            if codes:
                row["quality"] = list(dict.fromkeys((*row.get("quality", ()), *codes)))
    unavailable_tickers = {item["ticker"] for item in unavailable}
    equity_dir = Path(__file__).resolve().parents[1] / "equity"
    manifest = dict(
        session=str(session), market_time=market_time.isoformat(), observed_at=inputs.cutoff.isoformat(),
        projection_mode="INTRADAY_ASOF_V1" if partial_session else "SESSION_CLOSE_V1",
        session_status="PARTIAL" if partial_session else "COMPLETE",
        daily_as_of_session=str(daily_session),
        source_cutoff=inputs.cutoff.isoformat(), source_publication_id=inputs.source_manifest_sha256,
        source_manifest_sha256=inputs.source_manifest_sha256, cohort_id=str(inputs.cohort_id),
        provider_tier=inputs.provider_tier.value, source_generation=inputs.source_generation,
        previous_expected_session=str(calendar.previous_session(str(session)).date()),
        expected_members=len(members), source_selected_members=len(members) - len(unavailable),
        # G102 A2 (design 6.1): DEGRADED names the unavailable members in the Screener's coverage notice
        # (screeningModel.dailyCoverageNotice); session_status keeps PARTIAL or COMPLETE.
        source_publication_status="DEGRADED" if unavailable else "PARTIAL" if partial_session else "COMPLETE",
        source_unavailable_members=unavailable,
        daily_state_contract="daily_state_extracted_v1", screening_basis=SCREENING_BASIS,
        field_contract=REALTIME_FIELDS,
        code_hashes={name: digest((equity_dir / name).read_text(encoding="utf-8")) for name in ("screening_projection.py", "technicals.py", "daily_state.py")},
        gap_code_hashes={name: digest((equity_dir / name).read_text(encoding="utf-8")) for name in ("screening_gaps.py", "gap_detection.py")},
        contract_hash=digest(dict(fields=REALTIME_FIELDS, patterns=PATTERNS, basis=SCREENING_BASIS)),
        projection_code_sha256=(
            digest(Path(__file__).read_text(encoding="utf-8"))
            if requested_quality
            else LEGACY_PROJECTION_CODE_SHA256
        ),
        input_sha256=inputs_sha256(inputs), lineage_contract=dict(version=SCREENING_LINEAGE_VERSION),
    )
    manifest.update(source_manifest_continuity_fields(inputs))
    payload = finalize(rows, manifest, lineage)
    payload.update(
        gap_contract=REALTIME_GAP_CATALOG,
        action_coverage="SPLIT_COVERAGE_VERIFIED_OTHER_KNOWN_ACTIONS_ONLY",
        hourly_contract=HOURLY_CATALOG, hourly_lineage=hourly_lineage,
        hourly_source=dict(
            status="READY" if all(
                r["hourly"]["values"]["close"] is not None for r in rows if r["ticker"] not in unavailable_tickers
            ) else "UNAVAILABLE",
            market_time=market_time.isoformat(), expected_market_time=market_time.isoformat(),
            source_cutoff=inputs.cutoff.isoformat(), source_publication_id=inputs.source_manifest_sha256,
            slot_start=slots[-1][0].isoformat(), slot_minutes=int((slots[-1][1] - slots[-1][0]).total_seconds() / 60),
            snapshot_cutoff=inputs.cutoff.isoformat(), price_basis="RAW_ACTION_GATED",
            code_hash=digest((equity_dir / "screening_hourly.py").read_text(encoding="utf-8")),
        ),
        hourly_coverage={name: sum(r["hourly"]["values"][name] is not None for r in rows) for name in HOURLY_FIELDS},
    )
    payload.pop("generation")
    payload["generation"] = digest(payload)
    manifest = require_bounded_screening_manifest(
        {name: value for name, value in payload.items() if name != "rows"}, members=len(members),
    )
    return build_screening_generation(
        cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier, session_date=session,
        expected_members=len(members), generated_at=inputs.cutoff,
        manifest=manifest,
        rows=tuple((UUID(r["security_id"]), r["ticker"], r["eligible"], r) for r in rows),
    )
