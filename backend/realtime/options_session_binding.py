"""r207 "bind" (Dec 4 2026): the Options session-level binding at activation, phase A of
`rollout/r206/SESSION_BINDING_DESIGN.md` (sections 2.2, 2.3, 3 and 6).

Today (r206, BIND permanent) the three resident Options roles - p8-ingress, p8-market-state, p8-flow - wait at the
session row (~14:32:20) until the scheduler attaches the session's first per-E downstream binding (~14:36:30), and take
from that binding only session-level identity: the control plane ids (session date, cohort, plan, manifest, profile,
slot set), the source flow (journal generation + stream session ids) and the activation's contracts (ticker,
instrument id, underlyer, expiry, catalog version). All of that is written by the lifecycle's SESSION_ACTIVATION
transaction and never changes during the session (the session row is immutable, the slot set is version 1, the C6 plan is
frozen). The **session template** (`P8SessionTemplate`) is that identity, derived from those rows as soon as the session
row exists, with exactly the attributes the role paths read (`binding.enrollment.control_plane.*`,
`binding.enrollment.activity_selection.contracts`, `binding.window_id`).

`REALTIME_V3_OPTIONS_SESSION_BINDING` (p8-ingress, p8-market-state, p8-flow and the Options scheduler; the P8 window role
and the lifecycle never read it):
- OFF (unset, blank or OFF): r206 exactly. Nothing below runs.
- RECORD: r206 behaviour, plus: each resident role derives the template at the session row (read-only reads, no rows, no
  provider calls), logs `P8_SESSION_TEMPLATE event=DERIVED`, and at the first attach compares it field by field with the
  per-E binding it binds (and the shard map / flow scope / journal registration inputs derived from both), logging
  `P8_SESSION_TEMPLATE event=COMPARED match=true|false diffs=[...]`. The scheduler logs `OPTIONS_FIRST_WINDOW_RECORD`
  and `OPTIONS_OPENING_BREADTH_RECORD` (what ON would do; no provider call).
- ON: the resident roles bind to the template at the session row instead of waiting for the first attach (ingress
  registers the journal ~3 s after activation; market-state and flow consume the stream from its first frame). Failure
  rules (design 3.3): a template that cannot be built is REFUSED (FAULT, today's path); a mismatch at the first attach is
  a FAULT `P8_SESSION_TEMPLATE_DIVERGED` (market-state / flow restart once onto the per-E binding, ingress keeps running);
  two template-bound failures in one session put the role on today's path for the rest of the day.
- Any other value refuses the service at its start (before any wait).
"""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

from .contracts import MarketChannel, canonical_sha256

UTC = timezone.utc
_LOGGER = logging.getLogger(__name__)

OPTIONS_SESSION_BINDING_ENVIRONMENT = "REALTIME_V3_OPTIONS_SESSION_BINDING"
SESSION_BINDING_OFF = "OFF"
SESSION_BINDING_RECORD = "RECORD"
SESSION_BINDING_ON = "ON"
# The services on which ON is built and drilled (R4 on fakes). A service not listed refuses ON at its start (the
# existing ON-refused pattern); OFF and RECORD are accepted everywhere.
SESSION_BINDING_ON_SERVICES = frozenset({"INGRESS", "MARKET_STATE", "FLOW", "SCHEDULER"})

TEMPLATE_SCHEMA = "advanced-options-p8-session-template-v1"
# Design 3.3: deriving the template takes ~0.1 s (a few indexed reads; R1 0.07-0.15 s); longer than this is a refusal.
TEMPLATE_MAXIMUM_SECONDS = 30.0
# r207 bind v2 (review Dec 3): the role waits for its derive at most this long (stop-aware; the derive runs in a
# thread), and every statement the derive sends is bounded; over budget = REFUSED, today's path.
TEMPLATE_DERIVE_BUDGET_SECONDS = 10.0
TEMPLATE_STATEMENT_TIMEOUT = "5s"
TEMPLATE_LOCK_TIMEOUT = "2s"


def bound_template_statements(cursor) -> None:
    """The derive's / watcher's statement bounds, as the first statements of their read-only transaction."""
    cursor.execute(f"SET LOCAL statement_timeout = '{TEMPLATE_STATEMENT_TIMEOUT}'")
    cursor.execute(f"SET LOCAL lock_timeout = '{TEMPLATE_LOCK_TIMEOUT}'")
# Design 3.3: after this many template-bound failures in one session the role takes today's path for the day.
TEMPLATE_FAILURE_LIMIT = 2
# Design 2.3: a consumer with no checkpoint starts at the journal's first frame when the journal is at most this old.
SESSION_JOURNAL_START_MAX_AGE = timedelta(minutes=10)
SESSION_JOURNAL_START = "SESSION_JOURNAL_START"
# Design 2.4: under ON the first window's Options cutoff is the capture review + this, never later than today's O.
FIRST_WINDOW_RELEASE_AFTER_CAPTURE = timedelta(seconds=30)
STATUS_DIR_ENVIRONMENT = "REALTIME_V2_P8_STATUS_DIR"
DEFAULT_STATUS_DIR = "/var/lib/realtime-v2-reports/p8"


class SessionTemplateRefused(RuntimeError):
    """The template cannot be built or validated; `reason` is a short code. The caller takes today's path."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}{': ' + detail if detail else ''}")
        self.reason = reason
        self.detail = detail


def options_session_binding_mode(environment=None, *, service: str | None = None) -> str:
    """OFF (unset, blank or OFF), RECORD or ON. Any other value raises (the service refuses to start); so does ON on a
    service that is not in SESSION_BINDING_ON_SERVICES (`service` = INGRESS / MARKET_STATE / FLOW / SCHEDULER)."""
    raw = (os.environ if environment is None else environment).get(OPTIONS_SESSION_BINDING_ENVIRONMENT)
    value = "" if raw is None else str(raw).strip().upper()
    if value in ("", SESSION_BINDING_OFF):
        return SESSION_BINDING_OFF
    if value == SESSION_BINDING_RECORD:
        return SESSION_BINDING_RECORD
    if value == SESSION_BINDING_ON:
        if service is not None and service not in SESSION_BINDING_ON_SERVICES:
            raise ValueError(
                f"{OPTIONS_SESSION_BINDING_ENVIRONMENT}=ON is refused on {service}: not built for this service "
                "(use RECORD)"
            )
        return SESSION_BINDING_ON
    raise ValueError(
        f"{OPTIONS_SESSION_BINDING_ENVIRONMENT} must be unset, OFF, RECORD or ON, not {str(raw)[:40]!r}"
    )


def announce_options_session_binding(service: str, environment=None) -> str:
    """The service-start check: the mode (an invalid value raises: the service refuses to start); a set key prints one
    `OPTIONS_SESSION_BINDING_SETTING` line (unset prints nothing)."""
    mode = options_session_binding_mode(environment, service=service)
    raw = (os.environ if environment is None else environment).get(OPTIONS_SESSION_BINDING_ENVIRONMENT)
    if raw is not None and str(raw).strip():
        print(json.dumps({
            "event": "OPTIONS_SESSION_BINDING_SETTING",
            "service": service,
            "mode": mode,
            "on_services": sorted(SESSION_BINDING_ON_SERVICES),
        }, sort_keys=True), flush=True)
    return mode


# --- the template ----------------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class SessionContract:
    """One activation contract: exactly the attributes the role paths read from `activity_selection.contracts`."""
    contract_ticker: str
    instrument_id: int
    underlyer: str
    expiration_date: date
    catalog_version_id: int
    contract_id: int


@dataclass(frozen=True, slots=True)
class SessionActivitySelection:
    contracts: tuple[SessionContract, ...]


@dataclass(frozen=True, slots=True)
class SessionControlPlane:
    """The control-plane attributes the V3 role paths read (`binding.enrollment.control_plane.<name>`). No receipts,
    no per-E clocks: those stay on the per-E binding, which the window role keeps using."""
    session_date: date
    cohort_id: UUID
    plan_id: UUID
    manifest_id: UUID
    manifest_sha256: str
    profile_sha256: str
    slot_set_sha256: str
    universe_sha256: str
    option_underlyings: tuple[str, ...]
    source_flow: object  # OptionSourceFlowIdentity (the journal source checks the type)


@dataclass(frozen=True, slots=True)
class SessionEnrollment:
    control_plane: SessionControlPlane
    activity_selection: SessionActivitySelection


@dataclass(frozen=True, slots=True)
class P8SessionTemplate:
    session_binding_id: UUID
    enrollment: SessionEnrollment
    window_id: UUID
    # The flow role's in-memory StageContext window record (never persisted, never read by the flow stage): the
    # session's acquisition start instead of a per-E Options cutoff.
    flow_context_cutoff: datetime
    sequence: int = 0

    @property
    def template_sha256(self) -> str:
        return canonical_sha256({
            "schema": TEMPLATE_SCHEMA,
            "session_binding_id": str(self.session_binding_id),
            "parts": session_template_parts(self),
        })


def session_template_evidence(template: P8SessionTemplate, *, template_failures: int = 0) -> dict[str, object]:
    """The role status file's `downstream_binding` while a role is BOUND_TO_SESSION (ON only)."""
    control = template.enrollment.control_plane
    value = {
        "schema": TEMPLATE_SCHEMA,
        "session_binding_id": str(template.session_binding_id),
        "template_sha256": template.template_sha256,
        "template_window_id": str(template.window_id),
        "cohort_id": str(control.cohort_id),
        "journal_generation": str(control.source_flow.journal_generation),
        "contracts": len(template.enrollment.activity_selection.contracts),
        "template_failures": int(template_failures),
    }
    value["evidence_sha256"] = canonical_sha256(value)
    return value


def validate_session_template_evidence(value: object) -> None:
    """The health check's test of a BOUND_TO_SESSION status (raises RuntimeError)."""
    if not isinstance(value, dict) or value.get("schema") != TEMPLATE_SCHEMA:
        raise RuntimeError("P8 session template evidence is unavailable")
    unsigned = dict(value)
    digest = unsigned.pop("evidence_sha256", None)
    try:
        UUID(str(value["session_binding_id"]))
        UUID(str(value["template_window_id"]))
        contracts = int(value["contracts"])
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError("P8 session template evidence is invalid") from error
    template_sha256 = value.get("template_sha256")
    if (
        digest != canonical_sha256(unsigned)
        or not isinstance(template_sha256, str)
        or len(template_sha256) != 64
        or contracts < 1
    ):
        raise RuntimeError("P8 session template evidence changed")


def session_template_window_id(session_binding_id: UUID) -> UUID:
    return uuid5(NAMESPACE_URL, f"p8-session-template:{session_binding_id}")


def is_session_template(binding) -> bool:
    return isinstance(binding, P8SessionTemplate)


def session_template_parts(binding) -> dict[str, object]:
    """The session-constant parts of a binding as plain values: of a template, or of a per-E production binding
    (`P8CanaryExecutionBinding`). Equal parts = the roles see the same identity either way."""
    control = binding.enrollment.control_plane
    if isinstance(control, SessionControlPlane):
        universe_sha256 = control.universe_sha256
        underlyings = tuple(control.option_underlyings)
    else:
        universe_sha256 = control.universe.sha256
        underlyings = tuple(control.universe.option_underlyings)
    source_flow = control.source_flow
    return {
        "control": {
            "session_date": control.session_date.isoformat(),
            "cohort_id": str(control.cohort_id),
            "plan_id": str(control.plan_id),
            "manifest_id": str(control.manifest_id),
            "manifest_sha256": control.manifest_sha256,
            "profile_sha256": control.profile_sha256,
            "slot_set_sha256": control.slot_set_sha256,
            "universe_sha256": universe_sha256,
            "option_underlyings": list(underlyings),
        },
        "source_flow": {
            "journal_generation": str(source_flow.journal_generation),
            "stream_session_ids": sorted(str(value) for value in source_flow.stream_session_ids),
            "source_flow_id": str(source_flow.source_flow_id),
            "source_flow_sha256": source_flow.source_flow_sha256,
        },
        "contracts": [
            [
                row.contract_ticker,
                int(row.instrument_id),
                row.underlyer,
                row.expiration_date.isoformat(),
                int(row.catalog_version_id),
                int(row.contract_id),
            ]
            for row in binding.enrollment.activity_selection.contracts
        ],
    }


MAXIMUM_LOGGED_DIFFS = 12


def compare_session_template(expected: dict, actual: dict) -> list[str]:
    """Field-by-field differences between two parts documents (`session_template_parts`, optionally with derived
    parts added under "derived"), as short `path: expected != actual` lines. Empty = identical."""
    diffs: list[str] = []

    def walk(path: str, left, right) -> None:
        if isinstance(left, dict) and isinstance(right, dict):
            for key in sorted(set(left) | set(right)):
                if key not in left or key not in right:
                    diffs.append(f"{path}.{key}: {'absent' if key not in left else 'present'} != "
                                 f"{'absent' if key not in right else 'present'}")
                    continue
                walk(f"{path}.{key}", left[key], right[key])
            return
        if (
            isinstance(left, list) and isinstance(right, list)
            and left and right and isinstance(left[0], list)
        ):
            if len(left) != len(right):
                diffs.append(f"{path}: count {len(left)} != {len(right)}")
            for index, (one, other) in enumerate(zip(left, right)):
                if one != other:
                    diffs.append(f"{path}[{index}]: {one} != {other}")
            return
        if left != right:
            diffs.append(f"{path}: {str(left)[:120]} != {str(right)[:120]}")

    walk("", expected, actual)
    return [line.lstrip(".") for line in diffs]


def build_p8_session_template(
    *, provider, session_state, bundle, monotonic=time.monotonic, stop_event=None,
) -> P8SessionTemplate:
    """The template from the activation rows only (read-only; no provider call): the acquisition binding and the C6
    plan (session state), the stored control identity and slot set version 1 (the same reads the per-E
    `bind_continuous_selection` makes), and the contracts' instrument ids. Raises SessionTemplateRefused.
    v2: its statements are bounded (TEMPLATE_STATEMENT_TIMEOUT / TEMPLATE_LOCK_TIMEOUT) and a set `stop_event` refuses
    between steps (reason STOPPED)."""

    def check_stop():
        if stop_event is not None and stop_event.is_set():
            raise SessionTemplateRefused("STOPPED")

    from .advanced_options_control_plane import _NIL_UUID, _slot_set_identity
    from .advanced_options_flow_policy import load_advanced_options_flow_policy
    from .database_access_v2 import APP_ROLE
    from .option_flow.conditions import load_default_live_semantics
    from .option_slot_set import SlotSetKind, SlotSetMember, SlotSetPurpose, SlotSetVersion
    from .option_source_flow import build_option_source_flow_identity

    started = monotonic()
    try:
        package = session_state.load_package()
        acquisition = session_state.load_acquisition_binding()
        session_binding = session_state.load_preopen_session_binding(bundle)
        selection = session_state.load_c6_selection_plan()
    except Exception as error:  # noqa: BLE001 - a refusal, never a role failure
        raise SessionTemplateRefused("SESSION_STATE_UNAVAILABLE", f"{type(error).__name__}: {str(error)[:160]}")
    check_stop()
    if session_binding is None:
        raise SessionTemplateRefused("SESSION_BINDING_UNAVAILABLE")
    if selection is None:
        raise SessionTemplateRefused("C6_SELECTION_UNAVAILABLE")
    members = tuple(selection.members)
    tickers = tuple(sorted(row.contract_ticker for row in members))
    if tickers != tuple(acquisition.contract_tickers) or len(set(tickers)) != len(tickers):
        raise SessionTemplateRefused(
            "CONTRACTS_NOT_ACQUISITION", f"selection={len(tickers)} acquisition={len(acquisition.contract_tickers)}"
        )
    plan_id = UUID(str(package["orchestration"]["plan_id"]))
    cohort_id = acquisition.authority.cohort_id
    with provider.transaction(APP_ROLE, read_only=True) as unit:
        bound_template_statements(unit.cursor)
        unit.cursor.execute(
            "SELECT profile.profile_id::text,profile.profile_sha256,"
            "manifest.manifest_id::text,manifest.manifest_sha256,"
            "cohort.cohort_id::text,cohort.cohort_sha256,"
            "manifest.universe_sha256,cohort.configuration_sha256,"
            "cohort.mode,cohort.model_bundle_sha256,cohort.valuation_sha256,"
            "version.effective_at,version.policy_sha256,"
            "plan.config_sha256,manifest.allocation_policy_sha256 "
            "FROM rt.cohorts AS cohort "
            "JOIN rt.subscription_manifests AS manifest USING(manifest_id) "
            "JOIN rt.capability_profiles AS profile USING(profile_id) "
            "JOIN rt.service_plans AS plan ON plan.cohort_id=cohort.cohort_id "
            "AND plan.plan_id=%s "
            "JOIN rt.slot_set_current AS current "
            "ON current.cohort_id=cohort.cohort_id "
            "JOIN rt.slot_set_versions AS version "
            "ON version.cohort_id=current.cohort_id "
            "AND version.version=current.version WHERE cohort.cohort_id=%s",
            (str(plan_id), str(cohort_id)),
        )
        identity = unit.cursor.fetchone()
        if identity is None:
            raise SessionTemplateRefused("CONTROL_IDENTITY_UNAVAILABLE")
        unit.cursor.execute(
            "SELECT instrument_id,channel,purpose,priority,catalog_version_id "
            "FROM rt.slot_set_members WHERE cohort_id=%s AND version=1 "
            "ORDER BY instrument_id,channel",
            (str(cohort_id),),
        )
        slot_rows = tuple(unit.cursor.fetchall())
        unit.cursor.execute(
            "SELECT contract_id,instrument_id FROM rt.instruments WHERE contract_id=ANY(%s)",
            ([int(row.contract_id) for row in members],),
        )
        instruments = {int(row[0]): int(row[1]) for row in unit.cursor.fetchall()}
    check_stop()
    if UUID(str(identity[4])) != cohort_id:
        raise SessionTemplateRefused("CONTROL_IDENTITY_CHANGED")
    missing = sorted(row.contract_ticker for row in members if int(row.contract_id) not in instruments)
    if missing:
        # Design 3.4: only a missing instrument id refuses the whole template (no shard map without it).
        raise SessionTemplateRefused("INSTRUMENT_ID_MISSING", ",".join(missing[:5]))
    slots = tuple(
        SlotSetMember(int(row[0]), MarketChannel(row[1]), SlotSetPurpose(row[2]), int(row[3]), int(row[4]))
        for row in slot_rows
    )
    if (
        {row.instrument_id for row in slots} != {instruments[int(row.contract_id)] for row in members}
        or {(row.instrument_id, row.catalog_version_id) for row in slots}
        != {(instruments[int(row.contract_id)], int(row.catalog_version_id)) for row in members}
    ):
        raise SessionTemplateRefused("SLOT_SET_NOT_CONTRACTS")
    slot_set = SlotSetVersion(
        cohort_id=_NIL_UUID,
        version=1,
        kind=SlotSetKind.PRE_SESSION,
        effective_at=identity[11],
        policy_sha256=identity[12],
        members=slots,
    )
    source_flow = build_option_source_flow_identity(
        journal_generation=acquisition.authority.journal_generation,
        stream_session_ids=(acquisition.stream_session_id,),
        condition_semantics_sha256=load_default_live_semantics().semantics_sha256,
        flow_policy_sha256=load_advanced_options_flow_policy().sha256,
    )
    underlyings = tuple(sorted({str(value).strip().upper() for value in package["cohort"]["underlyings"]}))
    contracts = tuple(sorted(
        (
            SessionContract(
                contract_ticker=row.contract_ticker,
                instrument_id=instruments[int(row.contract_id)],
                underlyer=row.underlying,
                expiration_date=row.expiration,
                catalog_version_id=int(row.catalog_version_id),
                contract_id=int(row.contract_id),
            )
            for row in members
        ),
        key=lambda row: (row.underlyer, row.contract_ticker),  # = OptionActivitySelectionRecord's order
    ))
    control = SessionControlPlane(
        session_date=acquisition.authority.session_date,
        cohort_id=cohort_id,
        plan_id=plan_id,
        manifest_id=UUID(str(identity[2])),
        manifest_sha256=str(identity[3]),
        profile_sha256=str(identity[1]),
        slot_set_sha256=canonical_sha256(_slot_set_identity(slot_set)),
        universe_sha256=str(identity[6]),
        option_underlyings=underlyings,
        source_flow=source_flow,
    )
    seconds = monotonic() - started
    if seconds > TEMPLATE_MAXIMUM_SECONDS:
        raise SessionTemplateRefused("TEMPLATE_TOO_SLOW", f"{seconds:.1f}s")
    return P8SessionTemplate(
        session_binding_id=session_binding.binding_id,
        enrollment=SessionEnrollment(control, SessionActivitySelection(contracts)),
        window_id=session_template_window_id(session_binding.binding_id),
        flow_context_cutoff=acquisition.authority.acquisition_start,
    )


# --- the per-session ledger (design 3.3: counted in a file on the reports volume) -------------------------------------

def session_binding_ledger_path(environment, kind_value: str) -> Path:
    directory = Path(str((os.environ if environment is None else environment).get(
        STATUS_DIR_ENVIRONMENT, DEFAULT_STATUS_DIR,
    )))
    return directory / f"session-binding-{kind_value.casefold().replace('_', '-')}.json"


def load_session_binding_ledger(path: Path, session_binding_id: UUID) -> dict[str, object]:
    """{"session_binding_id", "template_failures", "diverged"} for this session; a missing, unreadable or other
    session's file is a fresh ledger."""
    fresh = {"session_binding_id": str(session_binding_id), "template_failures": 0, "diverged": False}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return fresh
    if not isinstance(value, dict) or value.get("session_binding_id") != str(session_binding_id):
        return fresh
    return {
        "session_binding_id": str(session_binding_id),
        "template_failures": int(value.get("template_failures") or 0),
        "diverged": bool(value.get("diverged")),
    }


def write_session_binding_ledger(path: Path, ledger: dict[str, object]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".partial")
        temporary.write_text(json.dumps(ledger, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(temporary, path)
    except OSError as error:
        _LOGGER.error("P8_SESSION_TEMPLATE event=LEDGER_NOT_WRITTEN path=%s error=%s", path, error)


def session_template_fallback_reason(ledger: dict[str, object]) -> str | None:
    if ledger.get("diverged"):
        return "DIVERGED_EARLIER_IN_SESSION"
    if int(ledger.get("template_failures") or 0) >= TEMPLATE_FAILURE_LIMIT:
        return "TEMPLATE_FAILURE_LIMIT"
    return None


# --- the flow journal start (design 2.3) ------------------------------------------------------------------------------

def options_session_journal_start_point(path, *, environment=None, now: datetime | None = None):
    """ON only: (journal start, 0, 0) for a consumer with no checkpoint when the journal began at most
    SESSION_JOURNAL_START_MAX_AGE ago (the stream's first frame: the prints of the session's first minutes are stored);
    None otherwise - OFF / RECORD (the journal is not read), an older journal, no start, or a read failure - and the
    caller uses its r206 rule."""
    if options_session_binding_mode(environment) != SESSION_BINDING_ON:
        return None
    from .journal import RawJournalReader

    checked = now or datetime.now(UTC)
    try:
        started = RawJournalReader(path).started_at()
    except Exception as error:  # noqa: BLE001 - the r206 rule is the fallback
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE start=R206_RULE reason=JOURNAL_START_UNREADABLE error=%s",
            f"{type(error).__name__}: {str(error)[:160]}",
        )
        return None
    if started is None:
        return None
    age = checked - started
    if age > SESSION_JOURNAL_START_MAX_AGE:
        _LOGGER.warning(
            "P8_SESSION_TEMPLATE start=R206_RULE reason=JOURNAL_OLDER_THAN_MAX journal_started_at=%s "
            "age_seconds=%.1f max_seconds=%d",
            started.isoformat(), age.total_seconds(), int(SESSION_JOURNAL_START_MAX_AGE.total_seconds()),
        )
        return None
    _LOGGER.warning(
        "P8_SESSION_TEMPLATE start=%s journal_started_at=%s age_seconds=%.1f",
        SESSION_JOURNAL_START, started.isoformat(), age.total_seconds(),
    )
    return started, 0, 0


# --- the Options scheduler (design 2.4 / 2.5) -------------------------------------------------------------------------

FIRST_WINDOW_MINIMUM_MARGIN = timedelta(seconds=5)
OPENING_BREADTH_RECORD = "OPTIONS_OPENING_BREADTH_RECORD"
OPENING_BREADTH = "OPTIONS_OPENING_BREADTH"
FIRST_WINDOW_RECORD = "OPTIONS_FIRST_WINDOW_RECORD"
# v2 (review Dec 3): the opening pass must never delay a window. Equity windows cut every 5 minutes from open + 5 min;
# a cut's INPUT_READY receipt is materialized ~70 s later (Dec 1 / Dec 2: 69-71 s). The pass runs only when no receipt
# is waiting, ends EQUITY_RECEIPT_EARLIEST - OPENING_BREADTH_MARGIN after the next cut that can bring one, is skipped
# while the last cut's receipt may still come (up to EQUITY_RECEIPT_LATEST after it) and when less than
# OPENING_BREADTH_MINIMUM_SECONDS would be left.
EQUITY_WINDOW = timedelta(minutes=5)
EQUITY_RECEIPT_EARLIEST = timedelta(seconds=60)
EQUITY_RECEIPT_LATEST = timedelta(seconds=180)
OPENING_BREADTH_MARGIN = timedelta(seconds=5)
OPENING_BREADTH_MINIMUM_SECONDS = 30.0
_HEAD_UNREADABLE_LOG_EVERY = 30


def opening_breadth_deadline(checked: datetime, open_at: datetime):
    """(deadline, None) for an opening pass started at `checked`, or (None, reason) when it must not run now."""
    first_cut = open_at + EQUITY_WINDOW
    since_open = checked - open_at
    last_cut = open_at + EQUITY_WINDOW * int(since_open / EQUITY_WINDOW) if since_open >= timedelta(0) else open_at
    if last_cut < first_cut:
        next_receipt = first_cut + EQUITY_RECEIPT_EARLIEST
    else:
        since_cut = checked - last_cut
        if since_cut < EQUITY_RECEIPT_EARLIEST:
            next_receipt = last_cut + EQUITY_RECEIPT_EARLIEST
        elif since_cut < EQUITY_RECEIPT_LATEST:
            return None, "EQUITY_RECEIPT_DUE"
        else:
            next_receipt = last_cut + EQUITY_WINDOW + EQUITY_RECEIPT_EARLIEST
    deadline = next_receipt - OPENING_BREADTH_MARGIN
    if (deadline - checked).total_seconds() < OPENING_BREADTH_MINIMUM_SECONDS:
        return None, "NO_TIME_BEFORE_THE_NEXT_EQUITY_RECEIPT"
    return deadline, None


def _hook_error(error: BaseException) -> str:
    return f"{type(error).__name__}: {str(error)[:160]}"


class SessionBindingScheduler:
    """The scheduler's part of the switch (RECORD or ON; OFF passes no object at all, so the cycle is r206 exactly).
    Both hooks are guarded as a whole: any exception is one log line and a skipped result, never the cycle's error.

    `opening`: once per session date and process, on the first cycle that reads the session's downstream head
    successfully (a failed read is retried next cycle); when no downstream binding is attached yet, RECORD logs
    `OPTIONS_OPENING_BREADTH_RECORD would_start=<t>` (no provider call) and ON runs the opening breadth pass
    (`run_breadth(deadline)`, keyed by the session open) - only when no Equity receipt is waiting and with a deadline
    before the next receipt can come (`opening_breadth_deadline`), so it never delays the first window.
    `first_window_cutoff`: for the session's first window (sequence 1) only. O1 = min(today's O, capture review + 30 s)
    applies under ON when the residents are live (the session's journal registration was WRITING before this capture
    started) and O1 is still at least FIRST_WINDOW_MINIMUM_MARGIN ahead; RECORD logs `OPTIONS_FIRST_WINDOW_RECORD` and
    keeps today's O. Windows 2..78 are never changed."""

    def __init__(self, mode: str):
        if mode not in (SESSION_BINDING_RECORD, SESSION_BINDING_ON):
            raise ValueError("session binding scheduler mode must be RECORD or ON")
        self.mode = mode
        self._opening_seen: set = set()
        self._head_failures = 0

    def opening(self, provider, *, session_date, checked: datetime, run_breadth, receipt_waiting: bool = False,
                open_at: datetime | None = None):
        if session_date in self._opening_seen:
            return None
        try:
            return self._opening(provider, session_date=session_date, checked=checked, run_breadth=run_breadth,
                                 receipt_waiting=receipt_waiting, open_at=open_at)
        except Exception as error:  # noqa: BLE001 - evidence / display only, never the window path
            self._opening_seen.add(session_date)
            _LOGGER.warning("%s skipped=HOOK_ERROR error=%s", OPENING_BREADTH, _hook_error(error))
            return {"status": "SKIPPED_HOOK_ERROR"}

    def _opening(self, provider, *, session_date, checked, run_breadth, receipt_waiting, open_at):
        from .database_access_v2 import APP_ROLE

        try:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                unit.cursor.execute(
                    "SELECT session.session_binding_id::text,session.created_at,head.sequence "
                    "FROM rt.advanced_options_continuous_sessions AS session "
                    "LEFT JOIN rt.advanced_options_downstream_heads AS head USING(session_binding_id) "
                    "WHERE session.session_date=%s",
                    (session_date,),
                )
                row = unit.cursor.fetchone()
        except Exception as error:  # noqa: BLE001 - not marked seen: the next cycle reads again
            self._head_failures += 1
            if self._head_failures == 1 or self._head_failures % _HEAD_UNREADABLE_LOG_EVERY == 0:
                _LOGGER.warning("%s skipped=HEAD_UNREADABLE failures=%d error=%s", OPENING_BREADTH,
                                self._head_failures, _hook_error(error))
            return {"status": "HEAD_UNREADABLE"}
        self._opening_seen.add(session_date)
        sequence = None if row is None or row[2] is None else int(row[2])
        session_row_age = None if row is None or row[1] is None else (checked - row[1]).total_seconds()
        if open_at is None:
            from options.calendar import OptionExchangeCalendar

            open_at = OptionExchangeCalendar().session_open(session_date)
        deadline, reason = opening_breadth_deadline(checked, open_at)
        if receipt_waiting:
            deadline, reason = None, "EQUITY_RECEIPT_WAITING"
        evidence = {
            "mode": self.mode,
            "would_start": checked.isoformat(),
            "session_row_age_seconds": None if session_row_age is None else round(session_row_age, 1),
            "downstream_sequence": sequence,
            "deadline": None if deadline is None else deadline.isoformat(),
            "skip_reason": reason,
        }
        if sequence != 0:
            evidence["status"] = "SKIPPED_ALREADY_ATTACHED"
            _LOGGER.warning("%s skipped=ALREADY_ATTACHED downstream_sequence=%s", OPENING_BREADTH, sequence)
            return evidence
        if self.mode == SESSION_BINDING_RECORD:
            evidence["status"] = "RECORD"
            _LOGGER.warning(
                "%s would_start=%s would_deadline=%s would_skip=%s session_row_age_seconds=%s provider_calls=0",
                OPENING_BREADTH_RECORD, checked.isoformat(), evidence["deadline"], reason,
                evidence["session_row_age_seconds"],
            )
            return evidence
        if reason is not None:
            evidence["status"] = "SKIPPED_" + reason
            _LOGGER.warning("%s skipped=%s checked=%s", OPENING_BREADTH, reason, checked.isoformat())
            return evidence
        result = run_breadth(deadline)
        evidence["status"] = "RAN"
        evidence["breadth"] = result
        _LOGGER.warning(
            "%s started=%s deadline=%s session_row_age_seconds=%s result=%s",
            OPENING_BREADTH, checked.isoformat(), deadline.isoformat(), evidence["session_row_age_seconds"],
            json.dumps(result, sort_keys=True, default=str)[:400],
        )
        return evidence

    def first_window_cutoff(
        self, provider, *, journal_generation, capture_started: datetime, observed: datetime,
        options_cutoff: datetime, now: datetime, authorized_cutoffs=(),
    ):
        """(the Options cutoff to authorize, evidence). Any exception: today's O and a skipped evidence (one line).
        `authorized_cutoffs`: the cutoffs already authorized for this Equity receipt (a retry after a crash between the
        authorization and the attach): under ON an earlier stored cutoff is reused as is, so a retry never authorizes a
        second, different O for the same window."""
        try:
            return self._first_window_cutoff(
                provider, journal_generation=journal_generation, capture_started=capture_started, observed=observed,
                options_cutoff=options_cutoff, now=now, authorized_cutoffs=authorized_cutoffs,
            )
        except Exception as error:  # noqa: BLE001 - today's O, never the cycle's error
            _LOGGER.warning("%s mode=%s skipped=HOOK_ERROR error=%s", FIRST_WINDOW_RECORD, self.mode,
                            _hook_error(error))
            return options_cutoff, {"mode": self.mode, "status": "SKIPPED_HOOK_ERROR", "applied": "NO_HOOK_ERROR"}

    def _first_window_cutoff(
        self, provider, *, journal_generation, capture_started, observed, options_cutoff, now, authorized_cutoffs,
    ):
        from .database_access_v2 import APP_ROLE

        stored = min(authorized_cutoffs) if authorized_cutoffs else None
        if self.mode == SESSION_BINDING_ON and stored is not None and stored < options_cutoff:
            evidence = {
                "mode": self.mode, "cutoff": options_cutoff.isoformat(), "chosen_cutoff": stored.isoformat(),
                "applied": "YES_STORED", "reviewed_at": observed.isoformat(),
            }
            _LOGGER.warning("%s mode=ON applied=YES_STORED chosen_cutoff=%s cutoff=%s", FIRST_WINDOW_RECORD,
                            stored.isoformat(), options_cutoff.isoformat())
            return stored, evidence
        would = min(options_cutoff, observed + FIRST_WINDOW_RELEASE_AFTER_CAPTURE)
        registration = None
        try:
            with provider.transaction(APP_ROLE, read_only=True) as unit:
                unit.cursor.execute(
                    "SELECT status,created_at FROM rt.advanced_journal_registry WHERE journal_generation=%s",
                    (str(journal_generation),),
                )
                registration = unit.cursor.fetchone()
        except Exception as error:  # noqa: BLE001 - unknown = not live: today's O
            _LOGGER.warning("%s registration=UNREADABLE error=%s", FIRST_WINDOW_RECORD, _hook_error(error))
        residents_live = bool(
            registration is not None
            and str(registration[0]) in ("WRITING", "DRAINING", "DRAINED")
            and registration[1] is not None
            and registration[1] <= capture_started
        )
        evidence = {
            "mode": self.mode,
            "would_cutoff": would.isoformat(),
            "cutoff": options_cutoff.isoformat(),
            "residents_live": residents_live,
            "registration_at": None if registration is None or registration[1] is None else registration[1].isoformat(),
            "capture_started": capture_started.isoformat(),
            "reviewed_at": observed.isoformat(),
            "gain_seconds": round((options_cutoff - would).total_seconds(), 3),
        }
        chosen = options_cutoff
        if self.mode == SESSION_BINDING_ON:
            if not residents_live:
                evidence["applied"] = "NO_RESIDENTS_NOT_LIVE"
            elif would >= options_cutoff:
                evidence["applied"] = "NO_NOT_EARLIER"
            elif would < now + FIRST_WINDOW_MINIMUM_MARGIN:
                evidence["applied"] = "NO_TOO_CLOSE"
            else:
                chosen = would
                evidence["applied"] = "YES"
            evidence["chosen_cutoff"] = chosen.isoformat()
        _LOGGER.warning(
            "%s mode=%s would_cutoff=%s cutoff=%s residents_live=%s registration_at=%s capture_started=%s "
            "reviewed_at=%s gain_seconds=%s applied=%s",
            FIRST_WINDOW_RECORD, self.mode, evidence["would_cutoff"], evidence["cutoff"],
            "true" if residents_live else "false", evidence["registration_at"], evidence["capture_started"],
            evidence["reviewed_at"], evidence["gain_seconds"], evidence.get("applied", "RECORD"),
        )
        return chosen, evidence


def start_session_binding_scheduler(mode: str):
    """None for OFF (nothing is passed to the cycle; it is r206 exactly), else the scheduler helper."""
    return None if mode == SESSION_BINDING_OFF else SessionBindingScheduler(mode)
