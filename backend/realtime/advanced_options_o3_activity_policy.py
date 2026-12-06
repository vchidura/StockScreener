"""G106 W2 (RB5b next step) and W5 (O3 policy review), r204 (Dec 2 2026): O1 / O3 on the REST activity rows and the
W1 REST cutoff marks, and the O3 entry-DTE question. W2 ON is accepted in r209; W5 remains RECORD only. Work items W2 / W5 of
rollout/options-work-items-20261201/WORK_ITEMS.md; policy `options/policies/o3_activity_policy_v1.json`.

Why
- RB5b's shadow (`advanced_options_o1_o3_activity_shadow`, live RECORD since Nov 25) counts gains for BOUND contracts
  only: Dec 1, 23,646 O1 events, gained 0 / lost 0, while 55 % of the activity rows are not bound. A contract outside
  the bound set had no cutoff mark; W1 (`options_rest_cutoff_mark`) now gives it one from the window's pinned X5 quote.
- O3 never selects. O3_GEOMETRY Dec 1 (77 windows): `dte_outside_policy` 24,332 (316 of the 600 watched contracts each
  window: 18 at 0 DTE, 128 at 1-6, 170 at 31-45), `no_activity_source` 7,725 (O3's activity source is an O1 flow
  event of the last 10 minutes on a leg), leg activity below policy 167, refill confirmed 0.

What it measures
1. W2 (`REALTIME_V3_O1_O3_REST_ACTIVITY`): (a) O3's activity source from the RB4 activity rows: a watched leg with no
   O1 event source takes an O1 `ActivitySource` built from its activity row (newest REST trade, chain day volume of
   state SNAPSHOT, the reference state's DATED prior-session open interest), and the DQ5 geometry walk runs at O3's
   7-30 DTE with O1 + REST sources through every O3 producer check (`POLICY_O1_REST`). (b) After the window's X5 pin,
   RB5b's non-bound O1 rows that pass O1's rule and RB5b's non-bound O3 pairs are counted gained when W1 gives their
   non-bound legs a REST cutoff mark (and the O3 pair prices with it); the would-select O3 candidates' legs are
   labelled with their cutoff mark (stream <= 1 s, REST <= 5 s, none). One `O1_O3_REST_ACTIVITY_RECORD` line per window.
2. W5 (`REALTIME_V3_O3_DTE_REVIEW`): the same walk on the watched contracts of the other DTE bands (0, 1-6, 31-45),
   with O1 sources and with O1 + REST sources. A pair whose only failure is O3's own entry-DTE check counts as
   would-select for that band; every other check still decides. One `O3_DTE_REVIEW_RECORD` line per window (all
   variants that ran, the DTE histogram of the watched set).
Under RECORD nothing here changes a lane, stored row, evidence row, identity, package or alert: the walks run after
today's pass. Under W2 ON, O3 applies its REST sources and O1 applies only eligible newer rows from the pinned selection;
that selection and those row identities join O1's native input identity.

Switches (Options window role; both OFF by default; an invalid value or ON stops the service at start):
| REALTIME_V3_O1_O3_REST_ACTIVITY OFF | nothing (no read, no line) |
|                                 RECORD | 1 (a) + (b); needs REALTIME_V3_O1_O3_ACTIVITY_SHADOW and REALTIME_V3_OS_ACTIVITY_INPUT not OFF |
| REALTIME_V3_O3_DTE_REVIEW       OFF | nothing |
|                                 RECORD | 2 |
The ON path of W2 is the shadow's own ON (`REALTIME_V3_O1_O3_ACTIVITY_SHADOW=ON`): the producer pins RB5's selection
and its records take O1 + REST sources at O3's 7-30 DTE. r209 accepts that paired ON configuration and wires the
shadow's non-bound promotion legs into X5.
"""
from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence
from uuid import NAMESPACE_URL, uuid5

from .contracts import canonical_sha256

REST_SETTING = "REALTIME_V3_O1_O3_REST_ACTIVITY"
REVIEW_SETTING = "REALTIME_V3_O3_DTE_REVIEW"
SETTING_EVENT = "O3_ACTIVITY_POLICY_SETTING"
REST_EVENT = "O1_O3_REST_ACTIVITY_RECORD"
REVIEW_EVENT = "O3_DTE_REVIEW_RECORD"
VERSION = "o3-activity-policy-record-v1"
POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "o3_activity_policy_v1.json"
LINE_BYTE_LIMIT = 15_000
SAVEPOINT_NAME = "o3_activity_policy"
DTE_REASON = "entry DTE is outside policy"
SOURCE_O1, SOURCE_O1_REST = "O1", "O1_REST"
SWITCH_REST, SWITCH_REVIEW = "REST", "REVIEW"
KIND_STORED, KIND_UNPINNED = "STORED", "PRODUCER_UNPINNED"
MARK_STREAM, MARK_REST, MARK_NONE = "STREAM_CUTOFF", "REST_CUTOFF", "NONE"
SCREEN_NOT_DETECTED = "PARTICIPATION_NOT_DETECTED"  # a variant's screen: the direction cannot be confirmed (O1's rule)
_FREEZE_MARGIN = timedelta(seconds=5)       # RB5's freeze margin (advanced_options_activity_input POLICY)
_MAXIMUM_BATCH_AGE = timedelta(seconds=900)  # RB5's maximum batch age

ON_NOT_BUILT = ("is RECORD only: the O1 / O3 decision path on REST activity is the ON mode of "
                "REALTIME_V3_O1_O3_ACTIVITY_SHADOW (built for O3, refused until W2 is accepted)")


# ---- the switches ------------------------------------------------------------------------------------------------------

class RecordMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def _mode(setting: str, environ: Mapping[str, str] | None, *, accept_on: bool) -> RecordMode:
    raw = (os.environ if environ is None else environ).get(setting)
    value = (raw or "").strip().upper() or RecordMode.OFF.value
    try:
        mode = RecordMode(value)
    except ValueError:
        raise ValueError(f"{setting} must be OFF, RECORD or ON, not {raw!r}") from None
    if mode is RecordMode.ON and not accept_on:
        raise ValueError(f"{setting} must be OFF or RECORD, not {raw!r}: {setting} {ON_NOT_BUILT}")
    return mode


def rest_activity_mode(environ: Mapping[str, str] | None = None) -> RecordMode:
    """`REALTIME_V3_O1_O3_REST_ACTIVITY` (W2); unset or blank is OFF."""
    return _mode(REST_SETTING, environ, accept_on=True)


def dte_review_mode(environ: Mapping[str, str] | None = None) -> RecordMode:
    """`REALTIME_V3_O3_DTE_REVIEW` (W5); unset or blank is OFF; ON and anything else raise."""
    return _mode(REVIEW_SETTING, environ, accept_on=False)


def _or_off(reader: Callable[[], RecordMode]) -> RecordMode:
    """A window's read: the service start already refused an invalid value, so a window never fails on it."""
    try:
        return reader()
    except Exception:  # noqa: BLE001
        return RecordMode.OFF


def rest_activity_on(environ: Mapping[str, str] | None = None) -> bool:
    return _or_off(lambda: rest_activity_mode(environ)) is not RecordMode.OFF


def rest_activity_applied(environ: Mapping[str, str] | None = None) -> bool:
    """True only for W2 ON; RECORD remains evidence-only."""
    return _or_off(lambda: rest_activity_mode(environ)) is RecordMode.ON


def dte_review_on(environ: Mapping[str, str] | None = None) -> bool:
    return _or_off(lambda: dte_review_mode(environ)) is RecordMode.RECORD


# ---- the policy --------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Variant:
    name: str
    minimum_dte: int
    maximum_dte: int
    sources: str
    switch: str
    # r206 (G106 W5 follow-up): RATIO = O1's x3 participation rule (every W2 / W5 variant); RELATIVE = the REST route's
    # relative-activity rule (`advanced_options_o3_relative_activity`, REALTIME_V3_O3_RELATIVE_ACTIVITY=RECORD only).
    activity: str = "RATIO"

    @property
    def band(self) -> tuple[int, int]:
        return self.minimum_dte, self.maximum_dte


@dataclass(frozen=True)
class ActivityPolicy:
    version: str
    sha256: str
    document: Mapping
    variants: tuple[Variant, ...]
    keep: int
    budget_ms: int
    listed: int
    maximum_trade_age_seconds: int
    dte_histogram: tuple[tuple[int, int], ...]


def policy_from_document(document: Mapping) -> ActivityPolicy:
    """Validate the policy file; a broken file stops the window service at start, never a window."""
    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("O3 activity policy: version is required")
    if document.get("applied") is not False or document.get("execution_permission") is not False:
        raise ValueError("O3 activity policy: applied and execution_permission must be false (RECORD only)")

    def whole(value, low, high, name):
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f"O3 activity policy: {name} must be a whole number in [{low}, {high}]")
        return value

    source = document.get("rest_source")
    if not isinstance(source, Mapping) or source.get("precedence") != "O1_EVENT_SOURCE_FIRST":
        raise ValueError("O3 activity policy: rest_source.precedence must be O1_EVENT_SOURCE_FIRST")
    age = whole(source.get("maximum_trade_age_seconds"), 1, 1800, "rest_source.maximum_trade_age_seconds")
    variants, names = [], set()
    for raw in document.get("variants") or ():
        if not isinstance(raw, Mapping):
            raise ValueError("O3 activity policy: a variant must be an object")
        name = str(raw.get("name") or "").strip()
        if not name or name in names:
            raise ValueError("O3 activity policy: variant names must be present and unique")
        names.add(name)
        low = whole(raw.get("minimum_dte"), 0, 3650, f"{name}.minimum_dte")
        high = whole(raw.get("maximum_dte"), low, 3650, f"{name}.maximum_dte")
        if raw.get("sources") not in (SOURCE_O1, SOURCE_O1_REST) or raw.get("switch") not in (SWITCH_REST,
                                                                                               SWITCH_REVIEW):
            raise ValueError(f"O3 activity policy: {name}: sources must be O1 / O1_REST, switch REST / REVIEW")
        if raw.get("switch") == SWITCH_REST and raw.get("sources") != SOURCE_O1_REST:
            raise ValueError(f"O3 activity policy: {name}: a REST variant reads O1 + REST sources")
        variants.append(Variant(name, low, high, str(raw["sources"]), str(raw["switch"])))
    if not variants:
        raise ValueError("O3 activity policy: at least one variant is required")
    bands = []
    for raw in document.get("dte_histogram") or ():
        if not isinstance(raw, (list, tuple)) or len(raw) != 2:
            raise ValueError("O3 activity policy: dte_histogram holds [low, high] pairs")
        low = whole(raw[0], 0, 3650, "dte_histogram low")
        bands.append((low, whole(raw[1], low, 3650, "dte_histogram high")))
    return ActivityPolicy(
        version=str(document["version"]), sha256=canonical_sha256(dict(document)), document=dict(document),
        variants=tuple(variants), keep=whole(document.get("keep_per_underlying"), 1, 10, "keep_per_underlying"),
        budget_ms=whole(document.get("budget_ms"), 1, 10_000, "budget_ms"),
        listed=whole(document.get("listed"), 0, 50, "listed"), maximum_trade_age_seconds=age,
        dte_histogram=tuple(bands))


_POLICY_CACHE: dict = {}


def load_policy(path: Path | str = POLICY_PATH) -> ActivityPolicy:
    key = str(Path(path).resolve())
    cached = _POLICY_CACHE.get(key)
    if cached is None:
        cached = _POLICY_CACHE[key] = policy_from_document(json.loads(Path(path).read_text(encoding="utf-8")))
    return cached


def prepare_o3_activity_policy(environ: Mapping[str, str] | None = None) -> tuple[RecordMode, RecordMode]:
    """The window service's start check (raises when a setting cannot run): both switches parse; RECORD loads the
    policy; W2 RECORD needs RB5b's shadow (its rows) and RB5's selection (the pin) not OFF."""
    environment = os.environ if environ is None else environ
    rest, review = rest_activity_mode(environment), dte_review_mode(environment)
    if rest is not RecordMode.OFF or review is RecordMode.RECORD:
        load_policy()
    if rest is not RecordMode.OFF:
        from .advanced_options_activity_input import OS_ACTIVITY_INPUT_SETTING, OSActivityInputMode, \
            os_activity_input_mode
        from .advanced_options_o1_o3_activity_shadow import SETTING as SHADOW_SETTING

        shadow = (environment.get(SHADOW_SETTING) or "").strip().upper()
        required_shadow = "ON" if rest is RecordMode.ON else "RECORD"
        if shadow != required_shadow:
            raise ValueError(
                f"{REST_SETTING}={rest.value} needs {SHADOW_SETTING}={required_shadow} "
                "(the window's activity rows)"
            )
        if os_activity_input_mode(environment) is OSActivityInputMode.OFF:
            raise ValueError(
                f"{REST_SETTING}={rest.value} needs {OS_ACTIVITY_INPUT_SETTING} not OFF (the stored selection)"
            )
        if rest is RecordMode.ON:
            from .options_rest_cutoff_quotes import (
                SETTING as X5_SETTING,
                RestCutoffQuotesMode,
                rest_cutoff_quotes_mode,
            )

            if rest_cutoff_quotes_mode(environment) is not RestCutoffQuotesMode.RECORD:
                raise ValueError(f"{REST_SETTING}=ON needs {X5_SETTING}=RECORD (the pinned cutoff quotes)")
    return rest, review


def _dumps(document) -> str:
    return json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))


def _emit(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {_dumps(document)}", file=sys.stderr, flush=True)


def log_o3_activity_policy_setting(rest: RecordMode, review: RecordMode, emit: Callable = _emit) -> None:
    if rest is RecordMode.OFF and review is RecordMode.OFF:
        return
    try:
        policy = load_policy()
        emit(SETTING_EVENT, {"rest_activity": rest.value, "dte_review": review.value, "settings": [
            REST_SETTING, REVIEW_SETTING], "version": VERSION, "applied": rest is RecordMode.ON,
            "policy": policy.version,
            "policy_sha256": policy.sha256, "variants": [variant.name for variant in policy.variants]})
    except Exception:  # noqa: BLE001 - a setting line never stops the service (the start check already ran)
        pass


def active_variants(policy: ActivityPolicy, *, rest: bool, review: bool) -> tuple[Variant, ...]:
    return tuple(variant for variant in policy.variants
                 if (variant.switch == SWITCH_REST and rest) or (variant.switch == SWITCH_REVIEW and review))


# ---- REST activity sources (pure) ------------------------------------------------------------------------------------

def reference_open_interest(plan) -> dict[int, object]:
    """contract id -> the window's reference-state open interest row with a value (the dated prior OI)."""
    out = {}
    for row in tuple(getattr(getattr(plan, "reference_state", None), "open_interest", ()) or ()):
        if getattr(row, "open_interest", None) is not None:
            out[int(row.contract_id)] = row
    return out


def _usable_source(source, cutoff: datetime) -> bool:
    """evaluate's own trigger rule: open interest, a day volume, at or before the cutoff."""
    return bool(source.open_interest) and source.day_volume is not None and source.market_time <= cutoff


def rest_activity_sources(rows: Mapping[str, Mapping], *, contracts: Sequence, o1_sources: Sequence,
                          reference_oi: Mapping[int, object], securities: Mapping[str, object], session_date: date,
                          cutoff: datetime, matrix_id, manifest_sha256: str | None, policy: ActivityPolicy,
                          ) -> tuple[tuple, dict]:
    """O1 `ActivitySource`s from the activity rows for watched contracts without an O1 event source, and the counts
    (`built`, `detected` by O1's participation rule, why rows were left out). Never raises on data."""
    from options.calendar import OptionExchangeCalendar
    from options.dual_origin import ActivitySource, detect_option_participation

    from .advanced_options_activity_input import POLICY_SHA256 as RB5_POLICY_SHA256

    calendar = OptionExchangeCalendar()
    with_o1 = {int(source.contract_id) for source in o1_sources if _usable_source(source, cutoff)}
    reasons: Counter = Counter()
    built, detected = [], 0
    batch = uuid5(NAMESPACE_URL, f"stockscreener:o3-rest-activity-selection:{manifest_sha256}")
    for contract in contracts:
        row = rows.get(contract.contract_ticker)
        if row is None:
            reasons["NO_ACTIVITY_ROW"] += 1
            continue
        if int(contract.contract_id) in with_o1:
            reasons["O1_EVENT_SOURCE"] += 1
            continue
        latest = row.get("latest_trade_at")
        if latest is None:
            reasons["NO_TRADE"] += 1
            continue
        if latest > cutoff:
            reasons["TRADE_AFTER_CUTOFF"] += 1
            continue
        if (cutoff - latest).total_seconds() > policy.maximum_trade_age_seconds:
            reasons["TRADE_OLDER_THAN_POLICY"] += 1
            continue
        if row.get("day_volume_state") != "SNAPSHOT" or row.get("day_volume") is None:
            reasons["DAY_VOLUME_UNKNOWN"] += 1
            continue
        reference = reference_oi.get(int(contract.contract_id))
        settlement = getattr(reference, "settlement_session", None)
        if reference is None or settlement is None or not getattr(reference, "open_interest", None):
            reasons["DATED_OPEN_INTEREST_UNAVAILABLE"] += 1
            continue
        security = securities.get(contract.underlying)
        if security is None:
            reasons["SECURITY_UNAVAILABLE"] += 1
            continue
        observed = max(latest, row.get("day_volume_observed_at") or latest)
        if observed > cutoff:
            reasons["OBSERVED_AFTER_CUTOFF"] += 1
            continue
        known = getattr(reference, "observed_at", None) or getattr(reference, "known_at", None) or observed
        identity = {"contract_ticker": contract.contract_ticker, "batch_sequence": row.get("batch_sequence"),
                    "latest_trade_at": latest, "day_volume": int(row["day_volume"]),
                    "day_volume_state": row.get("day_volume_state"), "selection_sha256": manifest_sha256}
        try:
            source = ActivitySource(
                security_id=security.security_id, underlyer=contract.underlying, contract_id=int(contract.contract_id),
                contract_ticker=contract.contract_ticker,
                contract_type="CALL" if contract.call_put == "C" else "PUT", expiration_date=contract.expiration,
                expiration_cutoff=calendar.session_close(contract.expiration),
                snapshot_id=uuid5(NAMESPACE_URL, f"stockscreener:o3-rest-activity:{manifest_sha256}:"
                                                 f"{contract.contract_ticker}"),
                snapshot_payload_sha256=canonical_sha256(identity), batch_id=batch, matrix_id=matrix_id,
                configuration_sha256=RB5_POLICY_SHA256, market_policy_sha256=policy.sha256,
                volume_session=session_date, day_volume=int(row["day_volume"]),
                open_interest=int(reference.open_interest), oi_settlement_session=settlement,
                oi_observed_at=min(known, observed), market_time=latest, observed_at=observed, recorded_at=observed,
                received_at=observed,
            )
            # The lane's own participation rule must accept the source's clock (an exchange slot of the session);
            # a source it would refuse is left out here, never raised later inside a walk.
            finding = detect_option_participation(source, market_cutoff=cutoff, decision_at=cutoff)
        except (ValueError, TypeError, ArithmeticError) as error:
            reasons[f"SOURCE_INVALID:{type(error).__name__}"] += 1
            continue
        detected += int(finding.disposition == "DETECTED")
        built.append(source)
    return tuple(built), {"built": len(built), "detected": detected, "o1_event_sources": len(with_o1),
                          "left_out": dict(sorted(reasons.items()))}


# ---- the producer's read of the activity rows ------------------------------------------------------------------------

_UNPINNED_SQL = (
    "SELECT coalesce(array_agg(batch_id::text ORDER BY batch_sequence),ARRAY[]::text[]) AS batch_ids,"
    "max(batch_sequence) AS newest_sequence,(array_agg(fetch_to ORDER BY batch_sequence DESC))[1] AS newest_fetch_to "
    "FROM rt.option_rest_trade_batches WHERE session_date=%s AND committed_at<=%s"
)


@dataclass
class ProducerActivity:
    status: str = "NOT_READ"
    kind: str | None = None
    rows: dict = field(default_factory=dict)
    manifest: dict = field(default_factory=dict)
    error: str | None = None
    ms: float = 0.0

    @property
    def usable(self) -> bool:
        return self.status == "OK"

    def brief(self) -> dict:
        return {"status": self.status, "kind": self.kind, "rows": len(self.rows), "error": self.error,
                "batches": self.manifest.get("batches"), "sha256": self.manifest.get("sha256"), "ms": self.ms}


def read_producer_activity_cursor(cursor, *, session_date, cutoff: datetime, underlyings, cohort_id,
                                  stored_only: bool = False) -> ProducerActivity:
    """The window's activity rows for the O3 producer, which runs before RB5 stores the window's selection: RB5's
    stored selection when it exists (a retry, another process), else (RECORD only) the same rule unpinned. Both in
    a savepoint under RB5's statement timeout. Never raises."""
    from . import advanced_options_activity_input as rb5

    started = time.perf_counter()
    stored = rb5.read_activity_cursor(cursor, session_date=session_date, cutoff=cutoff, underlyings=underlyings,
                                      cohort_id=cohort_id)
    if stored.status != "NOT_PINNED" or stored_only:
        return ProducerActivity(stored.status, KIND_STORED, dict(stored.rows), dict(stored.manifest), stored.error,
                                round((time.perf_counter() - started) * 1000, 1))
    out = ProducerActivity(kind=KIND_UNPINNED)
    freeze = cutoff - _FREEZE_MARGIN
    try:
        cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}_read")
    except Exception as error:  # noqa: BLE001
        out.status, out.error = f"READ_FAILED:{type(error).__name__}", str(error)[:160]
        return out
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{rb5.READ_TIMEOUT_MS}ms",))
        cursor.fetchone()
        cursor.execute(_UNPINNED_SQL, (session_date, freeze))
        head = cursor.fetchone()
        ids = [str(value) for value in ((head["batch_ids"] if isinstance(head, Mapping) else head[0]) or ())]
        newest = head["newest_sequence"] if isinstance(head, Mapping) else head[1]
        fetched_to = head["newest_fetch_to"] if isinstance(head, Mapping) else head[2]
        fetched = []
        if ids and fetched_to is not None and cutoff - fetched_to <= _MAXIMUM_BATCH_AGE:
            cursor.execute(rb5._ROWS_SQL, (session_date, ids, sorted(underlyings)))
            fetched = cursor.fetchall()
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}_read")
    except Exception as error:  # noqa: BLE001
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}_read")
            cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}_read")
        except Exception:  # noqa: BLE001
            pass
        out.status = f"READ_FAILED:{type(error).__name__}"
        out.error = str(error).splitlines()[0][:160] if str(error) else None
        out.ms = round((time.perf_counter() - started) * 1000, 1)
        return out
    # The same hash RB5 puts on its stored selection, so the window's line can say whether they match.
    out.manifest = {"batches": len(ids), "newest_sequence": newest,
                    "newest_fetch_to": None if fetched_to is None else fetched_to.isoformat(),
                    "freeze_at": freeze.isoformat(), "pinned": False,
                    "sha256": canonical_sha256({"session_date": session_date, "batch_ids": ids})}
    if not ids:
        out.status = "NO_BATCH"
    elif fetched_to is None or cutoff - fetched_to > _MAXIMUM_BATCH_AGE:
        out.status = "STALE"
    else:
        out.status = "OK"
    for raw in fetched:
        values = dict(raw) if isinstance(raw, Mapping) else dict(zip(rb5._ROW_COLUMNS, raw))
        out.rows[str(values["contract_ticker"])] = values
    out.ms = round((time.perf_counter() - started) * 1000, 1)
    return out


# ---- what the O3 producer is asked to do ------------------------------------------------------------------------------

@dataclass(frozen=True)
class ActivityPlan:
    """The producer's work for one window: the active variants, whether the shadow is ON (the pass itself takes
    O1 + REST sources), and which lines are wanted."""

    policy: ActivityPolicy
    variants: tuple[Variant, ...] = ()
    on: bool = False
    rest_line: bool = False
    review_line: bool = False
    # r206: the relative-activity policy when REALTIME_V3_O3_RELATIVE_ACTIVITY=RECORD (its own walk and line), else None.
    relative: object | None = None

    @property
    def reads(self) -> bool:
        return self.on or any(variant.sources == SOURCE_O1_REST for variant in self.variants) or any(
            variant.sources == SOURCE_O1_REST for variant in getattr(self.relative, "variants", ()))


@dataclass(frozen=True)
class ReviewRequest:
    """What `assemble_o3_inputs` needs for the variants (the read and the sources come from the cursor side)."""

    variants: tuple[Variant, ...]
    policy: ActivityPolicy
    rest_sources: tuple = ()
    activity: Mapping = field(default_factory=dict)
    rest_state: Mapping = field(default_factory=dict)
    guard: Callable | None = None
    # The O1 event sources alone, when the pass itself judged with more (the shadow ON); None = the pass's sources.
    o1_sources: tuple | None = None
    # r206: the window's relative-activity inputs (`advanced_options_o3_relative_activity.RelativeInputs`), None = OFF.
    relative: object | None = None


def activity_plan(environ: Mapping[str, str] | None = None) -> ActivityPlan | None:
    """The producer's read of the three switches (W2, W5, the shadow's ON). None when there is nothing to do (both
    RECORD switches OFF and the shadow not ON): the producer is then exactly as before. Never raises."""
    try:  # r206: None unless REALTIME_V3_O3_RELATIVE_ACTIVITY=RECORD; its failure never touches W2 / W5
        from .advanced_options_o3_relative_activity import relative_plan

        relative = relative_plan(environ)
    except Exception:  # noqa: BLE001
        relative = None
    try:
        from .advanced_options_o1_o3_activity_shadow import o1_o3_activity_shadow_on

        rest, review = rest_activity_on(environ), dte_review_on(environ)
        on = o1_o3_activity_shadow_on(environ)
        if not (rest or review or on or relative is not None):
            return None
        policy = load_policy()
        if relative is None:
            return ActivityPlan(policy=policy, variants=active_variants(policy, rest=rest, review=review), on=on,
                                rest_line=rest, review_line=review)
        return ActivityPlan(policy=policy, variants=active_variants(policy, rest=rest, review=review), on=on,
                            rest_line=rest, review_line=review, relative=relative)
    except Exception:  # noqa: BLE001 - a broken policy was refused at start; a window never fails on it
        return None


# ---- the walks (pure; the producer's own screen and evaluate) --------------------------------------------------------

@dataclass(frozen=True)
class WouldSelect:
    """A walk outcome outside O3's 7-30 entry DTE whose only failure is O3's own DTE check."""

    reasons: tuple[str, ...]


def only_dte(outcome) -> bool:
    return isinstance(outcome, tuple) and bool(outcome) and all(DTE_REASON in str(reason) for reason in outcome)


def is_rest_source(source) -> bool:
    """A source built here from an activity row (its configuration is RB5's policy; an O1 event's is its flow's)."""
    from .advanced_options_activity_input import POLICY_SHA256 as RB5_POLICY_SHA256

    return getattr(source, "configuration_sha256", None) == RB5_POLICY_SHA256


def prefer_o1(triggers: Sequence) -> list:
    """O1 precedence per pair: when any leg of a vertical has an O1 event source, the REST sources of the pair are
    not considered (a REST source on the other leg can never displace the O1 source today's pass judges with).
    Without a REST source the list is returned unchanged."""
    triggers = list(triggers)
    o1 = [source for source in triggers if not is_rest_source(source)]
    return o1 if o1 and len(o1) != len(triggers) else triggers


def sources_by_contract(sources: Iterable) -> dict[int, list]:
    out: dict[int, list] = {}
    for source in sources:
        out.setdefault(int(source.contract_id), []).append(source)
    return out


def pick_source(vertical, sources: Mapping[int, list], cutoff: datetime):
    """The leg source the producer's evaluate would pick (highest day volume / OI, then time, then lower id)."""
    triggers = prefer_o1([source for leg in (vertical.short, vertical.long) for source in sources.get(leg.contract_id, ())
                          if _usable_source(source, cutoff)])
    if not triggers:
        return None
    return max(triggers, key=lambda row: (Decimal(row.day_volume) / Decimal(row.open_interest), row.market_time,
                                          -int(row.contract_id)))


@dataclass
class VariantResult:
    variant: Variant
    status: str
    walk: object = None
    seconds: float = 0.0
    sources: Mapping[int, list] = field(default_factory=dict)
    rest_ids: frozenset = frozenset()
    outcomes: dict = field(default_factory=dict)  # identity -> outcome of this walk


def participation_detected(source, *, cutoff: datetime, decision_at: datetime) -> bool:
    """O1's participation rule on the source the walk would judge with. The producer's direction decision
    (`assess_options_credit_canonical_trend`) can only be CONFIRMED when this is DETECTED, so a source it does not
    detect is screened out here, before the stock evidence is loaded - the same outcome, without the bars."""
    from options.dual_origin import detect_option_participation

    try:
        return detect_option_participation(source, market_cutoff=cutoff,
                                           decision_at=decision_at).disposition == "DETECTED"
    except (ValueError, TypeError, ArithmeticError):
        return True  # let the producer's own screen decide (and say why)


def run_variants(variants: Sequence[Variant], *, contracts, quotes, spots: Mapping[str, Decimal], session_date: date,
                 cutoff: datetime, input_policy, o1_sources: Sequence, rest_sources: Sequence,
                 screen: Callable, evaluate: Callable, seed: Mapping[str, object], today: Mapping[str, Sequence[str]],
                 policy: ActivityPolicy, decision_at: datetime | None = None,
                 clock: Callable[[], float] = time.monotonic, relative=None) -> list[VariantResult]:
    """Each variant's DQ5 geometry walk (`geometry_walk`) on its DTE band with its sources, through the producer's own
    `screen(vertical, sources)` and `evaluate(vertical, sources)`, until `keep` pass per underlying. One cumulative
    budget for all variants; outcomes are shared between variants of the same sources (O1-only outcomes start from
    today's pass, `seed`). A source O1's participation rule does not detect is screened out first (the producer's
    direction decision cannot confirm it). Never raises: a failing variant is its status.

    r206: a variant of activity kind RELATIVE (only with `relative`, a `RelativeJudge`) screens with the relative
    verdict instead and calls `screen(vertical, sources, decide=relative.decide)` / `evaluate(vertical, sources,
    decide=relative.decide)`, with outcomes of its own (never shared with a RATIO variant's)."""
    from .advanced_options_o3_geometry import O3GeometryPolicy, geometry_walk

    decision_at = decision_at or cutoff
    detected: dict[int, bool] = {}

    maps = {SOURCE_O1: sources_by_contract(o1_sources),
            SOURCE_O1_REST: sources_by_contract((*o1_sources, *rest_sources))}
    rest_ids = frozenset(int(source.contract_id) for source in rest_sources)
    caches: dict = {SOURCE_O1: dict(seed), SOURCE_O1_REST: {}}
    spent = 0.0
    results = []
    in_policy = (input_policy.minimum_entry_dte, input_policy.maximum_entry_dte)
    for variant in variants:
        remaining_ms = int(policy.budget_ms - spent * 1000)
        if remaining_ms <= 0:
            results.append(VariantResult(variant, "BUDGET_SPENT_BEFORE_START"))
            continue
        kind_relative = variant.activity == "RELATIVE"
        if kind_relative and relative is None:
            results.append(VariantResult(variant, "RELATIVE_INPUTS_UNAVAILABLE"))
            continue
        sources = maps[variant.sources]
        cache = caches.setdefault((variant.sources, variant.activity), {}) if kind_relative else caches[variant.sources]
        outcomes: dict = {}

        def judged(vertical, sources=sources, cache=cache, outcomes=outcomes, band=variant.band,
                   kind_relative=kind_relative):
            outcome = cache.get(vertical.identity_sha256)
            if outcome is None:
                try:
                    outcome = (evaluate(vertical, sources, decide=relative.decide) if kind_relative
                               else evaluate(vertical, sources))
                except Exception as error:  # noqa: BLE001 - one vertical's failure is its reason
                    outcome = (f"O3_REVIEW_EVALUATE_FAILED:{type(error).__name__}",)
                cache[vertical.identity_sha256] = outcome
            if band != in_policy and only_dte(outcome):
                outcome = WouldSelect(tuple(outcome))
            outcomes[vertical.identity_sha256] = outcome
            return outcome

        def screened(vertical, sources=sources, kind_relative=kind_relative):
            try:
                source = pick_source(vertical, sources, cutoff)
                if kind_relative:
                    if source is not None and not relative.detected(source, cutoff=cutoff):
                        return SCREEN_NOT_DETECTED, None  # the relative verdict (or O1's other checks) said no
                    return screen(vertical, sources, decide=relative.decide)
                if source is not None:
                    if id(source) not in detected:
                        detected[id(source)] = participation_detected(source, cutoff=cutoff, decision_at=decision_at)
                    if not detected[id(source)]:
                        # The producer's screen would say DIRECTION_NOT_CONFIRMED; this names why (ratio, dated OI).
                        return SCREEN_NOT_DETECTED, None
                return screen(vertical, sources)
            except Exception as error:  # noqa: BLE001
                return f"SCREEN_FAILED:{type(error).__name__}", None

        started = clock()
        try:
            walk = geometry_walk(
                contracts=contracts, quotes=quotes, spots=spots, session_date=session_date, cutoff=cutoff,
                input_policy=replace(input_policy, minimum_entry_dte=variant.minimum_dte,
                                     maximum_entry_dte=variant.maximum_dte),
                activity_contract_ids=frozenset(contract_id for contract_id, rows in sources.items()
                                                if any(_usable_source(row, cutoff) for row in rows)),
                old_lists={}, screen=screened, evaluate=judged, known={}, today=today,
                policy=O3GeometryPolicy(keep_confirmed_per_underlying=policy.keep, budget_ms=max(1, remaining_ms)),
                clock=clock)
            status = "BUDGET_HIT" if walk.budget_hit else "OK"
        except Exception as error:  # noqa: BLE001
            walk, status = None, f"FAILED:{type(error).__name__}"
        seconds = clock() - started
        spent += seconds
        results.append(VariantResult(variant, status, walk, seconds, sources,
                                     rest_ids if variant.sources == SOURCE_O1_REST else frozenset(), outcomes))
    return results


def _brief(vertical, session_date: date) -> dict:
    return {"underlying": vertical.underlying,
            "legs": f"{vertical.short.call_put} {vertical.short.strike}/{vertical.long.strike} "
                    f"{vertical.expiration.isoformat()}",
            "dte": (vertical.expiration - session_date).days, "credit": str(vertical.net_credit),
            "cw": str(vertical.credit_to_width.quantize(Decimal("0.0001"))), "id": str(vertical.identity_sha256)[:16]}


def variant_document(result: VariantResult, *, session_date: date, cutoff: datetime) -> tuple[dict, list[dict]]:
    """(the variant's counts, its would-select items with their legs). Pure."""
    variant = result.variant
    document = {"name": variant.name, "dte": list(variant.band), "sources": variant.sources,
                "status": result.status, "seconds": round(result.seconds, 3)}
    walk = result.walk
    if walk is None:
        return document, []
    stages, screen, failed = Counter(), Counter(), Counter()
    totals = Counter()
    items = []
    for entry in walk.underlyings:
        stages.update(entry.stages)
        screen.update(entry.screen)
        totals.update(candidates=entry.candidates, tried=entry.tried, evaluated=entry.evaluated,
                      unwalked=entry.unwalked)
        for _row, outcome in entry.failed:
            failed.update(outcome)
        for ranked, _flags in entry.passed:
            outcome = result.outcomes.get(ranked.identity_sha256)
            out_of_band = isinstance(outcome, WouldSelect)
            source = pick_source(ranked, result.sources, cutoff)
            kind = None if source is None else ("REST" if is_rest_source(source) else "O1")
            totals["would_select"] += 1
            totals["out_of_band" if out_of_band else "in_policy"] += 1
            totals[f"source_{kind or 'NONE'}"] += 1
            items.append({**_brief(ranked, session_date), "variant": variant.name,
                          "kind": "OUT_OF_BAND_DTE" if out_of_band else "RECORD", "source": kind,
                          "activity": None if source is None else source.contract_ticker,
                          "ratio": None if source is None or not source.open_interest else round(
                              float(Decimal(source.day_volume) / Decimal(source.open_interest)), 3),
                          "short": ranked.short.contract_ticker, "long": ranked.long.contract_ticker,
                          "short_instrument": ranked.short.instrument_id, "long_instrument": ranked.long.instrument_id})
    document.update(
        stages=dict(sorted(stages.items())), screen=dict(sorted(screen.items())),
        totals=dict(sorted(totals.items())), budget_hit=bool(walk.budget_hit),
        underlyings_selecting=len({item["underlying"] for item in items}),
        failed_reasons=dict(Counter(dict(failed)).most_common(12)),
    )
    return document, items


def dte_histogram(contracts: Iterable, session_date: date, bands: Sequence[tuple[int, int]]) -> dict:
    out: dict[str, Counter] = {"C": Counter(), "P": Counter()}
    for row in contracts:
        dte = (row.expiration - session_date).days
        label = next((f"{low}-{high}" for low, high in bands if low <= dte <= high), "other")
        out.setdefault(row.call_put, Counter())[label] += 1
    return {side: dict(sorted(counts.items())) for side, counts in sorted(out.items())}


def run_review(variants: Sequence[Variant], *, contracts, quotes, spots, session_date: date, cutoff: datetime,
               input_policy, o1_sources, rest_sources, rest_state: Mapping, activity: Mapping, screen: Callable,
               evaluate: Callable, seed: Mapping, today: Mapping, policy: ActivityPolicy, guard: Callable | None = None,
               decision_at: datetime | None = None, clock: Callable[[], float] = time.monotonic) -> dict:
    """The producer's hook (inside `guard()`, the caller's savepoint): every active variant, one document with the
    variants' counts and the would-select items (legs kept for the W1 mark label). Never raises."""
    from contextlib import nullcontext

    started = clock()
    document = {"contract": VERSION, "status": "RECORDED", "applied": False, "execution_permission": False,
                "policy": policy.version, "policy_sha256": policy.sha256, "session": str(session_date),
                "cutoff": cutoff.isoformat(), "budget_ms": policy.budget_ms, "activity": dict(activity),
                "rest_sources": dict(rest_state),
                "watched_dte": dte_histogram(contracts, session_date, policy.dte_histogram)}
    try:
        with (guard or nullcontext)():
            results = run_variants(variants, contracts=contracts, quotes=quotes, spots=spots,
                                   session_date=session_date, cutoff=cutoff, input_policy=input_policy,
                                   o1_sources=o1_sources, rest_sources=rest_sources, screen=screen,
                                   evaluate=evaluate, seed=seed, today=today, policy=policy,
                                   decision_at=decision_at, clock=clock)
        variants_out, items = [], []
        for result in results:
            summary, found = variant_document(result, session_date=session_date, cutoff=cutoff)
            variants_out.append(summary)
            items.extend(found)
        document.update(variants=variants_out, items=items, would_select=len(items))
    except Exception as error:  # noqa: BLE001 - RECORD never fails the producer
        document.update(status="RECORD_FAILED", reason=f"{type(error).__name__}: {error}"[:200])
    document["seconds"] = round(clock() - started, 3)
    return document


def failed_review_document(reason: str, *, policy: ActivityPolicy | None, cutoff: datetime | None) -> dict:
    return {"contract": VERSION, "status": "RECORD_FAILED", "applied": False, "reason": str(reason)[:200],
            "policy": None if policy is None else policy.version,
            "policy_sha256": None if policy is None else policy.sha256,
            "cutoff": None if cutoff is None else cutoff.isoformat()}


# ---- for W1's feed (not wired: W1 owns X5's feed) ----------------------------------------------------------------------

def activity_promotion_requests(cohort_id, cutoff: datetime) -> tuple[tuple, dict]:
    """RB5b's non-bound contracts of this window as X5 promotion requests, the way X5 reads RB5's
    (`rb5_promotion_requests`): the O1 rows that pass O1's rule (one leg each, ranked by ratio) and the legs outside
    the bound set of the O3 pairs that pass the leg gate, as RB5b's first native assembly listed them (at most 10
    each). W1 would add them as a feed source after O1_PACKAGE_LEG; that is a change to W1's policy (feed.priority)
    and is not made here. Source name: ACTIVITY_PROMOTION. Never raises."""
    try:
        from . import advanced_options_o1_o3_activity_shadow as rb5b
        from .options_rest_cutoff_quotes import PromotionRequest

        state = rb5b._STATE
        key, document = state.get("key"), state.get("document")
        if not key or str(key[0]) != str(cohort_id) or key[1] != cutoff.isoformat() or not isinstance(document,
                                                                                                        Mapping):
            return (), {"status": "NO_RB5B_DOCUMENT"}
        requests = []
        for entry in (document.get("o1") or {}).get("needs_stream_promotion") or ():
            ticker = str(entry.get("contract") or "").strip().upper()
            if ticker:
                requests.append(PromotionRequest("ACTIVITY_PROMOTION", f"O1:{ticker}", (ticker,), 1,
                                                 None if entry.get("ratio") is None else float(entry["ratio"])))
        for entry in (document.get("o3") or {}).get("needs_stream_promotion") or ():
            legs = tuple(str(leg).strip().upper() for leg in entry.get("not_bound") or () if leg)
            if legs:
                requests.append(PromotionRequest("ACTIVITY_PROMOTION", f"O3:{entry.get('short')}:{entry.get('long')}",
                                                 legs, 1))
        return tuple(requests), {"status": str(document.get("status")), "requests": len(requests)}
    except Exception as error:  # noqa: BLE001
        return (), {"status": f"FAILED:{type(error).__name__}"}


# ---- lines -----------------------------------------------------------------------------------------------------------

def _public_items(items: Sequence[Mapping], listed: int) -> list[dict]:
    hidden = ("short_instrument", "long_instrument")
    return [{key: value for key, value in item.items() if key not in hidden} for item in items[:listed]]


def render_line(event: str, document: Mapping, limit: int = LINE_BYTE_LIMIT) -> str:
    """`EVENT {json}` under `limit` bytes: the item lists go first, then the variants' failed reasons."""
    def fits(value):
        return len(event) + 1 + len(_dumps(value).encode("utf-8")) <= limit

    if fits(document):
        return f"{event} {_dumps(document)}"
    trimmed = json.loads(_dumps(document))
    trimmed["truncated"] = True
    for key in ("items", "o1_items", "o3_items"):
        if isinstance(trimmed.get(key), list):
            trimmed[key] = trimmed[key][:3]
    if not fits(trimmed):
        for variant in trimmed.get("variants") or ():
            variant.pop("failed_reasons", None)
        for key in ("items", "o1_items", "o3_items"):
            trimmed.pop(key, None)
    return f"{event} {_dumps(trimmed)}"


def emit_review_line(document: Mapping | None, *, listed: int, emit: Callable | None = None) -> None:
    """`O3_DTE_REVIEW_RECORD` (the producer's line). Never raises."""
    if document is None:
        return
    try:
        public = dict(document)
        if isinstance(public.get("items"), list):
            public["items"] = _public_items(public["items"], listed)
        if emit is not None:
            emit(REVIEW_EVENT, public)
        else:
            print(render_line(REVIEW_EVENT, public), file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001
        pass


# ---- the window: the producer's document, the pin, the record ----------------------------------------------------------

# key = (cohort id, cutoff): `producer` = the producer's review document; `pin` = the window's W1 REST marks
# (RestMarks) once X5's pin was read usable; `shadow` = what RB5b's assembly kept (rows, bound set, marked set, the O3
# producer inputs, its manifest).
_WINDOW: dict = {"key": None, "producer": None, "pin": None, "pin_status": None, "pin_reads": 0, "shadow": None}


def _key(cohort_id, cutoff: datetime) -> tuple:
    return str(cohort_id), cutoff.isoformat()


def _window(cohort_id, cutoff: datetime) -> dict:
    key = _key(cohort_id, cutoff)
    if _WINDOW["key"] != key:
        _WINDOW.update(key=key, producer=None, pin=None, pin_status=None, pin_reads=0, shadow=None)
    return _WINDOW


def note_producer(cohort_id, cutoff: datetime, document: Mapping | None) -> None:
    """The O3 producer's review document for the window's REST line (memory only). Never raises."""
    try:
        _window(cohort_id, cutoff)["producer"] = None if document is None else dict(document)
    except Exception:  # noqa: BLE001
        pass


def attach_rest_marks(cursor, plan, *, rows: Mapping[str, Mapping], bound: frozenset, marked: frozenset,
                      inputs: Mapping | None, manifest: Mapping | None,
                      environ: Mapping[str, str] | None = None) -> None:
    """RB5b's assembly hook calls this with what it read. OFF: returns at once. RECORD: keeps the rows for the line
    and, once X5 has pinned the window (a later assembly), reads the pin once (X5's guarded reader) and builds the
    W1 REST marks. Nothing else is read; never raises."""
    if not rest_activity_on(environ):
        return
    try:
        state = _window(plan.control_plane.cohort_id, plan.cutoff)
        unmarked = frozenset(int(value) for value in (getattr(plan, "unmarked_instrument_ids", ()) or ()))
        last_print = {}
        for volume in tuple(getattr(getattr(plan, "rolling_state", None), "contract_volumes", ()) or ()):
            last_print[str(volume.checkpoint.contract_ticker)] = volume.checkpoint.last_event_time
        state["shadow"] = {"rows": rows, "bound": bound, "marked": marked, "inputs": inputs,
                           "manifest": dict(manifest or {}), "unmarked": unmarked, "last_print": last_print}
        if state["pin"] is not None or state["pin_reads"] >= 3:
            return
        from .options_rest_cutoff_mark import load_policy as load_mark_policy, rest_marks_from_pin
        from .options_rest_cutoff_quotes import read_pinned_cutoff_quotes_cursor

        state["pin_reads"] += 1
        pinned = read_pinned_cutoff_quotes_cursor(cursor, session_date=plan.control_plane.session_date,
                                                  cohort_id=plan.control_plane.cohort_id, cutoff=plan.cutoff)
        state["pin_status"] = pinned.status
        if pinned.usable:
            state["pin"] = rest_marks_from_pin(pinned, cutoff=plan.cutoff, policy=load_mark_policy())
    except Exception as error:  # noqa: BLE001
        _WINDOW["pin_status"] = f"FAILED:{type(error).__name__}"


def _mark_brief(mark) -> dict:
    return {"age_s": round(float(mark.age_seconds), 3),
            "spread_of_mid": None if mark.spread_fraction is None else round(float(mark.spread_fraction), 4),
            "mark": str(mark.mark)}


def o1_rest_gains(rows: Mapping[str, Mapping], *, bound: frozenset, rest, cutoff: datetime, listed: int,
                  floor_policy=None) -> tuple[dict, list]:
    """RB5b's non-bound O1 rows that pass O1's rule (its `needs_stream_promotion`), and which of them W1 marks."""
    from .advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
    from .advanced_options_o1_o3_activity_shadow import o1_row_rule

    floor_policy = floor_policy or o1_liquidity_floor_policy()
    counts: Counter = Counter()
    not_marked: Counter = Counter()
    items = []
    marks = getattr(rest, "marks", {}) or {}
    reasons = getattr(rest, "reasons", {}) or {}
    for ticker, row in sorted(rows.items()):
        if ticker in bound:
            continue
        passes, _why = o1_row_rule(row, cutoff, floor_policy)
        if not passes:
            continue
        counts["needs_stream_promotion"] += 1
        key = ticker.strip().upper()
        mark = marks.get(key)
        if mark is None:
            why = reasons.get(key)
            counts["quoted_not_marked" if why else "not_quoted"] += 1
            for reason in why or ("NOT_QUOTED",):
                not_marked[reason] += 1
            continue
        counts["gained"] += 1
        if len(items) < listed:
            items.append({"contract": ticker, "underlyer": row.get("underlying"), "day_volume": row.get("day_volume"),
                          "open_interest": row.get("open_interest"),
                          "last_trade_age_s": round((cutoff - row["latest_trade_at"]).total_seconds(), 1),
                          **_mark_brief(mark)})
    return {**{name: counts.get(name, 0) for name in ("needs_stream_promotion", "gained", "quoted_not_marked",
                                                      "not_quoted")},
            "not_marked_reasons": dict(sorted(not_marked.items()))}, items


def o3_rest_gains(inputs: Mapping | None, rows: Mapping[str, Mapping], *, bound: frozenset, rest, cutoff: datetime,
                  last_print: Mapping[str, datetime], listed: int) -> tuple[dict, list]:
    """RB5b's O3 pairs with a leg outside the bound set (leg gate passed), and which of them price once every such
    leg has a W1 REST mark (bid / ask / time from the mark, day volume and OI from the activity row)."""
    from .advanced_options_o1_o3_activity_shadow import _broad_contract, _leg_gate, _usable, o3_merged_quote
    from .advanced_options_o3_inputs import CreditVertical, LegQuote, credit_vertical_pairs, price_credit_vertical

    if inputs is None:
        return {"status": "NO_PRODUCER_INPUTS"}, []
    contracts, quotes, spots, policy = inputs["contracts"], inputs["quotes"], inputs["spots"], inputs["policy"]
    merged = dict(quotes)
    for contract in contracts:
        row = rows.get(contract.contract_ticker)
        quote = quotes.get(contract.instrument_id)
        if row is not None and quote is not None:
            merged[contract.instrument_id], _how = o3_merged_quote(quote, row, last_print.get(contract.contract_ticker),
                                                                   cutoff)
    watched = {contract.contract_ticker for contract in contracts}
    broad, gate_quotes, priced_quotes = [], dict(merged), dict(merged)
    marks = getattr(rest, "marks", {}) or {}
    for index, (ticker, row) in enumerate(sorted(rows.items()), start=1):
        if ticker in watched or ticker in bound or _usable(row, cutoff) is not None:
            continue
        contract = _broad_contract(row, -index)
        if contract is None or contract.underlying not in spots:
            continue
        broad.append(contract)
        open_interest = None if row.get("open_interest") is None else int(row["open_interest"])
        gate_quotes[contract.instrument_id] = LegQuote(contract.instrument_id, None, None, None, int(row["day_volume"]),
                                                       open_interest)
        mark = marks.get(ticker.strip().upper())
        priced_quotes[contract.instrument_id] = LegQuote(
            contract.instrument_id, None if mark is None else mark.bid, None if mark is None else mark.ask,
            None if mark is None else mark.market_time, int(row["day_volume"]), open_interest)
    pairs = [pair for pair in credit_vertical_pairs(
        tuple(contracts) + tuple(broad), session_date=inputs["session_date"], spot_by_underlying=spots,
        policy=policy) if pair[0].instrument_id < 0 or pair[1].instrument_id < 0] if broad else []
    counts: Counter = Counter()
    reasons: Counter = Counter()
    items = []
    for short, long in pairs:
        if not _leg_gate(gate_quotes, short, long, policy):
            continue
        counts["gate_pass"] += 1
        outside = [leg for leg in (short, long) if leg.instrument_id < 0]
        if not all(marks.get(leg.contract_ticker.strip().upper()) is not None for leg in outside):
            counts["legs_not_marked"] += 1
            continue
        counts["legs_rest_marked"] += 1
        built = price_credit_vertical(short, long, priced_quotes, cutoff=cutoff, policy=policy)
        if not isinstance(built, CreditVertical):
            reasons[str(built)] += 1
            continue
        counts["gained"] += 1
        if len(items) < listed:
            items.append({"underlying": short.underlying, "short": short.contract_ticker, "long": long.contract_ticker,
                          "credit": str(built.net_credit), "rest_legs": [leg.contract_ticker for leg in outside]})
    return {"status": "OK", "broad_pairs": len(pairs),
            **{name: counts.get(name, 0) for name in ("gate_pass", "legs_not_marked", "legs_rest_marked", "gained")},
            "not_priced_reasons": dict(sorted(reasons.items()))}, items


def label_candidates(items: Sequence[Mapping], *, marked_instruments: frozenset, rest, ticker_of: Mapping[int, str],
                     ) -> dict:
    """Each would-select O3 candidate's legs by their cutoff mark: STREAM_CUTOFF (a fresh streamed NBBO at K),
    REST_CUTOFF (a W1 mark), NONE. A candidate has a W1 mark when both legs have one."""
    marks = getattr(rest, "marks", {}) or {}
    counts: Counter = Counter()
    by_variant: dict[str, Counter] = {}
    for item in items:
        labels = []
        for instrument in (item.get("short_instrument"), item.get("long_instrument")):
            if instrument is not None and int(instrument) in marked_instruments:
                labels.append(MARK_STREAM)
            elif marks.get(str(ticker_of.get(instrument, "")).strip().upper()) is not None:
                labels.append(MARK_REST)
            else:
                labels.append(MARK_NONE)
        both = all(label != MARK_NONE for label in labels)
        counts["candidates"] += 1
        counts["w1_marked"] += int(both)
        counts["with_rest_leg"] += int(MARK_REST in labels)
        variant = by_variant.setdefault(str(item.get("variant")), Counter())
        variant["candidates"] += 1
        variant["w1_marked"] += int(both)
    return {**dict(sorted(counts.items())),
            "by_variant": {name: dict(sorted(values.items())) for name, values in sorted(by_variant.items())}}


def rest_activity_document(state: Mapping, *, cutoff: datetime, policy: ActivityPolicy) -> dict:
    """The window's O1_O3_REST_ACTIVITY_RECORD document from what the producer and the assemblies kept. Pure."""
    producer = state.get("producer")
    shadow = state.get("shadow")
    rest = state.get("pin")
    document: dict = {"contract": VERSION, "status": "RECORDED", "mode": RecordMode.RECORD.value, "applied": False,
                      "policy": policy.version, "policy_sha256": policy.sha256, "cutoff": cutoff.isoformat(),
                      "pin": {"status": state.get("pin_status") or "NOT_READ", "reads": state.get("pin_reads", 0),
                              "quotes": 0 if rest is None else len(rest.rows),
                              "marked": 0 if rest is None else len(rest.marks),
                              "selection_sha256": None if rest is None else rest.selection_sha256}}
    if producer is None:
        document["producer"] = {"status": "NO_PRODUCER_DOCUMENT"}
    else:
        variants = [variant for variant in producer.get("variants") or () if variant.get("name") in
                    {item.name for item in policy.variants if item.switch == SWITCH_REST}]
        document["producer"] = {"status": producer.get("status"), "activity": producer.get("activity"),
                                "rest_sources": producer.get("rest_sources"), "variants": variants,
                                "seconds": producer.get("seconds")}
    if shadow is None:
        document["status"] = "NO_ASSEMBLY"
        document["shadow"] = {"status": "NO_ASSEMBLY"}
        return document
    produced_sha = ((producer or {}).get("activity") or {}).get("sha256")
    stored_sha = (shadow.get("manifest") or {}).get("sha256")
    document["selection"] = {"producer_kind": ((producer or {}).get("activity") or {}).get("kind"),
                             "producer_sha256": produced_sha, "stored_sha256": stored_sha,
                             "match": None if produced_sha is None or stored_sha is None else produced_sha == stored_sha}
    rows, bound = shadow.get("rows") or {}, shadow.get("bound") or frozenset()
    o1, o1_items = o1_rest_gains(rows, bound=bound, rest=rest, cutoff=cutoff, listed=policy.listed)
    inputs = shadow.get("inputs")
    o3, o3_items = o3_rest_gains(inputs, rows, bound=bound, rest=rest, cutoff=cutoff,
                                 last_print=shadow.get("last_print") or {}, listed=policy.listed)
    document.update(o1=o1, o1_items=o1_items, o3_broad=o3, o3_items=o3_items)
    items = list((producer or {}).get("items") or ())
    ticker_of = {}
    for item in items:
        ticker_of[item.get("short_instrument")] = item.get("short")
        ticker_of[item.get("long_instrument")] = item.get("long")
    unmarked = shadow.get("unmarked") or frozenset()
    marked_instruments = frozenset(
        int(contract.instrument_id) for contract in ((inputs or {}).get("contracts") or ())
        if contract.contract_ticker in (shadow.get("marked") or frozenset()) and int(contract.instrument_id)
        not in unmarked)
    document["o3_candidates"] = label_candidates(items, marked_instruments=marked_instruments, rest=rest,
                                                 ticker_of=ticker_of)
    document["items"] = _public_items(items, policy.listed)
    return document


def record_o3_activity_policy(*, cutoff: datetime, window_id: str | None = None,
                              environ: Mapping[str, str] | None = None, emit: Callable | None = None) -> dict | None:
    """After the window's run (RB5b's record hook calls this first): OFF -> None at once. RECORD -> one
    O1_O3_REST_ACTIVITY_RECORD line for this cutoff, then the window's state is cleared. Never raises."""
    if not rest_activity_on(environ):
        return None
    try:
        policy = load_policy()
        state = dict(_WINDOW) if _WINDOW["key"] is not None and _WINDOW["key"][1] == cutoff.isoformat() else {}
        _WINDOW.update(key=None, producer=None, pin=None, pin_status=None, pin_reads=0, shadow=None)
        document = rest_activity_document(state, cutoff=cutoff, policy=policy)
        mode = rest_activity_mode(environ)
        document.update(mode=mode.value, applied=mode is RecordMode.ON)
        document["window_id"] = window_id
        if emit is not None:
            emit(REST_EVENT, document)
        else:
            print(render_line(REST_EVENT, document), file=sys.stderr, flush=True)
        return {"status": document.get("status"), "o1_gained": (document.get("o1") or {}).get("gained"),
                "o3_gained": (document.get("o3_broad") or {}).get("gained"),
                "o3_candidates": (document.get("o3_candidates") or {}).get("candidates")}
    except Exception:  # noqa: BLE001
        return {"status": "RECORD_FAILED"}


__all__ = [
    "ActivityPlan", "activity_promotion_requests", "ActivityPolicy", "ReviewRequest", "activity_plan", "ProducerActivity", "REST_EVENT", "REST_SETTING", "REVIEW_EVENT", "REVIEW_SETTING",
    "RecordMode", "Variant", "VariantResult", "WouldSelect", "active_variants", "attach_rest_marks",
    "dte_histogram", "dte_review_mode", "dte_review_on", "emit_review_line", "failed_review_document",
    "is_rest_source", "label_candidates", "load_policy", "log_o3_activity_policy_setting", "note_producer", "o1_rest_gains",
    "o3_rest_gains", "only_dte", "participation_detected", "pick_source", "prefer_o1", "policy_from_document", "prepare_o3_activity_policy",
    "read_producer_activity_cursor", "record_o3_activity_policy", "reference_open_interest", "rest_activity_document",
    "rest_activity_applied", "rest_activity_mode", "rest_activity_on", "rest_activity_sources", "run_review",
    "run_variants",
    "sources_by_contract", "variant_document",
]
