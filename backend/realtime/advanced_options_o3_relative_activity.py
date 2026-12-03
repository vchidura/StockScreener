"""G106 W5 follow-up (r206, Dec 4 2026): O3 on the REST broad-scan route's relative-activity rule, RECORD only.

Why (rollout/r204/w2w5-replay/W5_DTE_RATIO_20261203.md): O3 never selects. Its activity test is O1's (a leg's day volume
/ prior-session OI >= 3), which a 7-30 DTE leg almost never reaches (Nov 27 / Nov 30 / Dec 1: 0 distinct pairs; at
15-30 DTE nearly every leg is below 0.5). Against the leg's own slot / moneyness level - the REST broad-scan route's
RELATIVE_ACTIVITY test - the same three days give 18 distinct put credit verticals on 8 names (legacy baseline), 86
pair-windows that pass every other O3 check. The user's call (live session, Dec 3): apply it, RECORD first; O3 keeps
7-30 DTE, no ratio scaling, no 3-6 DTE.

The rule (policy `options/policies/o3_relative_activity_v1.json`, version o3-relative-activity-v1, applied false): per
O3 pair the producer's own activity source (O1 event source first, else the W2 REST activity source; the highest day
volume / prior OI) passes when its trailing ~15-minute volume reaches the P99 of its baseline bucket
(`options_broad_selector.relative_test`, volume only). Trailing volume: the window's rolling checkpoints' cumulative
volumes (`rt.advanced_options_rolling_checkpoints`, the window's own state plus the earlier ones of the last 1,080 s)
through `options_broad_selector.trailing_activity` (a start 780-1,020 s back, scaled to 900 s, none in the first 15
minutes). Bucket: `Baseline.bucket` with the selector's policy and legacy baseline (same slot / DTE group / lookup; the
legs carry no delta at the screen, so MONEYNESS then POOLED). Everything else of O1's activity rule stays (OI > 0,
dated prior OI, source age, causal clocks: O1's own finding with its x3 reason removed), and every other O3 check is the
producer's own (direction by the canonical 30m trend through `intraday_participation.assess_canonical_trend` with the
precomputed finding, leg floors, pricing, credit, invalidation, stale marks, 2 per underlying).

Switch `REALTIME_V3_O3_RELATIVE_ACTIVITY` on the Options window (`realtime-v3-options-p8-window`):
| OFF (default, unset, blank) | nothing: no read, no walk, no line (the producer as at 7f84322c, byte for byte) |
| RECORD | after today's pass (and after the W2 / W5 variants when those are RECORD), one guarded read of the rolling
           checkpoints (savepoint, 2 s statement timeout), the W2 REST activity read (as W2's own variants), and one
           DQ5 geometry walk at 7-30 DTE through the producer's own screen and evaluate with the relative decision
           (variant kind RELATIVE of `advanced_options_o3_activity_policy.run_variants`, own budget 3 s); one
           `O3_RELATIVE_ACTIVITY_RECORD` line per window. Nothing reaches a record, count, write, package or alert. |
ON and anything else stop the window service at start. ON later = a new O3 credit policy version
(o3_options_first_credit_v3, activity basis RELATIVE_ACTIVITY_P99): `ActivityFinding` and `CanonicalTrendSignalDecision`
pin O1's ACTIVITY_POLICY, so a relative decision cannot be persisted under today's contracts.

Limits (as the W5 replay): volume only (the premium test needs a VWAP difference the checkpoints do not carry); no delta
buckets; the legacy baseline covers 12 of the 25 names (the others are BASELINE_UNAVAILABLE); evidence of existence,
not of quality.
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
from typing import Callable, Mapping, Sequence
from uuid import NAMESPACE_URL, UUID, uuid5

from .contracts import canonical_sha256

SETTING = "REALTIME_V3_O3_RELATIVE_ACTIVITY"
SETTING_EVENT = "O3_RELATIVE_ACTIVITY_SETTING"
EVENT = "O3_RELATIVE_ACTIVITY_RECORD"
VERSION = "o3-relative-activity-record-v1"
FINDING_SCHEMA = "o3_relative_activity_finding_v1"
DECISION_SCHEMA = "o3_relative_trend_decision_v1"
POLICY_PATH = Path(__file__).resolve().parents[1] / "options" / "policies" / "o3_relative_activity_v1.json"
SAVEPOINT_NAME = "o3_relative_activity"
KIND_RELATIVE = "RELATIVE"
PASS, FAIL, UNAVAILABLE = "PASS", "FAIL", "UNAVAILABLE"
REASON_BELOW = "RELATIVE_ACTIVITY_BELOW_P99"
X3_REASON = "PARTICIPATION_BELOW_BASELINE"  # O1's own x3 reason, replaced by the relative verdict
ON_NOT_BUILT = ("is RECORD only: ON needs a new O3 credit policy version (o3_options_first_credit_v3, activity basis "
                "RELATIVE_ACTIVITY_P99); not built")

_CHECKPOINTS_SQL = (
    "SELECT state_id::text AS state_id,committed_at,state_document->'contract_volumes' AS volumes "
    "FROM rt.advanced_options_rolling_checkpoints WHERE cohort_id=%s AND session_date=%s AND committed_at>=%s "
    "AND committed_at<%s ORDER BY committed_at"
)


# ---- the switch --------------------------------------------------------------------------------------------------------

class RecordMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"


def relative_activity_mode(environ: Mapping[str, str] | None = None) -> RecordMode:
    """`REALTIME_V3_O3_RELATIVE_ACTIVITY`; unset or blank is OFF; ON and anything else raise."""
    raw = (os.environ if environ is None else environ).get(SETTING)
    value = (raw or "").strip().upper() or RecordMode.OFF.value
    if value == "ON":
        raise ValueError(f"{SETTING} must be OFF or RECORD, not {raw!r}: {SETTING} {ON_NOT_BUILT}")
    try:
        return RecordMode(value)
    except ValueError:
        raise ValueError(f"{SETTING} must be OFF or RECORD, not {raw!r}") from None


def relative_activity_on(environ: Mapping[str, str] | None = None) -> bool:
    """A window's read: the service start already refused an invalid value, so a window never fails on it."""
    try:
        return relative_activity_mode(environ) is RecordMode.RECORD
    except Exception:  # noqa: BLE001
        return False


# ---- the policy --------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class RelativePolicy:
    version: str
    sha256: str
    document: Mapping
    variants: tuple  # advanced_options_o3_activity_policy.Variant, activity kind RELATIVE
    baseline_file: str
    baseline_sha256: str
    minimum_sessions: int
    lookback_seconds: int
    read_timeout_ms: int
    keep: int
    budget_ms: int
    listed: int


def policy_from_document(document: Mapping) -> RelativePolicy:
    """Validate the policy file; a broken file stops the window service at start, never a window."""
    from .advanced_options_o3_activity_policy import SOURCE_O1, SOURCE_O1_REST, Variant

    if not isinstance(document, Mapping) or not str(document.get("version") or "").strip():
        raise ValueError("O3 relative activity policy: version is required")
    if document.get("applied") is not False or document.get("execution_permission") is not False:
        raise ValueError("O3 relative activity policy: applied and execution_permission must be false (RECORD only)")
    if document.get("test") != "P99" or document.get("basis") != "VOLUME_ONLY" or document.get("delta") != "NOT_PASSED":
        raise ValueError("O3 relative activity policy: v1 is test P99, basis VOLUME_ONLY, delta NOT_PASSED")

    def whole(value, low, high, name):
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f"O3 relative activity policy: {name} must be a whole number in [{low}, {high}]")
        return value

    baseline = document.get("baseline")
    if not isinstance(baseline, Mapping) or not str(baseline.get("file") or "").strip() or len(
            str(baseline.get("sha256") or "")) != 64:
        raise ValueError("O3 relative activity policy: baseline.file and baseline.sha256 are required")
    variants, names = [], set()
    for raw in document.get("variants") or ():
        if not isinstance(raw, Mapping):
            raise ValueError("O3 relative activity policy: a variant must be an object")
        name = str(raw.get("name") or "").strip()
        if not name or name in names:
            raise ValueError("O3 relative activity policy: variant names must be present and unique")
        names.add(name)
        low = whole(raw.get("minimum_dte"), 0, 3650, f"{name}.minimum_dte")
        high = whole(raw.get("maximum_dte"), low, 3650, f"{name}.maximum_dte")
        if raw.get("sources") not in (SOURCE_O1, SOURCE_O1_REST):
            raise ValueError(f"O3 relative activity policy: {name}: sources must be O1 / O1_REST")
        variants.append(Variant(name, low, high, str(raw["sources"]), KIND_RELATIVE, KIND_RELATIVE))
    if not variants:
        raise ValueError("O3 relative activity policy: at least one variant is required")
    return RelativePolicy(
        version=str(document["version"]), sha256=canonical_sha256(dict(document)), document=dict(document),
        variants=tuple(variants), baseline_file=str(baseline["file"]), baseline_sha256=str(baseline["sha256"]),
        minimum_sessions=whole(baseline.get("minimum_sessions"), 1, 1000, "baseline.minimum_sessions"),
        lookback_seconds=whole(document.get("checkpoint_lookback_seconds"), 60, 3600, "checkpoint_lookback_seconds"),
        read_timeout_ms=whole(document.get("read_timeout_ms"), 100, 20_000, "read_timeout_ms"),
        keep=whole(document.get("keep_per_underlying"), 1, 10, "keep_per_underlying"),
        budget_ms=whole(document.get("budget_ms"), 1, 10_000, "budget_ms"),
        listed=whole(document.get("listed"), 0, 50, "listed"))


_CACHE: dict = {}


def load_policy(path: Path | str = POLICY_PATH) -> RelativePolicy:
    key = str(Path(path).resolve())
    cached = _CACHE.get(key)
    if cached is None:
        cached = _CACHE[key] = policy_from_document(json.loads(Path(path).read_text(encoding="utf-8")))
    return cached


def selector_parts(policy: RelativePolicy):
    """(the broad selector's policy, its baseline): the route's own trailing window, lookup and P99 levels. The
    baseline must be the one this policy pins (the selector checks its file against its own pin)."""
    from .options_broad_selector import selector_baseline, selector_policy

    selector = selector_policy()
    if selector.baseline_file != policy.baseline_file or selector.baseline_file_sha256 != policy.baseline_sha256:
        raise ValueError(f"O3 relative activity policy: baseline {policy.baseline_file} / {policy.baseline_sha256[:12]} "
                         f"is not the broad selector's ({selector.baseline_file} / {selector.baseline_file_sha256[:12]})")
    if selector.test != "P99":
        raise ValueError("O3 relative activity policy: the broad selector's test is not P99")
    return selector, selector_baseline()


def prepare_o3_relative_activity(environ: Mapping[str, str] | None = None) -> RecordMode:
    """The window service's start check (raises when the setting cannot run): the switch parses; RECORD loads this
    policy, the W2 / W5 policy (its walk), the broad selector's policy and baseline (~2.9 MB file, read once here)."""
    mode = relative_activity_mode(environ)
    if mode is RecordMode.RECORD:
        from .advanced_options_o3_activity_policy import load_policy as load_w2_policy

        selector_parts(load_policy())
        load_w2_policy()
    return mode


def _dumps(document) -> str:
    return json.dumps(document, sort_keys=True, default=str, separators=(",", ":"))


def _emit(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {_dumps(document)}", file=sys.stderr, flush=True)


def log_o3_relative_activity_setting(mode: RecordMode, emit: Callable = _emit) -> None:
    if mode is RecordMode.OFF:
        return
    try:
        policy = load_policy()
        emit(SETTING_EVENT, {"mode": mode.value, "setting": SETTING, "version": VERSION, "applied": False,
                             "policy": policy.version, "policy_sha256": policy.sha256,
                             "variants": [variant.name for variant in policy.variants],
                             "baseline": policy.baseline_file})
    except Exception:  # noqa: BLE001 - a setting line never stops the service (the start check already ran)
        pass


def relative_plan(environ: Mapping[str, str] | None = None) -> RelativePolicy | None:
    """The producer's read: the policy when RECORD, else None (the producer then exactly as before). Never raises."""
    try:
        if not relative_activity_on(environ):
            return None
        policy = load_policy()
        selector_parts(policy)
        return policy
    except Exception:  # noqa: BLE001 - a broken policy was refused at start; a window never fails on it
        return None


# ---- the trailing volumes ------------------------------------------------------------------------------------------------

@dataclass
class RelativeInputs:
    """One window's trailing volumes per watched contract and what the verdicts need."""

    policy: object  # RelativePolicy (O3) or the F0DTE activity policy: the same baseline / trailing fields
    session_date: date
    cutoff: datetime
    now_at: datetime | None = None
    trailing: dict = field(default_factory=dict)  # contract ticker -> options_broad_selector.Trailing
    status: str = "NOT_READ"
    error: str | None = None
    checkpoints: int = 0
    ms: float = 0.0

    def brief(self) -> dict:
        states = Counter(item.state for item in self.trailing.values())
        return {"status": self.status, "error": self.error, "checkpoints": self.checkpoints, "ms": self.ms,
                "now_at": None if self.now_at is None else self.now_at.isoformat(),
                "contracts": len(self.trailing), "trail_states": dict(sorted(states.items()))}


def _volume(value) -> int | None:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


def trail_points(history: Sequence[tuple[datetime, Mapping[str, int | None]]], *, tickers, now_at: datetime) -> dict:
    """ticker -> TrailPoints in time order from (committed_at, {ticker: cumulative volume}) checkpoints at or before
    `now_at` (the W5 replay's construction). Pure."""
    from .options_broad_selector import TrailPoint

    wanted = set(tickers)
    out: dict[str, list] = {}
    for at, volumes in sorted(history, key=lambda item: item[0]):
        if at > now_at:
            break
        for ticker, volume in volumes.items():
            if ticker in wanted:
                out.setdefault(ticker, []).append(TrailPoint(at, volume, None))
    return out


def trailing_from_points(points: Mapping[str, Sequence], *, session_date: date) -> dict:
    from .options_broad_selector import selector_policy, trailing_activity

    selector = selector_policy()
    return {ticker: trailing_activity(rows, policy=selector, session_date=session_date) for ticker, rows in
            points.items()}


def _checkpoint_volumes(raw) -> dict[str, int | None]:
    items = json.loads(raw) if isinstance(raw, (str, bytes)) else (raw or ())
    out = {}
    for item in items or ():
        point = (item or {}).get("checkpoint") or {}
        ticker = point.get("contract_ticker")
        if ticker:
            out[str(ticker)] = _volume(point.get("cumulative_volume"))
    return out


def read_relative_inputs_cursor(cursor, plan, *, tickers, policy: RelativePolicy) -> RelativeInputs:
    """The window's own rolling state (the plan's, at its committed time, else the cutoff) and the earlier checkpoints
    of the last `checkpoint_lookback_seconds`, in a savepoint under the policy's statement timeout; then the trailing
    volume of every watched contract. Never raises (a failure is the inputs' status; every verdict is then
    UNAVAILABLE)."""
    return read_trailing_cursor(cursor, cohort_id=plan.control_plane.cohort_id,
                                session_date=plan.control_plane.session_date, cutoff=plan.cutoff,
                                rolling=plan.rolling_state, tickers=tickers, policy=policy)


def read_trailing_cursor(cursor, *, cohort_id, session_date: date, cutoff: datetime, rolling, tickers,
                         policy) -> RelativeInputs:
    """`read_relative_inputs_cursor` for any lane that has the window's rolling state (F0DTE too); `policy` needs
    `lookback_seconds`, `read_timeout_ms`, `minimum_sessions`, `baseline_file`, `baseline_sha256`. Never raises."""
    started = time.perf_counter()
    now_at = getattr(rolling, "committed_at", None) or cutoff
    out = RelativeInputs(policy=policy, session_date=session_date, cutoff=cutoff, now_at=now_at)
    try:
        current = {str(row.checkpoint.contract_ticker): _volume(row.checkpoint.cumulative_volume)
                   for row in tuple(getattr(rolling, "contract_volumes", ()) or ())}
    except Exception as error:  # noqa: BLE001 - an unreadable rolling state: no verdict this window
        out.status, out.error = f"STATE_UNREADABLE:{type(error).__name__}", str(error)[:160]
        return out
    history = []
    try:
        cursor.execute(f"SAVEPOINT {SAVEPOINT_NAME}")
    except Exception as error:  # noqa: BLE001
        out.status, out.error = f"READ_FAILED:{type(error).__name__}", str(error)[:160]
        return out
    try:
        cursor.execute("SHOW statement_timeout")
        row = cursor.fetchone()
        previous = next(iter(row.values())) if isinstance(row, Mapping) else row[0]
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (f"{policy.read_timeout_ms}ms",))
        cursor.fetchone()
        cursor.execute(_CHECKPOINTS_SQL, (str(cohort_id), session_date,
                                          now_at - timedelta(seconds=policy.lookback_seconds), now_at))
        state_id = str(getattr(rolling, "state_id", "") or "")
        for value in cursor.fetchall():
            values = value if isinstance(value, Mapping) else dict(zip(("state_id", "committed_at", "volumes"), value))
            if str(values["state_id"]) == state_id:
                continue
            history.append((values["committed_at"], _checkpoint_volumes(values["volumes"])))
        cursor.execute("SELECT set_config('statement_timeout', %s, true)", (str(previous),))
        cursor.fetchone()
        cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")
    except Exception as error:  # noqa: BLE001
        try:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT_NAME}")
            cursor.execute(f"RELEASE SAVEPOINT {SAVEPOINT_NAME}")
        except Exception:  # noqa: BLE001
            pass
        out.status = f"READ_FAILED:{type(error).__name__}"
        out.error = str(error).splitlines()[0][:160] if str(error) else None
        out.ms = round((time.perf_counter() - started) * 1000, 1)
        return out
    history.append((now_at, current))
    out.checkpoints = len(history)
    try:
        points = trail_points(history, tickers=tickers, now_at=now_at)
        out.trailing = trailing_from_points(points, session_date=session_date)
        out.status = "OK"
    except Exception as error:  # noqa: BLE001
        out.status, out.error = f"TRAIL_FAILED:{type(error).__name__}", str(error)[:160]
    out.ms = round((time.perf_counter() - started) * 1000, 1)
    return out


# ---- the verdict, the finding, the decision (pure) -----------------------------------------------------------------------

@dataclass(frozen=True)
class RelativeVerdict:
    state: str  # PASS / FAIL / UNAVAILABLE
    reason: str  # BUCKET_<kind> / TRAIL_<state> / BASELINE_UNAVAILABLE / NO_INPUTS
    bucket: str | None = None
    sessions: int | None = None
    v15: float | None = None
    level: float | None = None
    ratio: float | None = None
    seconds: float | None = None

    def brief(self) -> dict:
        return {"state": self.state, "reason": self.reason, "bucket": self.bucket, "sessions": self.sessions,
                "v15": None if self.v15 is None else round(self.v15, 1),
                "v15_level": None if self.level is None else round(self.level, 1),
                "ratio": None if self.ratio is None else round(self.ratio, 3), "seconds": self.seconds}


def relative_verdict(source, *, inputs: RelativeInputs, strike, spot, selector=None, baseline=None) -> RelativeVerdict:
    """The RELATIVE_ACTIVITY test of one source's contract (the W5 replay's `_Rel.verdict`, the route's
    `match_routes` / `relative_test` volume branch): trailing volume against the bucket's P99 x scale."""
    from .options_broad_scan import dte_group
    from .options_broad_selector import relative_test, slot_of

    if inputs is None or inputs.status != "OK":
        return RelativeVerdict(UNAVAILABLE, "NO_INPUTS")
    if selector is None or baseline is None:
        selector, baseline = selector_parts(inputs.policy)
    trailing = inputs.trailing.get(source.contract_ticker)
    if trailing is None or trailing.state != "OK":
        return RelativeVerdict(UNAVAILABLE, "TRAIL_" + ("NONE" if trailing is None else trailing.state))
    dte = (source.expiration_date - inputs.session_date).days
    underlying = str(source.underlyer).upper()
    end = inputs.now_at or inputs.cutoff
    bucket = baseline.bucket(
        underlying=underlying, instrument_class=selector.instrument_class(underlying),
        profile=selector.profile_of(underlying, dte).name, contract_type=source.contract_type,
        slot=slot_of(end - timedelta(seconds=(trailing.seconds or 0) / 2)), group=dte_group(dte), delta=None,
        strike=strike, underlying_price=spot, lookup=selector.lookup, minimum_sessions=inputs.policy.minimum_sessions)
    if bucket is None:
        return RelativeVerdict(UNAVAILABLE, "BASELINE_UNAVAILABLE", seconds=trailing.seconds, v15=trailing.volume)
    passed, _ratio = relative_test(trailing.volume, None, "UNAVAILABLE", bucket, selector)
    level = (bucket.v15_p99 if selector.test == "P99" else bucket.v15_p95) * bucket.scale
    return RelativeVerdict(PASS if passed else FAIL, f"BUCKET_{bucket.kind}", bucket.kind, bucket.sessions,
                           trailing.volume, level, (trailing.volume or 0) / level if level > 0 else None,
                           trailing.seconds)


@dataclass(frozen=True)
class RelativeActivityFinding:
    """The relative rule's finding (duck-types what `assess_canonical_trend` and `assess_o3_credit` read of O1's
    `ActivityFinding`): O1's own finding for the clocks, validity, OI and dated-OI checks, its x3 reason replaced by
    the relative verdict. RECORD only, never persisted."""

    schema_version: str
    detector_policy_sha256: str
    episode_id: UUID
    source_sha256: str
    decision_at: datetime
    market_cutoff: datetime
    valid_until: datetime
    volume_oi_ratio: Decimal | None
    disposition: str  # DETECTED / NOT_DETECTED / UNAVAILABLE
    reasons: tuple[str, ...]
    relative: Mapping = field(default_factory=dict, compare=False)


def relative_finding(source, verdict: RelativeVerdict, *, market_cutoff: datetime, decision_at: datetime,
                     policy: RelativePolicy) -> RelativeActivityFinding:
    from options.dual_origin import detect_option_participation

    base = detect_option_participation(source, market_cutoff=market_cutoff, decision_at=decision_at)
    other = tuple(reason for reason in base.reasons if reason != X3_REASON)
    if other:
        disposition, reasons = "UNAVAILABLE", other
    elif verdict.state == PASS:
        disposition, reasons = "DETECTED", ()
    elif verdict.state == FAIL:
        disposition, reasons = "NOT_DETECTED", (REASON_BELOW,)
    else:
        disposition, reasons = "UNAVAILABLE", (f"RELATIVE_{verdict.reason}",)
    episode = uuid5(NAMESPACE_URL, f"o3-relative-activity:{policy.sha256}:{source.security_id}:{source.contract_id}:"
                                   f"{source.volume_session}")
    return RelativeActivityFinding(FINDING_SCHEMA, policy.sha256, episode, source.sha256, decision_at, market_cutoff,
                                   base.valid_until, base.volume_oi_ratio, disposition, reasons, verdict.brief())


@dataclass(frozen=True)
class RelativeTrendDecision:
    """The direction decision with the relative finding (duck-types `CanonicalTrendSignalDecision` for the O3
    producer's evaluate and `assess_o3_credit`). RECORD only: never persisted, never an alert."""

    schema_version: str
    detector_id: str
    origin: str
    origin_detector_version: str
    origin_policy_sha256: str
    confirmation_policy_version: str
    confirmation_policy_sha256: str
    security_id: UUID
    underlyer: str
    direction: int
    market_cutoff: datetime
    decision_at: datetime
    valid_until: datetime
    activity: RelativeActivityFinding
    activity_source_sha256: str
    activity_contract_id: int
    activity_expiration_date: date
    stock_source_sha256: str | None
    disposition: str
    reasons: tuple[str, ...]
    gates: tuple = ()

    @property
    def sha256(self) -> str:
        return canonical_sha256({
            "schema": self.schema_version, "policy": self.origin_policy_sha256,
            "confirmation": self.confirmation_policy_sha256, "security_id": self.security_id,
            "direction": self.direction, "market_cutoff": self.market_cutoff, "decision_at": self.decision_at,
            "valid_until": self.valid_until, "episode": self.activity.episode_id,
            "source": self.activity_source_sha256, "stock": self.stock_source_sha256,
            "disposition": self.disposition, "reasons": list(self.reasons),
            "gates": [getattr(gate, "sha256", None) or str(gate) for gate in self.gates]})


def relative_trend_decision(source, stock, *, direction: int, market_cutoff: datetime, decision_at: datetime,
                            finding: RelativeActivityFinding, policy: RelativePolicy) -> RelativeTrendDecision:
    """O3's direction decision (`assess_options_credit_canonical_trend`) with the relative finding: the canonical 30m
    trend gates unchanged, a credit vertical's activity leg of the other type still counts (UNMATCHED -> CONFIRMED)."""
    from options.intraday_participation import CANONICAL_TREND_ALIGNMENT_POLICY, assess_canonical_trend

    finding, disposition, reasons, gates, valid_until = assess_canonical_trend(
        source, stock, direction=direction, market_cutoff=market_cutoff, decision_at=decision_at, activity=finding)
    if disposition == "UNMATCHED" and tuple(reasons) == ("ACTIVITY_CONTRACT_NOT_MATCHED_TO_THESIS",):
        disposition, reasons = "CONFIRMED", ()
    alignment = CANONICAL_TREND_ALIGNMENT_POLICY
    return RelativeTrendDecision(
        DECISION_SCHEMA, "O1", "OPTIONS_FIRST", policy.version, policy.sha256, alignment.version, alignment.sha256,
        source.security_id, source.underlyer, direction, market_cutoff, decision_at, valid_until, finding,
        source.sha256, int(source.contract_id), source.expiration_date,
        None if stock is None else stock.sha256, disposition, tuple(reasons), tuple(gates))


class RelativeJudge:
    """One window's relative verdicts and decisions for `run_variants` (variant kind RELATIVE): `detected(source)`
    screens a pair's activity source first (the producer's screen could only confirm a DETECTED finding), `decide`
    replaces the producer's direction decision. Caches per source object; never raises from `detected`."""

    def __init__(self, inputs: RelativeInputs, *, contracts, spots: Mapping[str, Decimal], decision_at: datetime):
        self.inputs = inputs
        self.decision_at = decision_at
        self._strikes = {int(row.contract_id): row.strike for row in contracts}
        self._spots = dict(spots)
        self._verdicts: dict[int, tuple[object, RelativeVerdict]] = {}
        self._findings: dict[tuple, tuple[object, RelativeActivityFinding]] = {}
        self.counts: Counter = Counter()
        try:
            self._selector, self._baseline = selector_parts(inputs.policy)
        except Exception:  # noqa: BLE001 - every verdict UNAVAILABLE
            self._selector = self._baseline = None

    def verdict(self, source) -> RelativeVerdict:
        known = self._verdicts.get(id(source))
        if known is not None and known[0] is source:
            return known[1]
        if self._selector is None:
            verdict = RelativeVerdict(UNAVAILABLE, "NO_BASELINE")
        else:
            try:
                verdict = relative_verdict(source, inputs=self.inputs, strike=self._strikes.get(int(source.contract_id)),
                                           spot=self._spots.get(str(source.underlyer).upper()),
                                           selector=self._selector, baseline=self._baseline)
            except Exception as error:  # noqa: BLE001
                verdict = RelativeVerdict(UNAVAILABLE, f"VERDICT_FAILED:{type(error).__name__}")
        self._verdicts[id(source)] = (source, verdict)
        self.counts[f"{verdict.state}:{verdict.reason}"] += 1
        return verdict

    def verdicts(self) -> list[tuple[object, RelativeVerdict]]:
        return list(self._verdicts.values())

    def finding(self, source, *, market_cutoff: datetime, decision_at: datetime) -> RelativeActivityFinding:
        key = (id(source), market_cutoff, decision_at)
        known = self._findings.get(key)
        if known is not None and known[0] is source:
            return known[1]
        made = relative_finding(source, self.verdict(source), market_cutoff=market_cutoff, decision_at=decision_at,
                                policy=self.inputs.policy)
        self._findings[key] = (source, made)
        return made

    def detected(self, source, *, cutoff: datetime) -> bool:
        try:
            return self.finding(source, market_cutoff=cutoff, decision_at=self.decision_at).disposition == "DETECTED"
        except Exception:  # noqa: BLE001 - a source O1's own rule refuses cannot be detected
            return False

    def decide(self, source, stock, *, direction: int, market_cutoff: datetime, decision_at: datetime):
        finding = self.finding(source, market_cutoff=market_cutoff, decision_at=decision_at)
        return relative_trend_decision(source, stock, direction=direction, market_cutoff=market_cutoff,
                                       decision_at=decision_at, finding=finding, policy=self.inputs.policy)


# ---- the walk and the window's document -----------------------------------------------------------------------------------

def run_relative_review(inputs: RelativeInputs, *, contracts, quotes, spots, session_date: date, cutoff: datetime,
                        input_policy, o1_sources, rest_sources, rest_state: Mapping, activity: Mapping,
                        screen: Callable, evaluate: Callable, today: Mapping, w2_policy, guard: Callable | None = None,
                        decision_at: datetime | None = None, clock: Callable[[], float] = time.monotonic) -> dict:
    """The producer's hook (inside `guard()`, the caller's savepoint): the RELATIVE variants through the producer's
    own screen and evaluate (`run_variants`), one document. Never raises."""
    from contextlib import nullcontext

    from .advanced_options_o3_activity_policy import run_variants, variant_document

    policy = inputs.policy
    started = clock()
    document = {"contract": VERSION, "status": "RECORDED", "mode": RecordMode.RECORD.value, "applied": False,
                "execution_permission": False, "policy": policy.version, "policy_sha256": policy.sha256,
                "baseline": policy.baseline_file, "session": str(session_date), "cutoff": cutoff.isoformat(),
                "budget_ms": policy.budget_ms, "trail": inputs.brief(), "activity": dict(activity),
                "rest_sources": dict(rest_state)}
    try:
        judge = RelativeJudge(inputs, contracts=contracts, spots=spots, decision_at=decision_at or cutoff)
        walk_policy = replace(w2_policy, budget_ms=policy.budget_ms, keep=policy.keep)
        with (guard or nullcontext)():
            results = run_variants(policy.variants, contracts=contracts, quotes=quotes, spots=spots,
                                   session_date=session_date, cutoff=cutoff, input_policy=input_policy,
                                   o1_sources=o1_sources, rest_sources=rest_sources, screen=screen, evaluate=evaluate,
                                   seed={}, today=today, policy=walk_policy, decision_at=decision_at, clock=clock,
                                   relative=judge)
        variants_out, items = [], []
        by_ticker = {getattr(source, "contract_ticker", None): verdict for source, verdict in judge.verdicts()}
        for result in results:
            summary, found = variant_document(result, session_date=session_date, cutoff=cutoff)
            variants_out.append(summary)
            for item in found:
                verdict = by_ticker.get(item.get("activity"))
                leg = ("SHORT" if item.get("activity") == item.get("short")
                       else "LONG" if item.get("activity") == item.get("long") else None)
                items.append({**item, "activity_leg": leg, "relative": None if verdict is None else verdict.brief()})
        document.update(variants=variants_out, items=items, would_select=len(items),
                        verdicts=dict(sorted(judge.counts.items())))
    except Exception as error:  # noqa: BLE001 - RECORD never fails the producer
        document.update(status="RECORD_FAILED", reason=f"{type(error).__name__}: {error}"[:200])
    document["seconds"] = round(clock() - started, 3)
    return document


def failed_document(reason: str, *, policy: RelativePolicy | None, cutoff: datetime | None) -> dict:
    return {"contract": VERSION, "status": "RECORD_FAILED", "mode": RecordMode.RECORD.value, "applied": False,
            "reason": str(reason)[:200], "policy": None if policy is None else policy.version,
            "policy_sha256": None if policy is None else policy.sha256,
            "cutoff": None if cutoff is None else cutoff.isoformat()}


def emit_relative_line(document: Mapping | None, *, listed: int, emit: Callable | None = None) -> bool:
    """`O3_RELATIVE_ACTIVITY_RECORD` (the producer's line, under 15,000 bytes). Never raises."""
    if document is None:
        return False
    try:
        from .advanced_options_o3_activity_policy import _public_items, render_line

        public = dict(document)
        if isinstance(public.get("items"), list):
            public["items"] = _public_items(public["items"], listed)
        if emit is not None:
            emit(EVENT, public)
        else:
            print(render_line(EVENT, public), file=sys.stderr, flush=True)
        return True
    except Exception:  # noqa: BLE001
        return False


__all__ = [
    "EVENT", "KIND_RELATIVE", "RecordMode", "RelativeActivityFinding", "RelativeInputs", "RelativeJudge",
    "RelativePolicy", "RelativeTrendDecision", "RelativeVerdict", "SETTING", "emit_relative_line", "failed_document",
    "load_policy", "log_o3_relative_activity_setting", "policy_from_document", "prepare_o3_relative_activity",
    "read_relative_inputs_cursor", "read_trailing_cursor", "relative_activity_mode", "relative_activity_on", "relative_finding",
    "relative_plan", "relative_trend_decision", "relative_verdict", "run_relative_review", "selector_parts",
    "trail_points", "trailing_from_points",
]
