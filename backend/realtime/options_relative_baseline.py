"""G106 RB8 (W11, Dec 2 2026): RB's own relative-activity baseline, built from the recorded chain observations, and a
RECORD comparison against the legacy baseline for the selector's RELATIVE_ACTIVITY route (RB2b).

Design: docs/g106/G106_REST_BREADTH_DESIGN_20261124.md section 3.2.1 ("RB's own baseline needs 10-20 sessions of
observations first"). Work item: rollout/options-work-items-20261201/WORK_ITEMS.md W11.

Why: the route's baseline today is c6's legacy file (`rb_relative_baseline_legacy_v1.json`: 28 sessions Sep 8 - Oct 29
from the legacy delayed pipeline, 12 of today's 25 Options names; a name without history is BASELINE_UNAVAILABLE).

What the own baseline measures: exactly what the route tests. For every contract and capture where the contract traded
in the newest interval (the route's "activity now"), the trailing 15 minutes the live selector computes
(`options_broad_selector.trailing_activity`: volume and VWAP-difference premium over the capture span 780-1,020 s back,
scaled to 900 s, nothing before the session's first 15 minutes), reconstructed from `rt.option_breadth_observations`
(a row only when the day block changed; an unchanged contract's state at a capture is its newest earlier row) and the
underlying's captures (`rt.option_breadth_captures`, COMPLETE / PARTIAL). The legacy file instead scaled single
5-30 minute intervals to 15 minutes. Buckets are the selector's own keys (`Baseline.bucket`): delta (underlying,
call / put, 30-minute New York slot of the trailing midpoint, DTE group, |delta| bin), moneyness, and the profile-pooled
table. Per bucket: sessions, samples, traded volume, and the median / p95 / p99 of V15 and of P15 (P15 over the
samples whose premium has the VWAP-difference basis, the only basis the route's premium test accepts). Percentiles are
linear (numpy's default, as the legacy build). The name scale for the pooled table is the median of the name's daily
traded option volume over the sessions of `rt.option_breadth_daily` (contracts last traded that session).

Accumulation: the relations are kept 14 calendar days (about 10 sessions), so the job keeps one deterministic sample
file per session (`samples_<session>.csv.gz`, written once, never overwritten) and builds the baseline from every sample
file it has. A session in the database without a file gets one; a file whose session has expired keeps counting.

PROVISIONAL: a baseline with fewer than `DESIGN_MINIMUM_SESSIONS` (10) sessions says so (`provisional: true`, the
coverage per name, the date the minimum is expected) and carries `minimum_sessions_provisional`. The selector's policy
minimum (10 sessions per bucket) makes every bucket of a 4-session file unavailable, so the RECORD comparison reports
the own baseline at the policy minimum AND at the provisional minimum.

Switch `REALTIME_V3_OPTIONS_RELATIVE_BASELINE` (Options scheduler, selector V2 only):
| OFF (default, unset, blank) | nothing: the own file is not read, no key on any line (r204-base exactly) |
| RECORD | the own file (pinned: name and canonical sha256 below) is read at start; every window's
           OPTIONS_BROAD_SCAN_RECORD line gets `relative_baseline_compare`: for each contract the route evaluated, the
           legacy and the own verdicts (PASS / FAIL / UNAVAILABLE) side by side, by name. The route itself, its mode,
           the candidates and the requests are unchanged |
| ON | REFUSED at start (designed, not accepted): ON would make the route read the own baseline instead of the legacy;
       it waits for >= 10 sessions, a RECORD comparison and the user's yes |
Anything else, or an own file whose content is not the pinned one, stops the scheduler at start.
"""
from __future__ import annotations

import bisect
import csv
import gzip
import io
import json
import math
import os
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from .contracts import canonical_sha256

RELATIVE_BASELINE_SETTING = "REALTIME_V3_OPTIONS_RELATIVE_BASELINE"
OWN_VERSION = "rb_relative_baseline_own_v1"
OWN_BASELINE_FILE = "rb_relative_baseline_own_v1.json"
# The canonical sha256 (contracts.canonical_sha256 of the parsed file) of the shipped own file. A rebuilt file is a new
# pin (a new image), like the legacy file's pin in the selector policy.
OWN_BASELINE_SHA256 = "e7c0d48f3c674f69fe86faac51304f193282d904106d5ca10fa0f3f12e472800"
DESIGN_MINIMUM_SESSIONS = 10
PROVISIONAL_MINIMUM_SESSIONS = 3
SAMPLE_VERSION = "rb-relative-samples-v1"
SAMPLE_COLUMNS = ("session", "underlying", "contract_type", "slot", "dte_group", "delta_bin", "mny_bin", "profile",
                  "contract_ticker", "observed_at", "seconds", "volume", "v15", "p15", "p15_basis")
STATS_COLUMNS = ("sessions", "n", "volume", "v15_median", "v15_p95", "v15_p99", "p15_p99", "p15_median", "p15_p95")
PASS, FAIL, UNAVAILABLE = "PASS", "FAIL", "UNAVAILABLE"
LISTED = 12


# ---- the switch ------------------------------------------------------------------------------------------------------

def parse_relative_baseline_mode(raw: object) -> str:
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{RELATIVE_BASELINE_SETTING} must be OFF or RECORD, not {raw!r}")
    value = (raw or "").strip().upper() or "OFF"
    if value == "ON":
        raise ValueError(
            f"{RELATIVE_BASELINE_SETTING}=ON is not accepted yet: the own baseline is PROVISIONAL until it has "
            f"{DESIGN_MINIMUM_SESSIONS} sessions and a RECORD comparison, then the user decides (set OFF or RECORD)")
    if value not in ("OFF", "RECORD"):
        raise ValueError(f"{RELATIVE_BASELINE_SETTING} must be OFF or RECORD, not {raw!r}")
    return value


def relative_baseline_mode(environ: Mapping[str, str] | None = None) -> str:
    return parse_relative_baseline_mode((os.environ if environ is None else environ).get(RELATIVE_BASELINE_SETTING))


# ---- statistics (pure) -----------------------------------------------------------------------------------------------

def quantile(ordered: Sequence[float], q: float) -> float:
    """Linear interpolation between closest ranks (numpy / pandas default) on an ascending sequence."""
    if not ordered:
        return 0.0
    position = (len(ordered) - 1) * q
    low, high = math.floor(position), math.ceil(position)
    return float(ordered[low] + (ordered[high] - ordered[low]) * (position - low))


def bucket_stats(samples: Sequence[Mapping]) -> list:
    """[sessions, n, volume, v15 median / p95 / p99, p15 p99 / median / p95] (the legacy file's columns)."""
    v15 = sorted(float(item["v15"]) for item in samples)
    p15 = sorted(float(item["p15"]) for item in samples if item.get("p15") not in (None, ""))
    return [len({item["session"] for item in samples}), len(samples), int(sum(int(item["volume"]) for item in samples)),
            round(quantile(v15, 0.5), 1), round(quantile(v15, 0.95), 1), round(quantile(v15, 0.99), 1),
            round(quantile(p15, 0.99)), round(quantile(p15, 0.5)), round(quantile(p15, 0.95))]


# ---- samples from the stored observations (pure) ---------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Capture:
    observed_at: datetime
    state: str


def _trail_start(captures: Sequence[datetime], now: datetime, low: int, high: int, target: int) -> datetime | None:
    """The capture the live trail would start from: span [low, high] seconds back, the closest to `target`."""
    best = None
    for at in captures:
        seconds = (now - at).total_seconds()
        if low <= seconds <= high and (
                best is None or abs(seconds - target) < abs((now - best).total_seconds() - target)):
            best = at
    return best


def trailing_points(observations: Sequence, captures: Sequence[Capture], *, session_date: date, policy,
                    reasons: dict | None = None) -> Iterable[tuple]:
    """(observation, change, trailing) for every stored row whose contract traded in the newest interval (change OK,
    volume > 0), with the trailing 15 minutes the live selector would compute at that capture (any state). The
    reconstruction: a contract's state at a capture is its newest stored row at or before it; its previous
    observation is that state at the underlying's previous capture. `reasons` counts the rows that gave none."""
    from .options_broad_scan import DELTA_OK, contract_change, session_day_volume
    from .options_broad_selector import TrailPoint, trailing_activity

    reasons = {} if reasons is None else reasons
    times = sorted({capture.observed_at for capture in captures if capture.state in ("COMPLETE", "PARTIAL")})
    if not times:
        reasons["NO_CAPTURES"] = reasons.get("NO_CAPTURES", 0) + len(observations)
        return
    low, high = policy.span_seconds
    by_contract: dict[str, list] = {}
    for item in observations:
        by_contract.setdefault(item.contract_ticker, []).append(item)
    for ticker in sorted(by_contract):
        rows = sorted(by_contract[ticker], key=lambda item: item.observed_at)
        row_times = [item.observed_at for item in rows]
        for index, current in enumerate(rows):
            at = current.observed_at
            position = bisect.bisect_left(times, at)
            if index == 0:
                change = contract_change(current, None, session_date, first_capture=position == 0)
            else:
                previous_capture = times[position - 1] if position > 0 else rows[index - 1].observed_at
                change = contract_change(current, replace(rows[index - 1], observed_at=previous_capture),
                                         session_date)
            if change.state != DELTA_OK or not change.volume:
                key = "NO_CHANGE" if change.state == DELTA_OK else f"CHANGE_{change.state}"
                reasons[key] = reasons.get(key, 0) + 1
                continue
            start = _trail_start(times[max(0, position - 8):position], at, low, high, policy.trailing_seconds)
            state_index = None if start is None else bisect.bisect_right(row_times, start) - 1
            points = []
            if state_index is not None and state_index >= 0:
                before = rows[state_index]
                volume, state = session_day_volume(before, session_date)
                points.append(TrailPoint(start, None if state == "UNKNOWN" else volume, before.day_vwap))
            volume, state = session_day_volume(current, session_date)
            points.append(TrailPoint(at, None if state == "UNKNOWN" else volume, current.day_vwap))
            yield current, change, trailing_activity(points, policy=policy, session_date=session_date,
                                                     mid=current.mid, last=current.last_trade_price)


def session_samples(observations: Sequence, captures: Sequence[Capture], *, session_date: date,
                    policy) -> tuple[list, dict]:
    """One underlying's samples for one session, and why rows gave none. `observations`: that underlying's stored rows
    (`options_broad_scan.Observation`), any order; `captures`: its captures. A sample = a row whose contract traded in
    the newest interval (change OK, volume > 0) with the trailing 15 minutes available, as the live selector computes
    them."""
    from .options_broad_scan import PREMIUM_VWAP, dte_group
    from .options_broad_selector import delta_bin, moneyness_bin, slot_of

    reasons: dict[str, int] = {}
    samples = []
    for current, change, trailing in trailing_points(observations, captures, session_date=session_date,
                                                      policy=policy, reasons=reasons):
        if trailing.state != "OK":
            reasons[f"TRAIL_{trailing.state}"] = reasons.get(f"TRAIL_{trailing.state}", 0) + 1
            continue
        at = current.observed_at
        dte = (current.expiration_date - session_date).days
        kind = current.contract_type.upper()
        samples.append({
            "session": session_date.isoformat(), "underlying": current.underlying.upper(), "contract_type": kind,
            "slot": slot_of(at - timedelta(seconds=(trailing.seconds or 0) / 2)), "dte_group": dte_group(dte),
            "delta_bin": delta_bin(None if current.delta is None else float(current.delta)) or "NONE",
            "mny_bin": moneyness_bin(kind, current.strike_price, current.underlying_price) or "NONE",
            "profile": policy.profile_of(current.underlying, dte).name, "contract_ticker": current.contract_ticker,
            "observed_at": at.isoformat(), "seconds": round(float(trailing.seconds), 3),
            "volume": int(change.volume), "v15": round(float(trailing.volume), 3),
            "p15": None if trailing.premium is None or trailing.premium_basis != PREMIUM_VWAP
            else round(float(trailing.premium), 2),
            "p15_basis": trailing.premium_basis,
        })
    return samples, reasons


def write_samples(path: Path, samples: Sequence[Mapping]) -> str:
    """One session's samples as a deterministic gzip CSV (sorted rows, mtime 0); returns its sha256."""
    import hashlib

    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow((SAMPLE_VERSION,) + SAMPLE_COLUMNS)
    for item in sorted(samples, key=lambda row: (row["underlying"], row["contract_ticker"], row["observed_at"])):
        writer.writerow(("",) + tuple("" if item.get(name) is None else item[name] for name in SAMPLE_COLUMNS))
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0, filename="") as handle:
        handle.write(text.getvalue().encode("utf-8"))
    path.write_bytes(buffer.getvalue())
    return hashlib.sha256(buffer.getvalue()).hexdigest()


def read_samples(path: Path) -> list[dict]:
    with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        if header[0] != SAMPLE_VERSION or tuple(header[1:]) != SAMPLE_COLUMNS:
            raise ValueError(f"{path.name}: not a {SAMPLE_VERSION} sample file")
        rows = []
        for values in reader:
            item = dict(zip(SAMPLE_COLUMNS, values[1:]))
            item["volume"], item["v15"] = int(item["volume"]), float(item["v15"])
            item["p15"] = None if item["p15"] == "" else float(item["p15"])
            rows.append(item)
    return rows


# ---- the baseline document (pure) ------------------------------------------------------------------------------------

def _table(samples: Sequence[Mapping], key: Sequence[str]) -> dict:
    grouped: dict[tuple, list] = {}
    for item in samples:
        grouped.setdefault(tuple(item[name] for name in key), []).append(item)
    rows = [list(group) + bucket_stats(items) for group, items in sorted(grouped.items())]
    return {"key": list(key), "columns": list(key) + list(STATS_COLUMNS), "rows": rows}


def expected_minimum_session(sessions: Sequence[str], *, minimum: int, holidays: Iterable[date] = ()) -> str | None:
    """The session on which `minimum` sessions are reached, counting weekdays after the newest (not holidays)."""
    have = sorted(set(sessions))
    if len(have) >= minimum:
        return have[minimum - 1]
    if not have:
        return None
    day, closed, count = date.fromisoformat(have[-1]), set(holidays), len(have)
    while count < minimum:
        day += timedelta(days=1)
        if day.weekday() < 5 and day not in closed:
            count += 1
    return day.isoformat()


NYSE_HOLIDAYS_2026_27 = (date(2026, 11, 26), date(2026, 12, 25), date(2027, 1, 1), date(2027, 1, 18))


def build_document(samples: Sequence[Mapping], *, name_volume: Mapping[str, float], etf_names: Iterable[str],
                   names: Iterable[str], sample_files: Mapping[str, str], daily_sessions: Sequence[str],
                   excluded_sessions: Iterable[str] = ()) -> dict:
    """The own baseline in the legacy file's shape (the selector's `Baseline` loads it unchanged), plus its coverage
    and the PROVISIONAL flag. Deterministic for the same samples."""
    sessions = sorted({item["session"] for item in samples})
    wanted = sorted({str(name).upper() for name in names})
    per_name = {}
    for name in wanted:
        own = [item for item in samples if item["underlying"] == name]
        per_name[name] = {"sessions": len({item["session"] for item in own}), "samples": len(own)}
    content = {
        "version": OWN_VERSION,
        "provisional": len(sessions) < DESIGN_MINIMUM_SESSIONS,
        "minimum_sessions_design": DESIGN_MINIMUM_SESSIONS,
        "minimum_sessions_provisional": PROVISIONAL_MINIMUM_SESSIONS,
        "minimum_expected_session": expected_minimum_session(sessions, minimum=DESIGN_MINIMUM_SESSIONS,
                                                             holidays=NYSE_HOLIDAYS_2026_27),
        "source": {"relations": ["rt.option_breadth_observations", "rt.option_breadth_captures",
                                 "rt.option_breadth_daily (name scale)"],
                   "sessions": sessions, "excluded_sessions": sorted(set(excluded_sessions)),
                   "sample_files": dict(sorted(sample_files.items())), "daily_sessions": sorted(daily_sessions),
                   "names": wanted},
        "coverage": {"names": len(wanted),
                     "names_with_samples": sum(1 for value in per_name.values() if value["samples"]),
                     "per_name": per_name},
        "method": {
            "measure": "the live selector's trailing 15 minutes (options_broad_selector.trailing_activity): volume and "
                       "VWAP-difference premium over the capture 780-1,020 s back, scaled to 900 s, at every capture "
                       "where the contract traded in the newest interval; none in the session's first 15 minutes",
            "reconstruction": "rt.option_breadth_observations rows (stored when the day block changed) forward-filled "
                              "over the underlying's COMPLETE / PARTIAL captures; contract_change as live",
            "p15": "samples with the VWAP_DIFFERENCE basis only (the route's qualifying basis)",
            "percentiles": "linear interpolation (numpy default)",
            "slot": "30-minute New York slot of the trailing window's midpoint (the live lookup's slot)",
            "dte_groups": "options_broad_scan.dte_group", "delta_bins_abs_delta": "options_broad_selector.delta_bin",
            "moneyness_bins": "options_broad_selector.moneyness_bin",
            "etf_names": sorted({str(name).upper() for name in etf_names}),
            "name_scale": "median over rt.option_breadth_daily sessions of the name's summed day volume of contracts "
                          "last traded that session",
        },
        "name_median_daily_traded_volume": {name: int(round(value)) for name, value in sorted(name_volume.items())},
        "buckets_delta": _table(samples, ("underlying", "contract_type", "slot", "dte_group", "delta_bin")),
        "buckets_moneyness": _table(samples, ("underlying", "contract_type", "slot", "dte_group", "mny_bin")),
        "pooled_by_profile": _table(samples, ("profile", "contract_type", "slot", "dte_group", "delta_bin")),
    }
    content["content_sha256"] = canonical_sha256(content)
    return content


# ---- loading (the scheduler) -----------------------------------------------------------------------------------------

def load_own_baseline(directory: Path | str | None = None, *, file_name: str = OWN_BASELINE_FILE,
                      pinned_sha256: str | None = None):
    """The own baseline as the selector's `Baseline`, after checking its canonical sha256 against the pin."""
    from .options_broad_selector import POLICY_DIRECTORY, Baseline

    path = Path(POLICY_DIRECTORY if directory is None else directory) / file_name
    document = json.loads(path.read_text(encoding="utf-8"))
    digest = canonical_sha256(document)
    pinned = OWN_BASELINE_SHA256 if pinned_sha256 is None else pinned_sha256
    if digest != pinned:
        raise ValueError(f"relative baseline {file_name}: sha256 {digest} is not the pinned {pinned}")
    baseline = Baseline(document, file_sha256=digest)
    return baseline, document


# ---- the RECORD comparison (pure) ------------------------------------------------------------------------------------

def relative_verdict(change, trailing, *, policy, baseline, session_date: date,
                     minimum_sessions: int) -> tuple[str, dict | None]:
    """The RELATIVE_ACTIVITY rule for one contract against one baseline, exactly as `match_routes` applies it (same
    slot, group, delta, strike and spot, lookup order): PASS / FAIL / UNAVAILABLE and the bucket it used."""
    from .options_broad_scan import dte_group
    from .options_broad_selector import relative_test, slot_of

    observation = change.observation
    dte = (observation.expiration_date - session_date).days
    profile = policy.profile_of(observation.underlying, dte)
    bucket = None if baseline is None else baseline.bucket(
        underlying=observation.underlying, instrument_class=policy.instrument_class(observation.underlying),
        profile=profile.name, contract_type=observation.contract_type,
        slot=slot_of(observation.observed_at - timedelta(seconds=(trailing.seconds or 0) / 2)),
        group=dte_group(dte), delta=getattr(observation, "delta", None), strike=observation.strike_price,
        underlying_price=observation.underlying_price, lookup=policy.lookup, minimum_sessions=minimum_sessions)
    if bucket is None:
        return UNAVAILABLE, None
    passed, ratio = relative_test(trailing.volume, trailing.premium, trailing.premium_basis, bucket, policy)
    return (PASS if passed else FAIL), {"kind": bucket.kind, "sessions": bucket.sessions, "ratio": round(ratio, 3),
                                        "v15_level": round((bucket.v15_p99 if policy.test == "P99" else bucket.v15_p95)
                                                           * bucket.scale, 1)}


class RelativeBaselineCompare:
    """RECORD: the legacy and the own verdicts of the RELATIVE_ACTIVITY route, side by side (one per window)."""

    def __init__(self, own, document: Mapping, *, sha256: str) -> None:
        self.own = own
        self.version = str(document.get("version") or "")
        self.sha256 = sha256
        self.provisional = bool(document.get("provisional"))
        self.minimum_provisional = int(document.get("minimum_sessions_provisional") or PROVISIONAL_MINIMUM_SESSIONS)
        self.sessions = list((document.get("source") or {}).get("sessions") or ())

    def start_document(self) -> dict:
        return {"mode": "RECORD", "setting": RELATIVE_BASELINE_SETTING, "version": self.version,
                "file": OWN_BASELINE_FILE, "file_sha256": self.sha256, "provisional": self.provisional,
                "sessions": self.sessions, "minimum_sessions_provisional": self.minimum_provisional}

    def __call__(self, evaluated: Sequence[tuple], *, policy, legacy, session_date: date) -> dict:
        """`evaluated`: (change, trailing) of every contract the route evaluated this window (outside the bound set,
        activity now, trailing OK)."""
        from .options_broad_selector import _passes

        legacy_counts = {PASS: 0, FAIL: 0, UNAVAILABLE: 0}
        own_counts = {PASS: 0, FAIL: 0, UNAVAILABLE: 0}
        own_policy_counts = {PASS: 0, FAIL: 0, UNAVAILABLE: 0}
        cross: dict[str, int] = {}
        by_name: dict[str, list] = {}
        own_only, legacy_only = [], []
        considered = 0
        for change, trailing in evaluated:
            observation = change.observation
            dte = (observation.expiration_date - session_date).days
            profile = policy.profile_of(observation.underlying, dte)
            if not _passes(change.volume, None if change.estimated_premium is None else float(change.estimated_premium),
                           change.premium_basis, profile.minimum_volume, profile.minimum_premium, policy):
                continue
            considered += 1
            old, _old_bucket = relative_verdict(change, trailing, policy=policy, baseline=legacy,
                                                session_date=session_date, minimum_sessions=policy.minimum_sessions)
            new, new_bucket = relative_verdict(change, trailing, policy=policy, baseline=self.own,
                                               session_date=session_date, minimum_sessions=self.minimum_provisional)
            at_policy, _bucket = relative_verdict(change, trailing, policy=policy, baseline=self.own,
                                                  session_date=session_date, minimum_sessions=policy.minimum_sessions)
            legacy_counts[old] += 1
            own_counts[new] += 1
            own_policy_counts[at_policy] += 1
            cross[f"{old}/{new}"] = cross.get(f"{old}/{new}", 0) + 1
            name = by_name.setdefault(observation.underlying.upper(), [0, 0, 0, 0, 0])
            name[0] += 1
            name[1] += old != UNAVAILABLE
            name[2] += new != UNAVAILABLE
            name[3] += old == PASS
            name[4] += new == PASS
            entry = [observation.contract_ticker, round(float(trailing.volume or 0), 1),
                     None if new_bucket is None else new_bucket["v15_level"]]
            if new == PASS and old != PASS and len(own_only) < LISTED:
                own_only.append(entry + [old])
            if old == PASS and new != PASS and len(legacy_only) < LISTED:
                legacy_only.append(entry + [new])
        return {
            "mode": "RECORD", "own_version": self.version, "own_sha256": self.sha256, "provisional": self.provisional,
            "own_sessions": len(self.sessions), "minimum_sessions_policy": policy.minimum_sessions,
            "minimum_sessions_own": self.minimum_provisional, "evaluated": considered,
            "legacy": legacy_counts, "own": own_counts, "own_at_policy_minimum": own_policy_counts,
            "cross_legacy_own": dict(sorted(cross.items())),
            "by_name": {name: values for name, values in sorted(by_name.items())},
            "by_name_columns": ["evaluated", "legacy_available", "own_available", "legacy_pass", "own_pass"],
            "own_only_pass": own_only, "legacy_only_pass": legacy_only, "applied": False,
        }


def start_relative_baseline_compare(mode: str | None = None, *, directory: Path | str | None = None,
                                    pinned_sha256: str | None = None) -> RelativeBaselineCompare | None:
    """The scheduler's start (selector V2): None when OFF (nothing read); RECORD the comparison with the pinned own
    file (a missing or unpinned file raises: the service stops at start, like the legacy baseline)."""
    resolved = relative_baseline_mode() if mode is None else parse_relative_baseline_mode(mode)
    if resolved == "OFF":
        return None
    own, document = load_own_baseline(directory, pinned_sha256=pinned_sha256)
    return RelativeBaselineCompare(own, document, sha256=own.file_sha256)


__all__ = [
    "DESIGN_MINIMUM_SESSIONS", "OWN_BASELINE_FILE", "OWN_BASELINE_SHA256", "PROVISIONAL_MINIMUM_SESSIONS",
    "RELATIVE_BASELINE_SETTING", "RelativeBaselineCompare", "build_document", "bucket_stats", "Capture",
    "expected_minimum_session", "load_own_baseline", "parse_relative_baseline_mode", "quantile", "read_samples",
    "relative_baseline_mode", "relative_verdict", "session_samples", "start_relative_baseline_compare",
    "trailing_points",
    "write_samples",
]
