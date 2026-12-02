"""G106 RB8 (W11): replay the selector's RELATIVE_ACTIVITY route on recorded sessions with the legacy baseline and RB's
own baseline side by side. READ ONLY (stored chain observations; no provider, no write).

Per session: every contract and capture where the contract traded in the newest interval, outside the session's bound
set (the cohort's slot members, when the copy still has them), with the profile's minimum activity now: the trailing 15
minutes as the live selector computes them, then the route's verdict (PASS / FAIL / UNAVAILABLE) with the legacy file
(policy minimum, 10 sessions), the own file in-sample (its provisional minimum and the policy minimum) and, when given,
a leave-one-session-out own file (the session itself excluded). `--live-lines`: the scheduler's recorded
OPTIONS_BROAD_SCAN_RECORD lines of one session, to check the reconstruction against what the live route counted.

    python -B scripts/replay_options_relative_baseline.py --dsn-file <app dsn> --session 2026-12-01 \
        --own <own.json> [--loso <own without that session.json>] [--live-lines <scheduler lines>]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from realtime.contracts import canonical_sha256  # noqa: E402
from realtime.options_broad_scan import MEMBERS_SQL  # noqa: E402
from realtime.options_broad_selector import (  # noqa: E402
    POLICY_PATH, Baseline, _passes, load_baseline, load_policy,
)
from realtime.options_relative_baseline import (  # noqa: E402
    FAIL, PASS, UNAVAILABLE, Capture, relative_verdict, trailing_points,
)

sys.path.insert(0, str(BACKEND / "scripts"))
from build_options_relative_baseline import OBSERVATION_COLUMNS, _observation  # noqa: E402


def _own(path: str | None):
    if not path:
        return None, None
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    return Baseline(document, file_sha256=canonical_sha256(document)), document


def live_counts(path: str, session: str) -> dict:
    totals, matched, windows = {}, 0, 0
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            if not line.startswith("OPTIONS_BROAD_SCAN_RECORD "):
                continue
            document = json.loads(line.split(" ", 1)[1])
            if document.get("session") != session:
                continue
            windows += 1
            for key, value in (document.get("relative_inputs") or {}).items():
                totals[key] = totals.get(key, 0) + int(value)
            matched += int(document["routes"]["RELATIVE_ACTIVITY"]["matched"])
    return {"windows": windows, "relative_inputs": dict(sorted(totals.items())), "matched": matched}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn-file", required=True)
    parser.add_argument("--role", default=os.environ.get("REALTIME_V2_ROLE_PREFIX", "stocks_realtime_v2") + "_app")
    parser.add_argument("--session", required=True)
    parser.add_argument("--own", required=True)
    parser.add_argument("--loso", default=None)
    parser.add_argument("--live-lines", default=None)
    args = parser.parse_args(argv)

    import psycopg2
    from psycopg2 import sql

    started = time.monotonic()
    session_date = date.fromisoformat(args.session)
    policy = load_policy(POLICY_PATH)
    legacy = load_baseline(policy)
    own, own_document = _own(args.own)
    loso, loso_document = _own(args.loso)
    provisional = int(own_document.get("minimum_sessions_provisional") or 3)
    variants = {"legacy@10": (legacy, policy.minimum_sessions), f"own@{provisional}": (own, provisional),
                "own@10": (own, policy.minimum_sessions)}
    if loso is not None:
        variants.update({f"own_loso@{provisional}": (loso, provisional), "own_loso@2": (loso, 2)})
    counts = {name: {PASS: 0, FAIL: 0, UNAVAILABLE: 0, "kinds": {}} for name in variants}
    inputs: dict[str, int] = {}
    cross: dict[str, int] = {}
    by_name: dict[str, dict] = {}
    skipped_bound = 0
    connection = psycopg2.connect(Path(args.dsn_file).read_text(encoding="utf-8").strip())
    try:
        connection.set_session(readonly=True, autocommit=False)
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(args.role)))
            cursor.execute("SET LOCAL statement_timeout = '600s'")
            cursor.execute("SELECT DISTINCT cohort_id::text FROM rt.option_flow_events WHERE session_date=%s",
                           (session_date,))
            cohorts = [row[0] for row in cursor.fetchall()]
            bound = set()
            for cohort in cohorts:
                cursor.execute(MEMBERS_SQL, (cohort,))
                bound |= {str(row[0]).strip().upper() for row in cursor.fetchall()}
            cursor.execute("SELECT DISTINCT underlying FROM rt.option_breadth_captures WHERE session_date=%s "
                           "ORDER BY 1", (session_date,))
            underlyings = [row[0] for row in cursor.fetchall()]
            for underlying in underlyings:
                cursor.execute("SELECT observed_at,state FROM rt.option_breadth_captures WHERE session_date=%s AND "
                               "underlying=%s ORDER BY observed_at", (session_date, underlying))
                captures = [Capture(row[0], row[1]) for row in cursor.fetchall()]
                cursor.execute(f"SELECT {','.join(OBSERVATION_COLUMNS)} FROM rt.option_breadth_observations "
                               "WHERE session_date=%s AND underlying=%s", (session_date, underlying))
                rows = [_observation(dict(zip(OBSERVATION_COLUMNS, row))) for row in cursor.fetchall()]
                for current, change, trailing in trailing_points(rows, captures, session_date=session_date,
                                                                 policy=policy):
                    if current.contract_ticker.upper() in bound:
                        skipped_bound += 1
                        continue
                    dte = (current.expiration_date - session_date).days
                    profile = policy.profile_of(current.underlying, dte)
                    premium = None if change.estimated_premium is None else float(change.estimated_premium)
                    if not _passes(change.volume, premium, change.premium_basis, profile.minimum_volume,
                                   profile.minimum_premium, policy):
                        continue
                    inputs["minimum_activity"] = inputs.get("minimum_activity", 0) + 1
                    if trailing.state != "OK":
                        inputs[trailing.state] = inputs.get(trailing.state, 0) + 1
                        continue
                    name = by_name.setdefault(current.underlying.upper(), {key: [0, 0] for key in variants})
                    verdicts = {}
                    for key, (baseline, minimum) in variants.items():
                        verdict, bucket = relative_verdict(change, trailing, policy=policy, baseline=baseline,
                                                           session_date=session_date, minimum_sessions=minimum)
                        verdicts[key] = verdict
                        counts[key][verdict] += 1
                        kind = "UNAVAILABLE" if bucket is None else bucket["kind"]
                        counts[key]["kinds"][kind] = counts[key]["kinds"].get(kind, 0) + 1
                        name[key][0] += verdict != UNAVAILABLE
                        name[key][1] += verdict == PASS
                    pair = f"{verdicts['legacy@10']}/{verdicts[f'own@{provisional}']}"
                    cross[pair] = cross.get(pair, 0) + 1
        connection.rollback()
    finally:
        connection.close()
    evaluated = sum(counts["legacy@10"][key] for key in (PASS, FAIL, UNAVAILABLE))
    report = {
        "session": args.session, "own": {"file_sha256": None if own is None else own.file_sha256,
                                         "sessions": own_document["source"]["sessions"]},
        "loso": None if loso is None else {"file_sha256": loso.file_sha256,
                                           "sessions": loso_document["source"]["sessions"]},
        "bound_excluded": {"cohorts": len(cohorts), "bound_contracts": len(bound), "rows_skipped": skipped_bound},
        "inputs": dict(sorted(inputs.items())), "evaluated": evaluated,
        "verdicts": counts, "cross_legacy_own": dict(sorted(cross.items())),
        "names": {"total": len(by_name),
                  "available": {key: sum(1 for values in by_name.values() if values[key][0]) for key in variants}},
        "by_name": {name: {key: values[key] for key in variants} for name, values in sorted(by_name.items())},
        "by_name_columns": "per variant [available, pass]",
        "seconds": round(time.monotonic() - started, 1),
    }
    if args.live_lines:
        report["live"] = live_counts(args.live_lines, args.session)
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
