"""G106 H2 operator tool: build one closed session's Options research datasets (offline, read-only).

Datasets, layout, classification and safety: `realtime/options_research_datasets.py`. Nothing here writes to the
database or the journal: the journal is opened read-only (mode=ro, query_only) and the database session is read-only
(default_transaction_read_only=on). Output: Parquet when pyarrow is importable, else gzip JSONL with the same columns.

    # after the close (>= close + 20 min, and after the H1 daily close snapshot), journal volume mounted read-only:
    python scripts/build_options_research_datasets.py --session 2026-11-19 --output-root /research/options \
        [--chain-copies /evidence/rest-enrich-20261119/chains] [--validate-flow-events]
    # journal-only replay of a given file, no database (trades + nbbo_1m; chain datasets SKIPPED):
    python scripts/build_options_research_datasets.py --session 2026-11-19 --output-root /tmp/replay --no-db \
        --journal /var/lib/realtime-v2-advanced/options-acquisition/<generation>/options.sqlite

Prints one `OPTIONS_RESEARCH_BUILD {json}` line (and `OPTIONS_RESEARCH_VALIDATION {json}` with --validate-flow-events).
Exit codes: 0 BUILT or ALREADY_BUILT (the same build is there); 2 NOT_READY (session open, no journal, no daily
close yet: run again later); 3 REFUSED_DIFFERENT_BUILD (another build of the session exists; never overwritten);
1 failure.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from realtime.options_research_datasets import (  # noqa: E402
    DEFAULT_JOURNAL_ROOT,
    BuildRequest,
    DifferentBuildExists,
    InputNotReady,
    ResearchDatabase,
    build_session,
    manifest_path,
    validate_against_flow_events,
)

DEFAULT_DSN_FILE = "/run/secrets/realtime_v2_app_dsn"
DEFAULT_ROLE = "stocks_realtime_v2_app"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--session", required=True, type=date.fromisoformat)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--journal", action="append", type=Path, default=[],
                        help="journal file(s) in order; default: the session's Options stream sessions in the database")
    parser.add_argument("--journal-root", type=Path, default=DEFAULT_JOURNAL_ROOT)
    parser.add_argument("--normalizer-version", default=None)
    parser.add_argument("--chain-copies", type=Path, default=None,
                        help="per-capture chain copies (chains/<HHMM>/<UNDERLYING>.csv.gz)")
    parser.add_argument("--dsn-file", default=DEFAULT_DSN_FILE)
    parser.add_argument("--role", default=DEFAULT_ROLE, help="role to SET (empty: the login role, test databases only)")
    parser.add_argument("--no-db", action="store_true", help="journal datasets only (needs --journal)")
    parser.add_argument("--format", choices=("auto", "parquet", "jsonl"), default="auto")
    parser.add_argument("--allow-missing-daily", action="store_true")
    parser.add_argument("--allow-open-session", action="store_true", help="tests and replays only")
    parser.add_argument("--keep-staging", action="store_true")
    parser.add_argument("--validate-flow-events", action="store_true",
                        help="compare the build's prints with the flow role's stored prints (read-only)")
    args = parser.parse_args(argv)
    if args.no_db and not args.journal:
        parser.error("--no-db needs --journal")
    if args.no_db and args.validate_flow_events:
        parser.error("--validate-flow-events needs the database")
    return args


def _line(event: str, document: dict) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, separators=(',', ':'), default=str)}", flush=True)


def _summary(result) -> dict:
    manifest = result.manifest
    return {
        "status": result.status,
        "session_date": manifest["session_date"],
        "build_identity": manifest["build_identity"],
        "format": manifest["format"],
        "manifest": str(result.manifest_path),
        "datasets": {name: {"status": item["status"], "rows": item["rows"], "bytes": item["bytes"],
                            "files": len(item["files"])}
                     for name, item in manifest["datasets"].items()},
        "seconds": manifest["build"]["seconds"],
        "phases": manifest["build"]["phases"],
        "peak_rss_mb": manifest["build"]["peak_rss_mb"],
    }


def main(argv=None) -> int:
    args = parse_args(argv)
    db = None
    try:
        if not args.no_db:
            db = ResearchDatabase.connect(args.dsn_file, role=args.role or None)
        request = BuildRequest(
            session_date=args.session, output_root=args.output_root, journals=tuple(args.journal),
            chain_copies=args.chain_copies, fmt=args.format,
            require_daily=not args.allow_missing_daily, allow_open_session=args.allow_open_session,
            keep_staging=args.keep_staging, normalizer_version=args.normalizer_version,
            journal_root=args.journal_root)
        result = build_session(request, db=db, now=datetime.now(timezone.utc),
                               log=lambda message: print(message, file=sys.stderr, flush=True))
        _line("OPTIONS_RESEARCH_BUILD", _summary(result))
        if args.validate_flow_events:
            published = json.loads(manifest_path(args.output_root, args.session).read_text(encoding="utf-8"))
            _line("OPTIONS_RESEARCH_VALIDATION",
                  {"session_date": args.session.isoformat(),
                   **validate_against_flow_events(args.output_root, published, db)})
        return 0
    except InputNotReady as error:
        _line("OPTIONS_RESEARCH_BUILD", {"status": "NOT_READY", "session_date": args.session.isoformat(),
                                         "reason": str(error)})
        return 2
    except DifferentBuildExists as error:
        _line("OPTIONS_RESEARCH_BUILD", {"status": "REFUSED_DIFFERENT_BUILD",
                                         "session_date": args.session.isoformat(), "reason": str(error)})
        return 3
    finally:
        if db is not None:
            db.close()


if __name__ == "__main__":
    raise SystemExit(main())
