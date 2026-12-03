#!/usr/bin/env python3
"""Backfill reconstructed Treasury curves needed by settlement-IV research."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys


BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))
from dotenv import load_dotenv
load_dotenv(BACKEND_DIR / ".env")

from http_client import get_session  # noqa: E402
from options.model_inputs import (  # noqa: E402
    TREASURY_CURVE_URL,
    TREASURY_YIELD_XML_URL,
    parse_treasury_curve,
    parse_treasury_yield_xml,
)
from options.repositories.model_inputs import OptionModelInputRepository  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-year", type=int, default=2024)
    parser.add_argument("--end-year", type=int, default=datetime.now().year)
    parser.add_argument("--apply", action="store_true")
    # r206 (Dec 3 2026): the yearly Atom feed answers HTTP 404 + HTML; yield-xml reads the weekly rolling
    # yield.xml (the current week only; the year arguments are ignored). Dry run unless --apply.
    parser.add_argument("--feed", choices=("atom", "yield-xml"), default="atom")
    args = parser.parse_args()
    if args.end_year < args.start_year:
        raise ValueError("end year must not precede start year")
    observed_at = datetime.now(timezone.utc)
    rows = []
    if args.feed == "yield-xml":
        response = get_session().get(TREASURY_YIELD_XML_URL, timeout=(5, 30))
        response.raise_for_status()
        rows.extend(parse_treasury_yield_xml(response.text, received_at=observed_at))
    for year in (range(args.start_year, args.end_year + 1) if args.feed == "atom" else ()):
        response = get_session().get(
            TREASURY_CURVE_URL.format(year=year), timeout=(5, 30)
        )
        response.raise_for_status()
        rows.extend(parse_treasury_curve(response.text, received_at=observed_at))
    inserted = OptionModelInputRepository().persist_rates(rows) if args.apply else 0
    print({
        "feed": args.feed,
        "years": args.end_year - args.start_year + 1 if args.feed == "atom" else 0,
        "rate_dates": sorted({row.rate_date.isoformat() for row in rows}),
        "observations": len(rows),
        "inserted": inserted,
        "mode": "APPLY" if args.apply else "DRY_RUN",
    })
    return 0


if __name__ == "__main__":
    raise SystemExit(main())