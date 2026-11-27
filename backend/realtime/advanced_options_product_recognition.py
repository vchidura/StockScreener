"""G106 A3 (Nov 25 2026): the v4 product of an Options underlying in a week with a holiday inside it.

`v4_product_kind` calls a name DAILY_EXPIRY when at least 4 listed expiries fall in DTE 0..6 (the policy's
`product_buckets.recognition`: index ETFs list one per session, so a holiday week still shows 4; single stocks with
Mon / Wed / Fri listings show 3). It counted `ShortExpiryEvidence.candidate_expiries`, which stops at DTE 5. In a normal
week DTE 0..5 always holds 4 sessions; with a holiday inside it holds 3, so SPY / QQQ / IWM became WEEKLY_EXPIRY and
lost their SAME_DAY / NEAR buckets (Nov 24: 13 same-day contracts through the leftover rounds only; Nov 25: none).
Sessions affected, from the XNYS calendar: Nov 24-25, Dec 22-24, Dec 29-31 2026, Jan 13-15, Feb 10-12, Mar 23-25 2027.

On the Options lifecycle (the preparation's allocation), permanent since switch batch 2 (Nov 27 2026; was
`REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION`, RECORD live from Nov 26; the key is ignored now, whatever its value): the
evidence carries the catalog's listed expiries to DTE 6 (in memory only), so the product test sees the window it was
written for, and one `OPTIONS_PRODUCT_RECOGNITION_RECORD` line per allocation names each name's product today and with
the listing to DTE 6 (`applied: true`, `mode: "ON"`, as the ON mode logged it).

No provider call, no new read (the catalog capture is already in memory), no payload change: the sealed allocation's
evidence is serialized without the new field, so a payload parses the same in every role. On a normal day the product
of every name is the same with and without the listing to DTE 6 (the line says `changed: []`). A non-v4 admission
profile does not run it.
"""
from __future__ import annotations

import json
import sys
from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import date

from .advanced_options_activity_momentum_c6 import (
    PRODUCT_RECOGNITION_MINIMUM_LISTED_EXPIRIES,
    PRODUCT_RECOGNITION_WINDOW_DAYS,
    listed_recognition_expiries,
    v4_product_kind,
)

PRODUCT_RECOGNITION_RECORD_EVENT = "OPTIONS_PRODUCT_RECOGNITION_RECORD"
PRODUCT_RECOGNITION_RECORD_FAILED_EVENT = "OPTIONS_PRODUCT_RECOGNITION_RECORD_FAILED"
PRODUCT_RECOGNITION_POLICY_VERSION = "options-product-recognition-v1"
# The record's `mode` (the value the ON mode wrote; kept so the line reads as before).
PRODUCT_RECOGNITION_MODE = "ON"
# One line per allocation; the Options universe is 25 names (each entry a few dates). Names beyond this are counted.
_NAME_LIMIT = 60


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}",
          file=sys.stderr, flush=True)


def product_recognition_document(
    *,
    session_date: date,
    underlyings: Iterable[str],
    candidates: Iterable[object],
    short_expiry_evidence: Iterable[object],
) -> dict[str, object]:
    """The record line's document: each name's product from the DTE 0..5 evidence alone and with the catalog's
    listing to DTE 6 (the recognition window, the one applied). Pure; reads only what the preparation holds in
    memory."""
    evidence = {row.underlying: row for row in short_expiry_evidence}
    listed = listed_recognition_expiries(candidates, session_date=session_date)
    names = sorted({str(value).upper() for value in underlyings})
    per_name: dict[str, dict[str, object]] = {}
    left_out = 0
    changed: list[str] = []
    daily = {"evidence": [], "window": []}
    for name in names:
        row = evidence.get(name)
        base = None if row is None else replace(row, recognition_expiries=())
        product_evidence = v4_product_kind(base, session_date)
        window_row = None if row is None else replace(row, recognition_expiries=listed.get(name, ()))
        product_window = v4_product_kind(window_row, session_date)
        if product_evidence == "DAILY_EXPIRY":
            daily["evidence"].append(name)
        if product_window == "DAILY_EXPIRY":
            daily["window"].append(name)
        if product_evidence != product_window:
            changed.append(name)
        if product_evidence == product_window and product_window != "DAILY_EXPIRY":
            continue
        if len(per_name) >= _NAME_LIMIT:
            left_out += 1
        else:
            per_name[name] = {
                "evidence": product_evidence,
                "window": product_window,
                "evidence_expiries": [value.isoformat() for value in (() if row is None else row.candidate_expiries)],
                "window_expiries": [value.isoformat() for value in listed.get(name, ())],
                "evidence_missing": row is None,
            }
    return {
        "applied": True,
        "changed": changed,
        "daily_expiry": daily,
        "minimum_listed_expiries": PRODUCT_RECOGNITION_MINIMUM_LISTED_EXPIRIES,
        "mode": PRODUCT_RECOGNITION_MODE,
        "names": per_name,
        "names_left_out": left_out,
        "policy_version": PRODUCT_RECOGNITION_POLICY_VERSION,
        "session_date": session_date.isoformat(),
        "underlyings": len(names),
        "window_calendar_days": PRODUCT_RECOGNITION_WINDOW_DAYS,
    }


def record_product_recognition(
    *,
    session_date: date,
    underlyings: Iterable[str],
    candidates: Iterable[object],
    short_expiry_evidence: Iterable[object],
    emit=None,
) -> dict[str, object] | None:
    """Print the document (or hand it to `emit`). Never raises: a failure prints one
    `OPTIONS_PRODUCT_RECOGNITION_RECORD_FAILED` line and the preparation goes on unchanged."""
    emit = _print_line if emit is None else emit
    try:
        document = product_recognition_document(
            session_date=session_date,
            underlyings=underlyings,
            candidates=candidates,
            short_expiry_evidence=short_expiry_evidence,
        )
        emit(PRODUCT_RECOGNITION_RECORD_EVENT, document)
        return document
    except Exception as error:  # noqa: BLE001 - a RECORD line never fails the preparation
        try:
            emit(PRODUCT_RECOGNITION_RECORD_FAILED_EVENT, {
                "error": f"{type(error).__name__}: {str(error)[:200]}",
                "mode": PRODUCT_RECOGNITION_MODE,
                "session_date": session_date.isoformat(),
            })
        except Exception:  # noqa: BLE001
            pass
        return None
