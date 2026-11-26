"""G106 A3 (Nov 25 2026): the v4 product of an Options underlying in a week with a holiday inside it.

`v4_product_kind` calls a name DAILY_EXPIRY when at least 4 listed expiries fall in DTE 0..6 (the policy's
`product_buckets.recognition`: index ETFs list one per session, so a holiday week still shows 4; single stocks with
Mon / Wed / Fri listings show 3). It counted `ShortExpiryEvidence.candidate_expiries`, which stops at DTE 5. In a normal
week DTE 0..5 always holds 4 sessions; with a holiday inside it holds 3, so SPY / QQQ / IWM became WEEKLY_EXPIRY and
lost their SAME_DAY / NEAR buckets (Nov 24: 13 same-day contracts through the leftover rounds only; Nov 25: none).
Sessions affected, from the XNYS calendar: Nov 24-25, Dec 22-24, Dec 29-31 2026, Jan 13-15, Feb 10-12, Mar 23-25 2027.

`REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION` on the Options lifecycle (the preparation's allocation):

| Mode | What it does |
|---|---|
| OFF (unset, blank) | as before: nothing read, nothing logged, the same allocation |
| RECORD | as OFF, plus one `OPTIONS_PRODUCT_RECOGNITION_RECORD` line per allocation: each name's product today and with the listing to DTE 6 |
| ON | the evidence carries the catalog's listed expiries to DTE 6 (in memory only), so the product test sees the window it was written for; the same line is logged with `applied: true` |

Anything else stops the lifecycle at start. No provider call, no new read (the catalog capture is already in memory),
no payload change: the sealed allocation's evidence is serialized without the new field, so a payload parses the same
in every role. On a normal day ON and OFF give the same product for every name (the line says `changed: []`).
"""
from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import date
from enum import Enum

from .advanced_options_activity_momentum_c6 import (
    PRODUCT_RECOGNITION_MINIMUM_LISTED_EXPIRIES,
    PRODUCT_RECOGNITION_WINDOW_DAYS,
    listed_recognition_expiries,
    v4_product_kind,
)

PRODUCT_RECOGNITION_SETTING = "REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION"
PRODUCT_RECOGNITION_RECORD_EVENT = "OPTIONS_PRODUCT_RECOGNITION_RECORD"
PRODUCT_RECOGNITION_RECORD_FAILED_EVENT = "OPTIONS_PRODUCT_RECOGNITION_RECORD_FAILED"
PRODUCT_RECOGNITION_SETTING_EVENT = "OPTIONS_PRODUCT_RECOGNITION_SETTING"
PRODUCT_RECOGNITION_POLICY_VERSION = "options-product-recognition-v1"
# One line per allocation; the Options universe is 25 names (each entry a few dates). Names beyond this are counted.
_NAME_LIMIT = 60


class ProductRecognitionMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def product_recognition_mode(environ: Mapping[str, str] | None = None) -> ProductRecognitionMode:
    """`REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(PRODUCT_RECOGNITION_SETTING)
    return parse_product_recognition_mode(raw)


def parse_product_recognition_mode(raw: object) -> ProductRecognitionMode:
    if isinstance(raw, ProductRecognitionMode):
        return raw
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"{PRODUCT_RECOGNITION_SETTING} must be OFF, RECORD or ON, not {raw!r}")
    value = (raw or "").strip().upper() or ProductRecognitionMode.OFF.value
    try:
        return ProductRecognitionMode(value)
    except ValueError:
        raise ValueError(f"{PRODUCT_RECOGNITION_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def _print_line(event: str, document: Mapping[str, object]) -> None:
    print(f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}",
          file=sys.stderr, flush=True)


def log_product_recognition_setting(mode: ProductRecognitionMode) -> None:
    """One start line on the lifecycle service (the operator's check right after the deploy)."""
    try:
        _print_line(PRODUCT_RECOGNITION_SETTING_EVENT, {
            "mode": mode.value,
            "setting": PRODUCT_RECOGNITION_SETTING,
            "policy_version": PRODUCT_RECOGNITION_POLICY_VERSION,
        })
    except Exception:  # noqa: BLE001
        pass


def product_recognition_document(
    *,
    mode: ProductRecognitionMode,
    session_date: date,
    underlyings: Iterable[str],
    candidates: Iterable[object],
    short_expiry_evidence: Iterable[object],
) -> dict[str, object]:
    """The RECORD line's document: each name's product from the DTE 0..5 evidence (today's rule) and with the
    catalog's listing to DTE 6 (the recognition window). Pure; reads only what the preparation holds in memory."""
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
        "applied": mode is ProductRecognitionMode.ON,
        "changed": changed,
        "daily_expiry": daily,
        "minimum_listed_expiries": PRODUCT_RECOGNITION_MINIMUM_LISTED_EXPIRIES,
        "mode": mode.value,
        "names": per_name,
        "names_left_out": left_out,
        "policy_version": PRODUCT_RECOGNITION_POLICY_VERSION,
        "session_date": session_date.isoformat(),
        "underlyings": len(names),
        "window_calendar_days": PRODUCT_RECOGNITION_WINDOW_DAYS,
    }


def record_product_recognition(
    *,
    mode: ProductRecognitionMode,
    session_date: date,
    underlyings: Iterable[str],
    candidates: Iterable[object],
    short_expiry_evidence: Iterable[object],
    emit=None,
) -> dict[str, object] | None:
    """RECORD / ON: print the document (or hand it to `emit`). OFF: nothing. Never raises: a failure prints one
    `OPTIONS_PRODUCT_RECOGNITION_RECORD_FAILED` line and the preparation goes on unchanged."""
    if mode is ProductRecognitionMode.OFF:
        return None
    emit = _print_line if emit is None else emit
    try:
        document = product_recognition_document(
            mode=mode,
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
                "mode": mode.value,
                "session_date": session_date.isoformat(),
            })
        except Exception:  # noqa: BLE001
            pass
        return None
