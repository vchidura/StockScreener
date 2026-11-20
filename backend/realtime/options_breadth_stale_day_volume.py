"""G106 OP11 (Nov 20 2026): the chain capture's stale day volume, `REALTIME_V3_BREADTH_STALE_DAY_VOLUME` (OFF/RECORD/ON).

Found by stockscreener-20 (G106 matrix OP11; ops `evidence/study-20261120/op5/preopen/RESULT.md`): the provider's chain
snapshot does not clear a contract's `day` block at the open. A contract keeps the previous session's day volume until its
day block is reset by a trade of the new session (a pre-open request on Nov 20 returned `day.last_updated` = Nov 19 21:15
UTC with Nov 19's full volume).
- Nov 19, 14:40 capture: 8,520 of 21,292 contracts not yet traded still showed volume.
- 7,630 of the 8,248 present in the Nov 18 daily file had exactly Nov 18's final volume (589 higher: the file's last
  capture was ~20:55; 29 lower: reset by a trade that did not move the last sale).
- Yesterday's share of the chain's summed day volume: 18.8% at 14:40, 7.9% at 15:00, 1.9% at 16:00, 0.3% at 20:55.
- 9 of the 52 contracts meeting "volume >= 3x OI, OI >= 500" at 14:40 were such contracts.
`parse_breadth_page` takes `day.volume` as `day_volume` and never reads `day.last_updated` (it takes nothing else from
`day`), so every reader of `rt.option_breadth_current` / `rt.option_breadth_daily` sees yesterday's volume as today's.

Rule (policy `breadth_stale_day_volume_v1`): a row whose `day.last_updated` falls on an America/New_York date before the
capture's session date carries the previous session's day block (STALE). A row without `day.last_updated` is kept and
counted (no evidence). `last_trade_at` is not the signal: a trade that does not move the last sale still resets the day
block (the 29 rows above).

On the Options scheduler's chain capture (`advanced_options_breadth.fetch_underlying_breadth`):
| OFF (default, unset, blank) | today's capture, byte for byte: no second pass over the page, no line |
| RECORD | stored rows unchanged. One `BREADTH_STALE_DAY_VOLUME_RECORD` line per underlying capture: rows, stale rows,
           their summed day volume and its share of the capture's summed day volume, rows without `day.last_updated`,
           stale rows meeting "volume >= 3x OI, OI >= 500", the two rule checks below, and the largest stale contracts |
| ON | the same line (`applied: true`); a stale row's `day_volume` is stored as 0. Every reader of the breadth rows
       changes: U-SCAN (D17), AL10 rotation, AL11 slot selection on the open capture, OV1 weights, the portal flow /
       activity / unusual screens, the daily snapshot H1 (D8 OI change, V-SKEW baselines), the QR4 side process's chain
       copies (its dvol and candidates) and the OP2 tool reading them |
Rule checks on every RECORD line (one session settles the rule): rows whose `day.last_updated` is on the session date
while `last_trade_at` is before it (a reset without a last-sale move), and rows where both are before it and the day
volume is 0.
Any value but OFF, RECORD or ON stops the Options scheduler at start (`scripts/run_advanced_options_v3_scheduler.py`).
The second pass never fails a capture: an error leaves the page's rows as parsed and is counted on the line.
"""
from __future__ import annotations

import json
import os
import sys
from dataclasses import replace
from datetime import date, datetime, timezone
from enum import Enum
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

from .contracts import canonical_sha256

STALE_DAY_VOLUME_SETTING = "REALTIME_V3_BREADTH_STALE_DAY_VOLUME"
STALE_DAY_VOLUME_RECORD_EVENT = "BREADTH_STALE_DAY_VOLUME_RECORD"
RECORD_CONTRACT = "breadth-stale-day-volume-record-v1"
EXCHANGE_TIME_ZONE = ZoneInfo("America/New_York")
UNUSUAL_RATIO = 3
UNUSUAL_MINIMUM_OPEN_INTEREST = 500
_LISTED = 10

STALE_DAY_VOLUME_POLICY_DOCUMENT = {
    "version": "breadth_stale_day_volume_v1",
    "stale": "DAY_LAST_UPDATED_NEW_YORK_DATE_BEFORE_THE_CAPTURE_SESSION_DATE",
    "missing_last_updated": "KEPT_AND_COUNTED",
    "on": "STALE_ROW_DAY_VOLUME_STORED_AS_ZERO_OTHER_FIELDS_UNCHANGED",
    "not_the_signal": "LAST_TRADE_AT_A_TRADE_THAT_DOES_NOT_MOVE_THE_LAST_SALE_STILL_RESETS_THE_DAY_BLOCK",
    "unusual_check": {"volume_over_open_interest_at_least": UNUSUAL_RATIO,
                      "open_interest_at_least": UNUSUAL_MINIMUM_OPEN_INTEREST},
}
STALE_DAY_VOLUME_POLICY_SHA256 = canonical_sha256(STALE_DAY_VOLUME_POLICY_DOCUMENT)


class StaleDayVolumeMode(str, Enum):
    OFF = "OFF"
    RECORD = "RECORD"
    ON = "ON"


def stale_day_volume_mode(environ: Mapping[str, str] | None = None) -> StaleDayVolumeMode:
    """`REALTIME_V3_BREADTH_STALE_DAY_VOLUME`; unset or blank is OFF. Anything but OFF, RECORD or ON raises."""
    raw = (os.environ if environ is None else environ).get(STALE_DAY_VOLUME_SETTING)
    value = (raw or "").strip().upper() or StaleDayVolumeMode.OFF.value
    try:
        return StaleDayVolumeMode(value)
    except ValueError:
        raise ValueError(f"{STALE_DAY_VOLUME_SETTING} must be OFF, RECORD or ON, not {raw!r}") from None


def _from_nanoseconds(value) -> datetime | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        return None
    return datetime.fromtimestamp(int(value) / 1_000_000_000, tz=timezone.utc)


def _exchange_date(at: datetime) -> date:
    return at.astimezone(EXCHANGE_TIME_ZONE).date()


class StaleDayVolume:
    """One underlying capture's stale-day-volume pass (RECORD or ON). `apply` is called per page; `log` once."""

    def __init__(self, mode: StaleDayVolumeMode, underlying: str, session_date: date):
        self.mode, self.underlying, self.session_date = mode, underlying, session_date
        self.volume: dict[str, int] = {}  # ticker -> the provider's day volume (last page wins, as the capture's rows)
        self.open_interest: dict[str, int | None] = {}
        self.stale: dict[str, str] = {}  # ticker -> day.last_updated (ISO)
        self.missing: set[str] = set()
        self.reset_without_last_sale: set[str] = set()
        self.both_before_zero_volume: set[str] = set()
        self.errors = 0

    @classmethod
    def for_capture(cls, underlying: str, session_date: date) -> "StaleDayVolume | None":
        """None when OFF. An invalid value raises (the scheduler refuses to start with one)."""
        mode = stale_day_volume_mode()
        return None if mode is StaleDayVolumeMode.OFF else cls(mode, underlying, session_date)

    @property
    def on(self) -> bool:
        return self.mode is StaleDayVolumeMode.ON

    def apply(self, document: Mapping[str, object], rows: Sequence) -> list:
        """The page's rows to keep: RECORD = as parsed; ON = a stale row's day_volume is 0. Never raises (an error leaves
        the rows as parsed and is counted)."""
        rows = list(rows)
        try:
            updated: dict[str, datetime | None] = {}
            for raw in document.get("results") or ():
                if not isinstance(raw, Mapping) or not isinstance(raw.get("details"), Mapping):
                    continue
                ticker = str(raw["details"].get("ticker") or "").strip().upper()
                day = raw.get("day") if isinstance(raw.get("day"), Mapping) else {}
                updated[ticker] = _from_nanoseconds(day.get("last_updated"))
            kept = []
            for row in rows:
                ticker = row.contract_ticker
                self.volume[ticker] = int(row.day_volume or 0)
                self.open_interest[ticker] = row.open_interest
                for bucket in (self.stale, self.reset_without_last_sale, self.both_before_zero_volume):
                    if isinstance(bucket, dict):
                        bucket.pop(ticker, None)
                    else:
                        bucket.discard(ticker)
                self.missing.discard(ticker)
                at = updated.get(ticker)
                trade_before = row.last_trade_at is None or _exchange_date(row.last_trade_at) < self.session_date
                if at is None:
                    self.missing.add(ticker)
                    kept.append(row)
                    continue
                if _exchange_date(at) < self.session_date:
                    if not row.day_volume:
                        if trade_before:
                            self.both_before_zero_volume.add(ticker)
                        kept.append(row)
                        continue
                    self.stale[ticker] = at.isoformat()
                    kept.append(replace(row, day_volume=0) if self.on else row)
                    continue
                if trade_before:
                    self.reset_without_last_sale.add(ticker)
                kept.append(row)
            return kept
        except Exception:  # noqa: BLE001 - the capture never fails here
            self.errors += 1
            return rows

    def document(self, *, status: str, rows: int) -> dict:
        total = sum(self.volume.values())
        stale_volume = sum(self.volume.get(t, 0) for t in self.stale)
        unusual = [t for t in self.stale
                   if (self.open_interest.get(t) or 0) >= UNUSUAL_MINIMUM_OPEN_INTEREST
                   and self.volume.get(t, 0) >= UNUSUAL_RATIO * (self.open_interest.get(t) or 0)]
        largest = sorted(self.stale, key=lambda t: (-self.volume.get(t, 0), t))[:_LISTED]
        return {
            "contract": RECORD_CONTRACT, "mode": self.mode.value, "applied": self.on,
            "policy": STALE_DAY_VOLUME_POLICY_DOCUMENT["version"], "policy_sha256": STALE_DAY_VOLUME_POLICY_SHA256,
            "underlying": self.underlying, "session_date": self.session_date.isoformat(), "capture_status": status,
            "rows": rows, "rows_seen": len(self.volume),
            "stale_rows": len(self.stale), "stale_volume": stale_volume, "day_volume_total": total,
            "stale_volume_share": None if total <= 0 else round(stale_volume / total, 4),
            "missing_last_updated": len(self.missing),
            "stale_unusual": len(unusual),
            "reset_without_last_sale": len(self.reset_without_last_sale),
            "both_before_zero_volume": len(self.both_before_zero_volume),
            "errors": self.errors,
            "largest_stale": [{"contract": t, "day_volume": self.volume.get(t, 0),
                               "open_interest": self.open_interest.get(t), "day_last_updated": self.stale[t]}
                              for t in largest],
        }

    def log(self, *, status: str, rows: int) -> None:
        """The capture's line. Never raises."""
        try:
            line = json.dumps(self.document(status=status, rows=rows), sort_keys=True, default=str)
            print(f"{STALE_DAY_VOLUME_RECORD_EVENT} {line}", file=sys.stderr, flush=True)
        except Exception:  # noqa: BLE001
            pass


__all__ = [
    "STALE_DAY_VOLUME_POLICY_DOCUMENT", "STALE_DAY_VOLUME_POLICY_SHA256", "STALE_DAY_VOLUME_RECORD_EVENT",
    "STALE_DAY_VOLUME_SETTING", "StaleDayVolume", "StaleDayVolumeMode", "stale_day_volume_mode",
]
