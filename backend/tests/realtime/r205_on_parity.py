"""r205 (Dec 3 2026): the ON-parity scenario of the switch removal ("perm").

r205 makes these switches permanent at their live value and stops reading them: REALTIME_V2_TICKER_PAGE_SPLIT (ON),
REALTIME_V2_MANIFEST_BOUND_AS_STORED (ON), REALTIME_V2_TICKER_QUOTES_SNAPSHOT (ON), REALTIME_V2_API_LIVE_1M_QUOTES,
REALTIME_V2_API_READ_CACHE_V2, REALTIME_V2_API_BATCH_READ_MODEL, REALTIME_V2_API_BATCH_SET_READS (all ON). The gate:
r205 with those keys UNSET (and with them still set) writes and reads exactly what the base tree (main 9cdeaa4e = live
r204) writes and reads with the live Dec 2 values.

It runs the r203 OFF-parity scenario (`r203_off_parity`: every writer and reader of Ticker Workspace pages on the
in-memory stores of the existing tests, SHA-256 per item) under these profiles:
- `live`: the live Dec 2 values of every key above plus REALTIME_V2_API_QUOTE_BY_INSTRUMENT=ON (kept as a switch);
- `unset`: only REALTIME_V2_API_QUOTE_BY_INSTRUMENT=ON (r205's live environment once compose drops the keys).
The r203 scenario's in-memory store (`QuotesStore`) knows only full pages; with the split ON (live, and r205 always) its
writer and its closing-session read meet statements it does not answer. The scenario therefore runs on `SplitStore`
(`test_ticker_page_split_dec1`: the same store that also holds pages by their parts, returns bodies in jsonb key order
and answers the r203 statements): the writer stores fast and slow parts and SPLIT entries, and every reader reads the
FULL pages the fixture stores (the format of the releases written before the split, Dec 1 and older).
ticker_projection.py hashes its own source into every page manifest (`_ticker_code_sha256`), and r205 edits that file
(the quotes-snapshot switch reader goes), so the scenario replaces that hash by a constant in both trees. The
rehydration answer names the cycle's page split, whose repr carries its wall-clock `seconds`; that one number is
masked. Every other byte is compared. The base golden is produced on the base tree with this file:

    cd <base tree>/backend && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. python -B <this file> live > r205_on_parity_base.json

`tests/realtime/test_ticker_page_split_dec1.py` requires r205's `unset` and `live` profiles to equal the golden's
`live` item for item.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sys
from contextlib import contextmanager

QUOTE_BY_INSTRUMENT = {"REALTIME_V2_API_QUOTE_BY_INSTRUMENT": "ON"}
REMOVED_LIVE_VALUES = {
    "REALTIME_V2_TICKER_PAGE_SPLIT": "ON",
    "REALTIME_V2_MANIFEST_BOUND_AS_STORED": "ON",
    "REALTIME_V2_TICKER_QUOTES_SNAPSHOT": "ON",
    "REALTIME_V2_API_LIVE_1M_QUOTES": "ON",
    "REALTIME_V2_API_READ_CACHE_V2": "ON",
    "REALTIME_V2_API_BATCH_READ_MODEL": "ON",
    "REALTIME_V2_API_BATCH_SET_READS": "ON",
}
PROFILES = {
    "live": {**REMOVED_LIVE_VALUES, **QUOTE_BY_INSTRUMENT},
    "unset": dict(QUOTE_BY_INSTRUMENT),
}
SWITCHES = sorted(set(REMOVED_LIVE_VALUES) | set(QUOTE_BY_INSTRUMENT))
CODE_SHA256 = "c0de" * 16  # stands for ticker_projection.py's source hash in both trees


@contextmanager
def _environment(profile):
    saved = {name: os.environ.get(name) for name in SWITCHES}
    for name in SWITCHES:
        os.environ.pop(name, None)
    os.environ.update(PROFILES[profile])
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@contextmanager
def _fixed_code_hash():
    """The constant code hash, with the vertical-slice fixtures (lru-cached pages) rebuilt under it and again after."""
    import realtime.ticker_projection as projection
    from tests.realtime import test_ticker_vertical_slice as fixtures

    def clear():
        fixtures.ticker_projection.cache_clear()
        fixtures.ticker_snapshots.cache_clear()

    saved = projection._ticker_code_sha256
    projection._ticker_code_sha256 = lambda: CODE_SHA256
    clear()
    try:
        yield
    finally:
        projection._ticker_code_sha256 = saved
        clear()


_SECONDS = re.compile(r"seconds=[0-9.e+-]+")


def _digest(value) -> str:
    """r203's digest with the split's wall-clock `seconds=` (CycleSplit repr) masked."""
    return hashlib.sha256(_SECONDS.sub("seconds=<t>", json.dumps(value, default=str)).encode("utf-8")).hexdigest()


@contextmanager
def _split_store():
    from tests.realtime import test_ticker_quotes_snapshot_dec1 as quotes
    from tests.realtime.test_ticker_page_split_dec1 import SplitStore

    saved = quotes.QuotesStore
    quotes.QuotesStore = SplitStore
    try:
        yield
    finally:
        quotes.QuotesStore = saved


def run(profiles=None) -> dict:
    from tests.realtime import r203_off_parity as scenario

    result = {}
    saved = scenario._digest
    scenario._digest = _digest
    try:
        with _fixed_code_hash(), _split_store():
            for profile in profiles or PROFILES:
                out = {}
                with _environment(profile):
                    scenario._writer(out)
                    scenario._halves(out)
                    scenario._reader(out)
                result[profile] = out
    finally:
        scenario._digest = saved
    return result


if __name__ == "__main__":
    import logging

    logging.disable(logging.CRITICAL)
    json.dump(run(sys.argv[1:] or None), sys.stdout, indent=1, sort_keys=True)
