"""G106 H2 (W1-B, Nov 19 2026 night): the Options research datasets - a nightly, offline, read-only builder.

Design: docs/g106/G106_TARGET_DESIGN.md section 10.1 ("Research datasets"), matrix row H2. Built after the close, one
build per session, partitioned by session and underlying (Hive layout, one file per partition):

| dataset          | one row per                                   | source                                                   |
|------------------|-----------------------------------------------|----------------------------------------------------------|
| trades           | option print of the session journal, with the | the session's raw Options journal (normalized events, in  |
|                  | NBBO in force at the print and its side       | arrival order, each frame's identity from raw_messages)  |
| nbbo_1m          | contract and UTC minute with a quote or print | the same journal pass                                    |
| chain_snapshots  | capture (~5 min) and contract of the band     | per-capture copies of rt.option_breadth_current (QR4      |
|                  |                                               | chain copies chains/HHMM/U.csv.gz) and, for a capture     |
|                  |                                               | without a copy, its rows still in rt.option_breadth_     |
|                  |                                               | current; capture identity from rt.option_breadth_captures |
| chain_daily      | contract of the session's close chain         | rt.option_breadth_daily (H1)                             |

Side of a print: the flow role's classification, reproduced exactly (never a new classifier). Frames are read in journal
order; every quote goes into the flow role's own `QuoteCache` (default bounds, as the live engine), every print is looked
up at its own millisecond (`QuoteCache.lookup`: the newest quote stamped at or before it among the quotes already
received) and classified by `option_flow.classifier.classify_aggression` (aggression_v1: <= 1 s HIGH, <= 5 s MEDIUM,
older QUOTE_STALE, same millisecond LOW, crossed/locked not sided, multi-leg EXCLUDED_COMPLEX, cross/floor LOW) under
the live condition semantics (`option_flow.conditions.load_default_live_semantics`). A frame discontinuity the flow
consumer turns into a gap marker (gateway session change, offset hole, message hole, unreadable frame) clears the quote
cache here as it does there. `aggressor_side` reduces one print to BOUGHT (AT_OR_ABOVE_ASK at HIGH/MEDIUM), SOLD
(AT_OR_BELOW_BID at HIGH/MEDIUM) or UNCLEAR (anything else): the per-print counting rule of the O1 aggressor side
(`AGGRESSOR_SIDE_POLICY.counted_side_classes` / `counted_confidence`); its dominance and minimum premium apply to sums
of prints, so they are left to the reader. The NBBO columns hold the quote in force for every print (also multi-leg and
non-volume prints, which the classifier does not place).

Safety: the journal is opened read-only (`journal._connect(read_only=True)`: `mode=ro` + `PRAGMA query_only=ON`, the
readers' connection) and streamed in bounded chunks; the database session is read-only
(`default_transaction_read_only=on`, a READ ONLY REPEATABLE READ transaction for the chain reads). Memory is bounded by
the open minute bars (contracts x minutes of one session) and the writer buffers, never by the journal's size.

Idempotent per session: the build is written under `<root>/_staging/` and published by rename; the manifest
`<root>/_manifests/session_date=<D>.json` (row counts and sha256 per file, the build identity) is written last. An
existing build with the same identity is left as it is (ALREADY_BUILT); a different one is never overwritten
(REFUSED_DIFFERENT_BUILD). Rollback = do not run it (nothing reads these files on the live path).
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import math
import os
import re
import shutil
import sqlite3
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from .advanced_options_o1_gates import AGGRESSOR_SIDE_POLICY
from .journal import _connect as _journal_connect
from .option_breadth_daily import BREADTH_COLUMNS, SessionStillOpen, require_closed_session
from .option_flow.classifier import AGGRESSION_VERSION, AggressionPolicy, SideClass, classify_aggression
from .option_flow.messages import QuoteMessage
from .option_flow.quote_cache import QuoteCache, QuoteCacheConfig

UTC = timezone.utc
CONTRACT = "options-research-datasets-v1"
DATASETS = ("trades", "nbbo_1m", "chain_snapshots", "chain_daily")
FORMAT_PARQUET = "parquet"
FORMAT_JSONL = "jsonl.gz"
MANIFEST_DIR = "_manifests"
STAGING_DIR = "_staging"
DEFAULT_JOURNAL_ROOT = Path("/var/lib/realtime-v2-advanced/options-acquisition")
JOURNAL_FILE = "options.sqlite"
# The flow engine's contract multiplier (EngineConfig.multiplier default; a test pins the two together).
MULTIPLIER = 100
# The flow engine keeps one quote cache per shard (DEFAULT_SHARD_COUNT = 9) of QuoteCacheConfig() each; one cache with
# the same per-contract depth and the shards' total contract bound behaves the same (contracts never share a slot).
FLOW_SHARD_COUNT = 9
COPY_SOURCE = "CHAIN_COPY"
CURRENT_SOURCE = "CURRENT_TABLE"
CURRENT_REFERENCE = "rt.option_breadth_current"
GAP_SESSION_CHANGED = "GATEWAY_SESSION_CHANGED"
GAP_OFFSET_HOLE = "SOURCE_OFFSET_HOLE"
GAP_MESSAGE_HOLE = "SOURCE_MESSAGE_HOLE"
GAP_MESSAGE_REGRESSED = "SOURCE_MESSAGE_NUMBER_REGRESSED"
GAP_UNREADABLE_FRAME = "UNREADABLE_FRAME"
BOUGHT, SOLD, UNCLEAR = "BOUGHT", "SOLD", "UNCLEAR"
_ASK, _BID = AGGRESSOR_SIDE_POLICY.counted_side_classes
_COUNTED_CONFIDENCE = frozenset(AGGRESSOR_SIDE_POLICY.counted_confidence)
_OCC = re.compile(r"^O:([A-Z][A-Z0-9.]{0,9}?)(\d{6})([CP])(\d{8})$")
_PARTITION_VALUE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


class ResearchBuildError(RuntimeError):
    """The build cannot be made (exit code 1)."""


class InputNotReady(RuntimeError):
    """A required input is not there yet (the session is open, no journal, no daily close): retry later (exit 2)."""


class DifferentBuildExists(RuntimeError):
    """A different build of the session is already published; it is never overwritten (exit 3)."""


# --- columns ---------------------------------------------------------------------------------------------------------
# Types: str, i32, i64, f64, bool, date, ts_ms / ts_us (UTC timestamps, held as integers since the epoch), list_i32,
# list_str. Parquet and JSONL carry the same columns in the same order.

_CONTRACT_COLUMNS = (
    ("session_date", "date"),
    ("underlying", "str"),
    ("contract_ticker", "str"),
    ("contract_type", "str"),
    ("expiration_date", "date"),
    ("strike_price", "f64"),
    ("instrument_id", "i64"),
)
TRADE_COLUMNS = _CONTRACT_COLUMNS + (
    ("event_time", "ts_ms"),
    ("received_at", "ts_us"),
    ("journal_generation", "str"),
    ("stream_session_id", "str"),
    ("raw_offset", "i64"),
    ("event_offset", "i64"),
    ("event_index", "i32"),
    ("source_sequence", "i64"),
    ("exchange", "i32"),
    ("price", "f64"),
    ("size", "i64"),
    ("premium", "f64"),
    ("conditions", "list_i32"),
    ("treatment", "str"),
    ("volume_eligible", "bool"),
    ("is_multi_leg", "bool"),
    ("is_cross", "bool"),
    ("is_floor", "bool"),
    ("is_sweep", "bool"),
    ("is_late", "bool"),
    ("nbbo_bid", "f64"),
    ("nbbo_ask", "f64"),
    ("nbbo_bid_size", "i64"),
    ("nbbo_ask_size", "i64"),
    ("nbbo_mid", "f64"),
    ("nbbo_time", "ts_ms"),
    ("nbbo_age_ms", "i64"),
    ("nbbo_sequence", "i64"),
    ("nbbo_unavailable_reason", "str"),
    ("side_class", "str"),
    ("side_confidence", "str"),
    ("spread_position", "f64"),
    ("aggressor_side", "str"),
    ("reasons", "list_str"),
    ("quality", "str"),
)
NBBO_1M_COLUMNS = _CONTRACT_COLUMNS + (
    ("minute", "ts_ms"),
    ("quote_count", "i64"),
    ("crossed_or_locked_count", "i64"),
    ("bid_open", "f64"),
    ("bid_high", "f64"),
    ("bid_low", "f64"),
    ("bid_close", "f64"),
    ("ask_open", "f64"),
    ("ask_high", "f64"),
    ("ask_low", "f64"),
    ("ask_close", "f64"),
    ("mid_open", "f64"),
    ("mid_high", "f64"),
    ("mid_low", "f64"),
    ("mid_close", "f64"),
    ("spread_min", "f64"),
    ("spread_max", "f64"),
    ("bid_size_close", "i64"),
    ("ask_size_close", "i64"),
    ("first_quote_time", "ts_ms"),
    ("last_quote_time", "ts_ms"),
    ("print_count", "i64"),
    ("excluded_print_count", "i64"),
    ("volume", "i64"),
    ("premium", "f64"),
    ("vwap", "f64"),
    ("bought_volume", "i64"),
    ("sold_volume", "i64"),
    ("last_price", "f64"),
)
_BREADTH_TYPES = {
    "session_date": "date", "contract_ticker": "str", "underlying": "str", "contract_type": "str",
    "expiration_date": "date", "strike_price": "f64", "day_volume": "i64", "open_interest": "i64",
    "last_trade_price": "f64", "last_trade_at": "ts_us", "bid": "f64", "ask": "f64", "quote_at": "ts_us",
    "implied_volatility": "f64", "delta": "f64", "gamma": "f64", "theta": "f64", "vega": "f64",
    "underlying_price": "f64", "local_iv": "f64", "local_delta": "f64", "local_gamma": "f64",
    "local_theta_per_day": "f64", "local_vega_per_vol_point": "f64", "local_rho_per_rate_point": "f64",
    "spot": "f64", "risk_free_rate": "f64", "dividend_yield": "f64", "valuation_basis": "str",
    "greeks_reason": "str", "equity_cutoff": "ts_us", "observed_at": "ts_us",
}
BREADTH_TYPED_COLUMNS = tuple((name, _BREADTH_TYPES[name]) for name in BREADTH_COLUMNS)
CHAIN_SNAPSHOT_COLUMNS = BREADTH_TYPED_COLUMNS + (
    ("capture_id", "str"),
    ("capture_state", "str"),
    ("capture_contracts", "i64"),
    ("capture_rows", "i64"),
    ("capture_started_at", "ts_us"),
    ("snapshot_source", "str"),
    ("source_reference", "str"),
)
CHAIN_DAILY_COLUMNS = BREADTH_TYPED_COLUMNS + (
    ("final_capture", "bool"),
    ("snapshot_at", "ts_us"),
    ("snapshot_source", "str"),
    ("source_reference", "str"),
)
DATASET_COLUMNS = {
    "trades": TRADE_COLUMNS,
    "nbbo_1m": NBBO_1M_COLUMNS,
    "chain_snapshots": CHAIN_SNAPSHOT_COLUMNS,
    "chain_daily": CHAIN_DAILY_COLUMNS,
}
# Parquet encoding: the chains' Greeks and IVs are high-entropy floats, smaller with BYTE_STREAM_SPLIT (Nov 19 SPY
# snapshots: 39.8 -> 29.8 MB); prices and every other column keep dictionary encoding (BYTE_STREAM_SPLIT on the prints'
# and bars' prices made them larger).
_GREEK_COLUMNS = ("implied_volatility", "delta", "gamma", "theta", "vega", "local_iv", "local_delta", "local_gamma",
                  "local_theta_per_day", "local_vega_per_vol_point", "local_rho_per_rate_point")
BYTE_STREAM_SPLIT_COLUMNS = {"chain_snapshots": _GREEK_COLUMNS, "chain_daily": _GREEK_COLUMNS}
DATASET_ORDER = {
    "trades": "event_offset (journal arrival order)",
    "nbbo_1m": "contract_ticker, minute",
    "chain_snapshots": "observed_at, capture_id, contract_ticker",
    "chain_daily": "contract_ticker",
}


# --- values ----------------------------------------------------------------------------------------------------------

def _us(value: datetime) -> int:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    return (value - _EPOCH) // _MICROSECOND


def _parse_stamp_us(text: str) -> int:
    return _us(datetime.fromisoformat(text.replace("Z", "+00:00")))


def _ts_text(value: int, unit: str) -> str:
    stamp = _EPOCH + (timedelta(milliseconds=value) if unit == "ts_ms" else timedelta(microseconds=value))
    text = stamp.isoformat(timespec="milliseconds" if unit == "ts_ms" else "microseconds")
    return text.replace("+00:00", "Z")


def _f64(value) -> float | None:
    if value is None or value == "":
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _i64(value) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return int(Decimal(str(value)))


def _date_value(value) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        raise ValueError("a date column got a timestamp")
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _ts_us_value(value) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return _us(value)
    return _parse_stamp_us(str(value))


def _str_value(value) -> str | None:
    if value is None or value == "":
        return None
    return str(value)


def _bool_value(value) -> bool | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("t", "true", "1"):
        return True
    if text in ("f", "false", "0"):
        return False
    raise ValueError(f"not a boolean: {value!r}")


_CONVERTERS: dict[str, Callable[[Any], Any]] = {
    "str": _str_value, "i64": _i64, "i32": _i64, "f64": _f64, "date": _date_value, "ts_us": _ts_us_value,
    "bool": _bool_value,
}


def typed_row(columns: Sequence[tuple[str, str]], values: Mapping[str, Any]) -> tuple:
    """One source row (a CSV row of strings or a database row) in the dataset's types."""
    return tuple(_CONVERTERS[kind](values.get(name)) for name, kind in columns)


def parse_contract(ticker: str) -> tuple[str | None, date | None, str | None, float | None]:
    """(root, expiration, 'call' / 'put', strike) of an OCC option ticker; Nones when it is not one."""
    match = _OCC.match(ticker or "")
    if match is None:
        return None, None, None, None
    root, expiry, kind, strike = match.groups()
    try:
        expiration = date(2000 + int(expiry[:2]), int(expiry[2:4]), int(expiry[4:6]))
    except ValueError:
        expiration = None
    return root, expiration, "call" if kind == "C" else "put", int(strike) / 1000.0


def per_print_aggressor(side_class: str, confidence: str) -> str:
    """BOUGHT / SOLD / UNCLEAR of one print: the O1 aggressor side's counting rule for one print."""
    if confidence in _COUNTED_CONFIDENCE:
        if side_class == _ASK:
            return BOUGHT
        if side_class == _BID:
            return SOLD
    return UNCLEAR


def output_format(requested: str = "auto") -> tuple[str, str]:
    """(format, why): Parquet when pyarrow is importable, gzip JSONL with the same columns otherwise."""
    if requested not in ("auto", "parquet", "jsonl"):
        raise ValueError("format must be auto, parquet or jsonl")
    if requested == "jsonl":
        return FORMAT_JSONL, "requested"
    try:
        import pyarrow  # noqa: F401
        import pyarrow.parquet  # noqa: F401
    except ImportError as error:
        if requested == "parquet":
            raise ResearchBuildError("Parquet requested but pyarrow is not importable") from error
        return FORMAT_JSONL, "pyarrow is not importable"
    import pyarrow

    return FORMAT_PARQUET, f"pyarrow {pyarrow.__version__} importable"


def peak_rss_mb() -> float | None:
    try:
        import resource
    except ImportError:  # not on Linux (the builder runs in the image)
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(peak / 1024.0 if sys.platform != "darwin" else peak / (1024.0 * 1024.0), 1)


# --- writers ---------------------------------------------------------------------------------------------------------

def _arrow_type(kind: str):
    import pyarrow as pa

    return {
        "str": pa.string(), "i32": pa.int32(), "i64": pa.int64(), "f64": pa.float64(), "bool": pa.bool_(),
        "date": pa.date32(), "ts_ms": pa.timestamp("ms", tz="UTC"), "ts_us": pa.timestamp("us", tz="UTC"),
        "list_i32": pa.list_(pa.int32()), "list_str": pa.list_(pa.string()),
    }[kind]


def arrow_schema(columns: Sequence[tuple[str, str]]):
    import pyarrow as pa

    return pa.schema([pa.field(name, _arrow_type(kind)) for name, kind in columns])


def _arrow_table(columns, schema, rows: list[tuple]):
    import pyarrow as pa

    arrays = []
    for index, (_name, kind) in enumerate(columns):
        values = [row[index] for row in rows]
        if kind in ("ts_ms", "ts_us"):
            arrays.append(pa.array(values, type=pa.int64()).cast(_arrow_type(kind)))
        else:
            arrays.append(pa.array(values, type=_arrow_type(kind)))
    return pa.Table.from_arrays(arrays, schema=schema)


def _json_value(kind: str, value):
    if value is None:
        return None
    if kind in ("ts_ms", "ts_us"):
        return _ts_text(value, kind)
    if kind == "date":
        return value.isoformat()
    if kind == "f64":
        return value if math.isfinite(value) else None
    if kind in ("list_i32", "list_str"):
        return list(value)
    return value


class _ParquetSink:
    def __init__(self, path: Path, columns, schema, byte_stream_split: Sequence[str] = ()) -> None:
        import pyarrow.parquet as pq

        self._columns, self._schema = columns, schema
        split = [name for name, _kind in columns if name in byte_stream_split]
        options = {}
        if split:
            options = {"use_dictionary": [name for name, _kind in columns if name not in split],
                       "use_byte_stream_split": split}
        else:
            options = {"use_dictionary": True}
        self._writer = pq.ParquetWriter(str(path), schema, compression="zstd", write_statistics=True, **options)

    def write(self, rows: list[tuple]) -> None:
        self._writer.write_table(_arrow_table(self._columns, self._schema, rows), row_group_size=len(rows))

    def close(self) -> None:
        self._writer.close()


class _JsonlSink:
    def __init__(self, path: Path, columns) -> None:
        self._columns = columns
        self._raw = open(path, "wb")
        # mtime 0 and no file name in the header: the same rows give the same bytes.
        self._gzip = gzip.GzipFile(filename="", mode="wb", fileobj=self._raw, compresslevel=6, mtime=0)

    def write(self, rows: list[tuple]) -> None:
        columns = self._columns
        lines = []
        for row in rows:
            document = {name: _json_value(kind, row[index]) for index, (name, kind) in enumerate(columns)}
            lines.append(json.dumps(document, separators=(",", ":"), ensure_ascii=True))
        self._gzip.write(("\n".join(lines) + "\n").encode("ascii"))

    def close(self) -> None:
        self._gzip.close()
        self._raw.close()


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class PartitionedWriter:
    """One dataset of one session: rows buffered per underlying and appended to that partition's single file.

    Memory: a partition flushes at `flush_rows`; above `max_buffered_rows` across partitions the largest buffer
    flushes. Both depend only on the row order, so the same rows always give the same files."""

    def __init__(self, base: Path, dataset: str, session_date: date, fmt: str, *, flush_rows: int = 32_768,
                 max_buffered_rows: int = 131_072) -> None:
        if dataset not in DATASET_COLUMNS:
            raise ValueError(f"unknown dataset {dataset}")
        if fmt not in (FORMAT_PARQUET, FORMAT_JSONL):
            raise ValueError("unknown format")
        self.base, self.dataset, self.session_date, self.fmt = base, dataset, session_date, fmt
        self.columns = DATASET_COLUMNS[dataset]
        self._schema = arrow_schema(self.columns) if fmt == FORMAT_PARQUET else None
        self._flush_rows, self._max_buffered = flush_rows, max_buffered_rows
        self._buffers: dict[str, list[tuple]] = {}
        self._sinks: dict[str, Any] = {}
        self._paths: dict[str, Path] = {}
        self._rows: Counter = Counter()
        self._buffered = 0
        self._closed = False

    def relative_dir(self, underlying: str) -> Path:
        return Path(self.dataset) / f"session_date={self.session_date.isoformat()}" / f"underlying={underlying}"

    def add(self, underlying: str, row: tuple) -> None:
        buffer = self._buffers.get(underlying)
        if buffer is None:
            if not _PARTITION_VALUE.match(underlying or ""):
                raise ResearchBuildError(f"underlying {underlying!r} cannot name a partition")
            buffer = self._buffers[underlying] = []
        buffer.append(row)
        self._buffered += 1
        if len(buffer) >= self._flush_rows:
            self._flush(underlying)
        elif self._buffered > self._max_buffered:
            self._flush(max(self._buffers, key=lambda name: (len(self._buffers[name]), name)))

    def _flush(self, underlying: str) -> None:
        rows = self._buffers.get(underlying)
        if not rows:
            return
        sink = self._sinks.get(underlying)
        if sink is None:
            directory = self.base / self.relative_dir(underlying)
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / f"part-00000.{self.fmt}"
            sink = (_ParquetSink(path, self.columns, self._schema, BYTE_STREAM_SPLIT_COLUMNS.get(self.dataset, ()))
                    if self.fmt == FORMAT_PARQUET else _JsonlSink(path, self.columns))
            self._sinks[underlying], self._paths[underlying] = sink, path
        sink.write(rows)
        self._rows[underlying] += len(rows)
        self._buffered -= len(rows)
        self._buffers[underlying] = []

    def close(self) -> list[dict]:
        if self._closed:
            raise RuntimeError("writer already closed")
        for underlying in sorted(self._buffers):
            self._flush(underlying)
        for sink in self._sinks.values():
            sink.close()
        self._closed = True
        files = []
        for underlying in sorted(self._paths):
            path = self._paths[underlying]
            files.append({
                "path": path.relative_to(self.base).as_posix(),
                "underlying": underlying,
                "rows": self._rows[underlying],
                "bytes": path.stat().st_size,
                "sha256": file_sha256(path),
            })
        return files


# --- the journal pass: trades and 1-minute NBBO bars -----------------------------------------------------------------

class FrameContinuity:
    """The flow consumer's continuity check (`OptionFlowConsumer._check_continuity`) over the journal's frames: the
    reason a frame opens a gap (the consumer submits a gap marker for every channel and contract, which clears every
    cached quote), or None."""

    __slots__ = ("session_id", "fed_offset", "next_message_number")

    def __init__(self) -> None:
        self.session_id: str | None = None
        self.fed_offset = 0
        self.next_message_number: int | None = None

    def observe(self, raw_offset: int, session_id: str, message_number: int) -> str | None:
        reason = None
        if self.session_id is not None:
            if raw_offset > self.fed_offset + 1:
                reason = GAP_OFFSET_HOLE
            if session_id != self.session_id:
                reason = reason or GAP_SESSION_CHANGED
            elif message_number > (self.next_message_number or 0):
                reason = reason or GAP_MESSAGE_HOLE
            elif message_number < (self.next_message_number or 0):
                # The consumer stops on this (SOURCE_MESSAGE_NUMBER_REGRESSED); counted, and treated as a gap here.
                reason = reason or GAP_MESSAGE_REGRESSED
        self.session_id = session_id
        self.next_message_number = message_number + 1
        self.fed_offset = raw_offset
        return reason


class _Bar:
    __slots__ = ("quotes", "crossed", "open_key", "bid_open", "ask_open", "close_key", "bid_close", "ask_close",
                 "bid_size_close", "ask_size_close", "bid_high", "bid_low", "ask_high", "ask_low", "mid_high",
                 "mid_low", "spread_min", "spread_max", "prints", "excluded", "volume", "premium", "bought", "sold",
                 "last_key", "last_price")

    def __init__(self) -> None:
        self.quotes = self.crossed = self.prints = self.excluded = self.volume = self.bought = self.sold = 0
        self.premium = 0.0
        self.open_key = self.close_key = self.last_key = None
        self.bid_open = self.ask_open = self.bid_close = self.ask_close = None
        self.bid_size_close = self.ask_size_close = None
        self.bid_high = self.bid_low = self.ask_high = self.ask_low = None
        self.mid_high = self.mid_low = self.spread_min = self.spread_max = None
        self.last_price = None

    def quote(self, key: tuple, bid: float, ask: float, bid_size: int, ask_size: int) -> None:
        self.quotes += 1
        if self.open_key is None or key < self.open_key:
            self.open_key, self.bid_open, self.ask_open = key, bid, ask
        if self.close_key is None or key > self.close_key:
            self.close_key, self.bid_close, self.ask_close = key, bid, ask
            self.bid_size_close, self.ask_size_close = bid_size, ask_size
        if self.bid_high is None:
            self.bid_high = self.bid_low = bid
            self.ask_high = self.ask_low = ask
        else:
            if bid > self.bid_high:
                self.bid_high = bid
            if bid < self.bid_low:
                self.bid_low = bid
            if ask > self.ask_high:
                self.ask_high = ask
            if ask < self.ask_low:
                self.ask_low = ask
        if ask > 0 and bid >= ask:
            self.crossed += 1
        if ask > 0 and bid <= ask:
            mid, spread = (bid + ask) / 2.0, ask - bid
            if self.mid_high is None:
                self.mid_high = self.mid_low = mid
                self.spread_min = self.spread_max = spread
            else:
                if mid > self.mid_high:
                    self.mid_high = mid
                if mid < self.mid_low:
                    self.mid_low = mid
                if spread < self.spread_min:
                    self.spread_min = spread
                if spread > self.spread_max:
                    self.spread_max = spread

    def trade(self, key: tuple, price: float, size: int, premium: float, eligible: bool, aggressor: str) -> None:
        if not eligible:
            self.excluded += 1
            return
        self.prints += 1
        self.volume += size
        self.premium += premium
        if aggressor == BOUGHT:
            self.bought += size
        elif aggressor == SOLD:
            self.sold += size
        if self.last_key is None or key > self.last_key:
            self.last_key, self.last_price = key, price


def _mid(bid, ask) -> float | None:
    if bid is None or ask is None or not ask > 0 or bid > ask:
        return None
    return (bid + ask) / 2.0


_EVENTS_SQL = (
    "SELECT e.event_offset,e.raw_offset,e.event_index,e.instrument_id,e.provider_symbol,e.underlying,e.event_kind,"
    "e.source_session,e.source_sequence,e.source_timestamp,e.price_text,e.size_text,e.bid_text,e.ask_text,"
    "e.bid_size,e.ask_size,e.exchange,e.conditions_json,e.quality,"
    "r.stream_session_id,r.message_number,r.received_at "
    "FROM normalized_events AS e JOIN raw_messages AS r ON r.raw_offset=e.raw_offset "
    "WHERE e.event_offset>? AND e.event_offset<=? AND e.normalizer_version=? "
    "ORDER BY e.event_offset LIMIT ?"
)
_FRAMES_BETWEEN_SQL = (
    "SELECT raw_offset,stream_session_id,message_number FROM raw_messages "
    "WHERE raw_offset>? AND raw_offset<? ORDER BY raw_offset"
)


@dataclass
class JournalPassResult:
    trades: list[dict]
    bars: list[dict]
    stats: dict


def _decimal_premium(price_text: str, size: int) -> float:
    return float(Decimal(price_text) * size * MULTIPLIER)


class JournalPass:
    """Streams one or more session journals (in order) through the flow role's quote cache and classifier, writing
    every print of the session to `trades` and keeping the minute bars for `nbbo_1m`."""

    def __init__(self, *, session_date: date, trades: PartitionedWriter, semantics,
                 aggression: AggressionPolicy | None = None, chunk_rows: int = 20_000,
                 timeout_seconds: float = 30.0) -> None:
        self.session_date = session_date
        self._session_text = session_date.isoformat()
        self._trades = trades
        self._semantics = semantics
        self._aggression = aggression or AggressionPolicy()
        self._chunk_rows = chunk_rows
        self._timeout = timeout_seconds
        self._bars: dict[tuple[int, int], _Bar] = {}
        self._contracts: dict[int, tuple] = {}
        self._conditions: dict[str, tuple[int, ...]] = {}
        self._quoted: set[int] = set()
        self._traded: set[int] = set()
        self.counts: Counter = Counter()
        self.side_classes: Counter = Counter()
        self.aggressors: Counter = Counter()
        self.treatments: Counter = Counter()
        self.nbbo_unavailable: Counter = Counter()
        self.gaps: Counter = Counter()
        self.journals: list[dict] = []
        self.first_event_ms: int | None = None
        self.last_event_ms: int | None = None
        self.cache_stats: Counter = Counter()

    # -- contracts --
    def _contract(self, instrument_id: int, symbol: str, underlying: str) -> tuple:
        entry = self._contracts.get(instrument_id)
        if entry is None:
            _root, expiration, kind, strike = parse_contract(symbol)
            entry = (self.session_date, underlying, symbol, kind, expiration, strike, instrument_id)
            self._contracts[instrument_id] = entry
        return entry

    def _parse_conditions(self, text: str) -> tuple[int, ...]:
        value = self._conditions.get(text)
        if value is None:
            value = tuple(int(code) for code in json.loads(text or "[]"))
            if len(self._conditions) >= 4096:
                self._conditions.clear()
            self._conditions[text] = value
        return value

    def run(self, journal: Path, *, expected_generation: str | None = None,
            normalizer_version: str | None = None) -> dict:
        """One journal file. A new journal is a new flow engine: its quote cache starts empty."""
        started = time.perf_counter()
        connection = _journal_connect(Path(journal), timeout_seconds=self._timeout, read_only=True)
        try:
            return self._run(connection, Path(journal), expected_generation, normalizer_version, started)
        finally:
            connection.close()

    def _run(self, connection: sqlite3.Connection, journal: Path, expected_generation, normalizer_version,
             started: float) -> dict:
        query_only = connection.execute("PRAGMA query_only").fetchone()[0]
        if int(query_only) != 1:
            raise ResearchBuildError("journal connection is not query_only")
        meta = connection.execute(
            "SELECT journal_generation,schema_version FROM journal_metadata WHERE singleton=1").fetchone()
        if meta is None:
            raise ResearchBuildError(f"{journal}: no journal metadata")
        generation = str(meta[0])
        if expected_generation is not None and generation != str(expected_generation):
            raise ResearchBuildError(f"{journal}: generation {generation} is not {expected_generation}")
        progress = connection.execute(
            "SELECT normalizer_version,committed_raw_offset,committed_event_offset FROM decoder_progress "
            "ORDER BY normalizer_version").fetchall()
        versions = {str(row[0]): (int(row[1]), int(row[2])) for row in progress}
        if normalizer_version is None:
            if len(versions) != 1:
                raise ResearchBuildError(f"{journal}: normalizer versions {sorted(versions)}; name one")
            normalizer_version = next(iter(versions))
        if normalizer_version not in versions:
            raise ResearchBuildError(f"{journal}: no decoder progress for {normalizer_version}")
        raw_bound, event_bound = versions[normalizer_version]
        max_event = connection.execute("SELECT COALESCE(MAX(event_offset),0) FROM normalized_events").fetchone()[0]
        max_raw = connection.execute("SELECT COALESCE(MAX(raw_offset),0) FROM raw_messages").fetchone()[0]
        unreadable = {int(row[0]) for row in connection.execute(
            "SELECT DISTINCT raw_offset FROM quarantined_events WHERE event_index<0 AND normalizer_version=?",
            (normalizer_version,))}
        quarantined = connection.execute(
            "SELECT COUNT(*) FROM quarantined_events WHERE normalizer_version=?", (normalizer_version,)).fetchone()[0]

        config = QuoteCacheConfig()
        cache = QuoteCache(QuoteCacheConfig(max_quotes_per_contract=config.max_quotes_per_contract,
                                            max_contracts=config.max_contracts * FLOW_SHARD_COUNT))
        continuity = FrameContinuity()
        counts = Counter()
        session_text = self._session_text
        semantics, aggression, trades_out = self._semantics, self._aggression, self._trades
        bars, quoted, traded = self._bars, self._quoted, self._traded
        contract_of, conditions_of = self._contract, self._parse_conditions
        current_raw = 0
        frame_session = frame_received = None
        frame_received_us: int | None = None
        first_ms, last_ms = self.first_event_ms, self.last_event_ms
        cursor = 0
        while True:
            rows = connection.execute(_EVENTS_SQL, (cursor, event_bound, normalizer_version,
                                                    self._chunk_rows)).fetchall()
            if not rows:
                break
            cursor = rows[-1][0]
            for (event_offset, raw_offset, event_index, instrument_id, symbol, underlying, kind, source_session,
                 sequence, time_ms, price_text, size_text, bid_text, ask_text, bid_size, ask_size, exchange,
                 conditions_json, quality, stream_session_id, message_number, received_at) in rows:
                counts["events"] += 1
                if raw_offset != current_raw:
                    if raw_offset < current_raw:
                        counts["frame_order_violations"] += 1
                    else:
                        if raw_offset > current_raw + 1:
                            # Frames without a normalized event (control frames): still checked, as the consumer does.
                            for frame in connection.execute(_FRAMES_BETWEEN_SQL, (current_raw, raw_offset)).fetchall():
                                counts["frames"] += 1
                                counts["frames_without_events"] += 1
                                reason = continuity.observe(int(frame[0]), str(frame[1]), int(frame[2]))
                                if int(frame[0]) in unreadable:
                                    reason = reason or GAP_UNREADABLE_FRAME
                                if reason is not None:
                                    self.gaps[reason] += 1
                                    cache.invalidate()
                        counts["frames"] += 1
                        reason = continuity.observe(raw_offset, str(stream_session_id), int(message_number))
                        if raw_offset in unreadable:
                            reason = reason or GAP_UNREADABLE_FRAME
                        if reason is not None:
                            self.gaps[reason] += 1
                            cache.invalidate()
                        current_raw = raw_offset
                        frame_session, frame_received, frame_received_us = stream_session_id, received_at, None
                in_session = source_session == session_text
                if kind == "Q":
                    counts["quotes"] += 1
                    if bid_text is None or ask_text is None:
                        counts["quotes_without_bid_or_ask"] += 1
                        continue
                    bid, ask = float(bid_text), float(ask_text)
                    if not (bid >= 0 and ask >= 0 and math.isfinite(bid) and math.isfinite(ask)):
                        counts["quotes_invalid"] += 1
                        continue
                    seq = sequence or 0
                    cache.update(QuoteMessage(symbol, None, None, bid, ask, bid_size or 0, ask_size or 0, time_ms,
                                              seq, raw_offset))
                    if not in_session:
                        counts["quotes_other_session"] += 1
                        continue
                    quoted.add(instrument_id)
                    contract_of(instrument_id, symbol, underlying)
                    key = (instrument_id, time_ms // 60_000)
                    bar = bars.get(key)
                    if bar is None:
                        bar = bars[key] = _Bar()
                    bar.quote((time_ms, seq, event_offset), bid, ask, bid_size or 0, ask_size or 0)
                elif kind == "T":
                    counts["prints"] += 1
                    if not in_session:
                        counts["prints_other_session"] += 1
                        continue
                    if price_text is None or size_text is None:
                        counts["prints_without_price_or_size"] += 1
                        continue
                    price = float(price_text)
                    try:
                        size = int(size_text)
                    except ValueError:
                        size = int(Decimal(size_text))
                    if not (price > 0 and math.isfinite(price) and size >= 1):
                        counts["prints_invalid"] += 1
                        continue
                    conditions = conditions_of(conditions_json)
                    verdict = semantics.classify(conditions)
                    lookup = cache.lookup(symbol, time_ms)
                    result = classify_aggression(price, None if verdict.is_multi_leg else lookup, verdict=verdict,
                                                 quote_listed=True, policy=aggression)
                    side, confidence = result.side_class.value, result.confidence.value
                    aggressor = per_print_aggressor(side, confidence)
                    quote = lookup.quote
                    if quote is None:
                        nbbo = (None, None, None, None, None, None, None, None, lookup.reason)
                        self.nbbo_unavailable[lookup.reason] += 1
                    else:
                        nbbo = (quote.bid, quote.ask, quote.bid_size, quote.ask_size, _mid(quote.bid, quote.ask),
                                quote.time_ms, lookup.age_ms, quote.seq, None)
                    if frame_received_us is None:
                        frame_received_us = _parse_stamp_us(frame_received)
                    premium = _decimal_premium(price_text, size)
                    contract = contract_of(instrument_id, symbol, underlying)
                    trades_out.add(underlying, contract + (
                        time_ms, frame_received_us, generation, str(frame_session), raw_offset, event_offset,
                        event_index, sequence, exchange, price, size, premium, conditions,
                        verdict.treatment.value, verdict.volume_eligible, verdict.is_multi_leg, verdict.is_cross,
                        verdict.is_floor, verdict.is_sweep, verdict.is_late,
                    ) + nbbo + (
                        side, confidence, None if result.position is None else float(result.position), aggressor,
                        verdict.reasons + result.reasons, quality,
                    ))
                    traded.add(instrument_id)
                    self.side_classes[side] += 1
                    self.aggressors[aggressor] += 1
                    self.treatments[verdict.treatment.value] += 1
                    counts["trade_rows"] += 1
                    key = (instrument_id, time_ms // 60_000)
                    bar = bars.get(key)
                    if bar is None:
                        bar = bars[key] = _Bar()
                    bar.trade((time_ms, event_offset), price, size, premium, verdict.volume_eligible, aggressor)
                else:
                    counts["other_kinds"] += 1
                    continue
                if in_session:
                    if first_ms is None or time_ms < first_ms:
                        first_ms = time_ms
                    if last_ms is None or time_ms > last_ms:
                        last_ms = time_ms
        self.first_event_ms, self.last_event_ms = first_ms, last_ms
        self.counts.update(counts)
        for name in ("evicted_contracts", "out_of_order", "duplicates", "too_old", "invalidations"):
            self.cache_stats[name] += getattr(cache, name)
        info = {
            "path": str(journal),
            "journal_generation": generation,
            "schema_version": int(meta[1]),
            "normalizer_version": normalizer_version,
            "decoder_committed_raw_offset": raw_bound,
            "decoder_committed_event_offset": event_bound,
            "max_raw_offset": int(max_raw),
            "max_event_offset": int(max_event),
            "read_event_offset_through": cursor,
            "quarantined_events": int(quarantined),
            "events": counts["events"],
            "frames_with_events": counts["frames"] - counts["frames_without_events"],
            "frames_without_events_checked": counts["frames_without_events"],
            "seconds": round(time.perf_counter() - started, 1),
            "query_only": True,
        }
        self.journals.append(info)
        return info

    def write_bars(self, writer: PartitionedWriter) -> list[dict]:
        """The minute bars, partition by partition, ordered by contract and minute."""
        order = sorted(self._bars, key=lambda key: (self._contracts[key[0]][1], self._contracts[key[0]][2], key[1]))
        for key in order:
            bar = self._bars[key]
            contract = self._contracts[key[0]]
            vwap = bar.premium / (bar.volume * MULTIPLIER) if bar.volume else None
            writer.add(contract[1], contract + (
                key[1] * 60_000, bar.quotes, bar.crossed,
                bar.bid_open, bar.bid_high, bar.bid_low, bar.bid_close,
                bar.ask_open, bar.ask_high, bar.ask_low, bar.ask_close,
                _mid(bar.bid_open, bar.ask_open), bar.mid_high, bar.mid_low, _mid(bar.bid_close, bar.ask_close),
                bar.spread_min, bar.spread_max, bar.bid_size_close, bar.ask_size_close,
                None if bar.open_key is None else bar.open_key[0], None if bar.close_key is None else bar.close_key[0],
                bar.prints, bar.excluded, bar.volume, round(bar.premium, 6) if bar.prints else 0.0, vwap,
                bar.bought, bar.sold, bar.last_price,
            ))
        self.counts["bars"] = len(order)
        self.counts["bars_with_quotes"] = sum(1 for bar in self._bars.values() if bar.quotes)
        return writer.close()

    def stats(self) -> dict:
        per_contract_minutes = Counter(key[0] for key, bar in self._bars.items() if bar.quotes)
        return {
            "counts": dict(sorted(self.counts.items())),
            "contracts_quoted": len(self._quoted),
            "contracts_traded": len(self._traded),
            "contracts_traded_never_quoted": len(self._traded - self._quoted),
            "underlyings": sorted({entry[1] for entry in self._contracts.values()}),
            "side_class": dict(sorted(self.side_classes.items())),
            "aggressor_side": dict(sorted(self.aggressors.items())),
            "treatment": dict(sorted(self.treatments.items())),
            "nbbo_unavailable": dict(sorted(self.nbbo_unavailable.items())),
            "gaps": dict(sorted(self.gaps.items())),
            "quote_cache": dict(sorted(self.cache_stats.items())),
            "first_event_time": None if self.first_event_ms is None else _ts_text(self.first_event_ms, "ts_ms"),
            "last_event_time": None if self.last_event_ms is None else _ts_text(self.last_event_ms, "ts_ms"),
            "quoted_minutes_per_contract": {
                "min": min(per_contract_minutes.values(), default=0),
                "median": sorted(per_contract_minutes.values())[len(per_contract_minutes) // 2]
                if per_contract_minutes else 0,
                "max": max(per_contract_minutes.values(), default=0),
            },
        }


# --- the database (read-only) ----------------------------------------------------------------------------------------

_CAPTURE_COLUMNS = ("capture_id", "session_date", "underlying", "equity_cutoff", "started_at", "observed_at", "state",
                    "pages", "contracts", "skipped_rows", "response_bytes", "reason")


class ResearchDatabase:
    """Reads for the chain datasets and journal discovery, on a read-only session (psycopg2 connection)."""

    def __init__(self, connection) -> None:
        self._connection = connection

    @classmethod
    def connect(cls, dsn_file: str | Path, *, role: str | None = "stocks_realtime_v2_app",
                statement_timeout_ms: int = 300_000) -> "ResearchDatabase":
        import psycopg2
        from psycopg2 import sql

        connection = psycopg2.connect(
            Path(dsn_file).read_text(encoding="utf-8").strip(),
            options=f"-c timezone=UTC -c default_transaction_read_only=on -c statement_timeout={statement_timeout_ms}"
                    " -c lock_timeout=5000 -c idle_in_transaction_session_timeout=600000",
            application_name="options-research-datasets",
        )
        try:
            connection.set_session(autocommit=True)
            with connection.cursor() as cursor:
                if role:
                    cursor.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))
            # A READ ONLY REPEATABLE READ transaction for the reads: one snapshot for the captures, the current table
            # and the daily close.
            connection.set_session(readonly=True, autocommit=False, isolation_level="REPEATABLE READ")
        except Exception:
            connection.close()
            raise
        return cls(connection)

    def read_only_facts(self) -> dict:
        with self._connection.cursor() as cursor:
            cursor.execute("SHOW default_transaction_read_only")
            default = cursor.fetchone()[0]
            cursor.execute("SHOW transaction_read_only")
            current = cursor.fetchone()[0]
            cursor.execute("SELECT current_user")
            user = cursor.fetchone()[0]
        if default != "on" or current != "on":
            raise ResearchBuildError(f"database session is not read-only ({default}/{current})")
        return {"default_transaction_read_only": default, "transaction_read_only": current, "role": user}

    def end_transaction(self) -> None:
        """End the read-only transaction (the next read starts a new snapshot), so no snapshot is held while the
        journal pass runs."""
        self._connection.rollback()

    def _rows(self, statement: str, parameters: Sequence = ()) -> list[dict]:
        with self._connection.cursor() as cursor:
            cursor.execute(statement, parameters)
            names = [column.name for column in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    def options_journals(self, session_date: date) -> list[dict]:
        start = datetime(session_date.year, session_date.month, session_date.day, tzinfo=UTC)
        return self._rows(
            "SELECT session_id::text AS session_id, journal_generation::text AS journal_generation, "
            "normalizer_version, status, started_at, ended_at, received_frame_count, admitted_market_message_count, "
            "last_raw_offset, last_event_offset, event_time_watermark FROM rt.stream_sessions "
            "WHERE feed='OPTIONS' AND journal_generation IS NOT NULL AND started_at>=%s AND started_at<%s "
            "ORDER BY started_at, session_id",
            (start, start + timedelta(days=1)))

    def captures(self, session_date: date) -> list[dict]:
        return self._rows(
            f"SELECT capture_id::text AS capture_id, {', '.join(_CAPTURE_COLUMNS[1:])} "
            "FROM rt.option_breadth_captures WHERE session_date=%s ORDER BY observed_at, capture_id",
            (session_date,))

    def current_rows(self, session_date: date, underlying: str, observed_at: datetime) -> list[dict]:
        return self._rows(
            f"SELECT {', '.join(BREADTH_COLUMNS)} FROM rt.option_breadth_current "
            "WHERE session_date=%s AND underlying=%s AND observed_at=%s ORDER BY contract_ticker",
            (session_date, underlying, observed_at))

    def daily_rows(self, session_date: date, *, batch: int = 5_000) -> Iterator[dict]:
        names = BREADTH_COLUMNS + ("final_capture", "snapshot_at", "snapshot_source", "source_reference")
        with self._connection.cursor(name=f"research_daily_{uuid.uuid4().hex[:8]}") as cursor:
            cursor.itersize = batch
            cursor.execute(
                f"SELECT {', '.join(names)} FROM rt.option_breadth_daily WHERE session_date=%s "
                "ORDER BY underlying, contract_ticker", (session_date,))
            for row in cursor:
                yield dict(zip(names, row))

    def flow_events(self, session_date: date, generations: Sequence[str]) -> list[dict]:
        return self._rows(
            "SELECT contract_ticker, source_seq, source_offset, side_class, side_confidence, quote_bid, quote_ask, "
            "spread_position, journal_generation::text AS journal_generation FROM rt.option_flow_events "
            "WHERE session_date=%s AND revision=1 AND journal_generation::text = ANY(%s)",
            (session_date, list(generations)))

    def close(self) -> None:
        try:
            self._connection.rollback()
        finally:
            self._connection.close()


# --- chain snapshots and the daily close -----------------------------------------------------------------------------

def _copy_identity(path: Path) -> tuple[str, int] | None:
    """(underlying, observed_at in us) of a chain copy file, from its first data row; None for an empty file."""
    with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            return row["underlying"], _parse_stamp_us(row["observed_at"])
    return None


def index_chain_copies(directory: Path | None) -> tuple[dict[tuple[str, int], Path], dict]:
    """Chain copies (QR4 layout chains/<HHMM>/<UNDERLYING>.csv.gz) by (underlying, observed_at)."""
    index: dict[tuple[str, int], Path] = {}
    stats = Counter()
    if directory is None:
        return index, {"directory": None}
    directory = Path(directory)
    if not directory.is_dir():
        raise InputNotReady(f"chain copies directory {directory} does not exist")
    for path in sorted(directory.glob("*/*.csv.gz")):
        stats["files"] += 1
        identity = _copy_identity(path)
        if identity is None:
            stats["empty_files"] += 1
            continue
        if identity in index:
            stats["duplicate_files"] += 1
            continue
        index[identity] = path
    return index, {"directory": str(directory), **dict(sorted(stats.items()))}


def _read_copy(path: Path) -> tuple[list[dict], str]:
    data = path.read_bytes()
    text = gzip.decompress(data).decode("utf-8")
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if tuple(reader.fieldnames or ()) != BREADTH_COLUMNS:
        raise ResearchBuildError(f"{path}: header is not the breadth columns")
    return list(reader), hashlib.sha256(data).hexdigest()


def build_chain_snapshots(db, *, session_date: date, copies: Path | None, writer: PartitionedWriter) -> dict:
    captures = db.captures(session_date)
    index, copy_stats = index_chain_copies(copies)
    used: set[tuple[str, int]] = set()
    states, sources, coverage = Counter(), Counter(), Counter()
    per_underlying: dict[str, Counter] = {}
    final: dict[str, dict] = {}
    incomplete: list[dict] = []
    rows_total = 0
    order = sorted(captures, key=lambda c: (c["underlying"], c["observed_at"], c["capture_id"]))
    for capture in order:
        underlying = capture["underlying"]
        states[capture["state"]] += 1
        key = (underlying, _us(capture["observed_at"]))
        path = index.get(key)
        if path is not None:
            raw_rows, digest = _read_copy(path)
            source = COPY_SOURCE
            reference = f"{path.relative_to(Path(copies)).as_posix()} sha256:{digest}"
            used.add(key)
        else:
            raw_rows = db.current_rows(session_date, underlying, capture["observed_at"])
            source, reference = CURRENT_SOURCE, CURRENT_REFERENCE
        typed = sorted((typed_row(BREADTH_TYPED_COLUMNS, row) for row in raw_rows), key=lambda row: row[1])
        bad = sum(1 for row in typed if row[0] != session_date or row[2] != underlying or row[31] != key[1])
        if bad:
            raise ResearchBuildError(f"capture {capture['capture_id']}: {bad} rows of another session/name/time")
        # capture_rows == capture_contracts: the whole capture is here (an exact replay input); fewer: a partial copy.
        extra = (capture["capture_id"], capture["state"], capture["contracts"], len(typed), _us(capture["started_at"]),
                 source, reference)
        for row in typed:
            writer.add(underlying, row + extra)
        count = len(typed)
        rows_total += count
        if capture["state"] == "FAILED":
            status = "CAPTURE_FAILED"
        else:
            status = ("COMPLETE" if count == capture["contracts"] else "MISSING" if count == 0
                      else "MORE_ROWS" if count > capture["contracts"] else "PARTIAL")
        coverage[status] += 1
        if count:
            sources[source] += 1
        if status != "COMPLETE" and len(incomplete) < 20:
            incomplete.append({"capture_id": capture["capture_id"], "underlying": underlying,
                               "observed_at": capture["observed_at"].isoformat(), "state": capture["state"],
                               "contracts": capture["contracts"], "rows": count, "source": source})
        bucket = per_underlying.setdefault(underlying, Counter())
        bucket["captures"] += 1
        bucket["rows"] += count
        if capture["state"] == "COMPLETE":
            final[underlying] = {"capture": capture, "source": source, "rows": typed}
    # Cross-check: each name's final complete capture from its copy against the rows still in the current table.
    compared = Counter()
    for underlying in sorted(final):
        item = final[underlying]
        if item["source"] != COPY_SOURCE:
            continue
        current = sorted((typed_row(BREADTH_TYPED_COLUMNS, row) for row in
                          db.current_rows(session_date, underlying, item["capture"]["observed_at"])),
                         key=lambda row: row[1])
        compared["captures"] += 1
        compared["rows_equal" if current == item["rows"] else "rows_differ"] += 1
    orphans = sorted(str(path.relative_to(Path(copies)).as_posix()) for key, path in index.items() if key not in used)
    return {
        "rows": rows_total,
        "captures": len(captures),
        "capture_states": dict(sorted(states.items())),
        "captures_by_source": dict(sorted(sources.items())),
        "coverage": dict(sorted(coverage.items())),
        "incomplete_captures": incomplete,
        "per_underlying": {name: dict(counter) for name, counter in sorted(per_underlying.items())},
        "copies": {**copy_stats, "used": len(used), "orphans": len(orphans), "orphan_examples": orphans[:10]},
        "final_capture_copy_vs_current_table": dict(sorted(compared.items())),
    }


def build_chain_daily(db, *, session_date: date, writer: PartitionedWriter) -> dict:
    rows = 0
    final, sources = Counter(), Counter()
    for row in db.daily_rows(session_date):
        typed = typed_row(CHAIN_DAILY_COLUMNS, row)
        if typed[0] != session_date:
            raise ResearchBuildError("daily close row of another session")
        writer.add(typed[2], typed)
        rows += 1
        final[bool(typed[32])] += 1
        sources[typed[34]] += 1
    return {"rows": rows, "final_capture": {"true": final[True], "false": final[False]},
            "snapshot_source": dict(sorted(sources.items()))}


# --- build, manifest, publish ----------------------------------------------------------------------------------------

def _canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def build_identity(session_date: date, fmt: str, datasets: Mapping[str, Mapping]) -> str:
    """What the build is: its files (path, rows, sha256) and columns; never when or how fast it was built."""
    body = {
        "contract": CONTRACT,
        "session_date": session_date.isoformat(),
        "format": fmt,
        "datasets": {
            name: {"status": item["status"], "columns": item["columns"],
                   "files": [[f["path"], f["rows"], f["sha256"]] for f in item["files"]]}
            for name, item in sorted(datasets.items())
        },
    }
    return hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()


def manifest_path(root: Path, session_date: date) -> Path:
    return Path(root) / MANIFEST_DIR / f"session_date={session_date.isoformat()}.json"


def _dataset_session_dir(root: Path, dataset: str, session_date: date) -> Path:
    return Path(root) / dataset / f"session_date={session_date.isoformat()}"


def _published_files(directory: Path, base: Path) -> dict[str, str]:
    return {path.relative_to(base).as_posix(): file_sha256(path)
            for path in sorted(directory.rglob("*")) if path.is_file()}


def publish(staging: Path, root: Path, session_date: date, manifest: dict) -> str:
    """BUILT, or ALREADY_BUILT when the same build is already there; DifferentBuildExists when another one is."""
    root = Path(root)
    target_manifest = manifest_path(root, session_date)
    if target_manifest.exists():
        existing = json.loads(target_manifest.read_text(encoding="utf-8"))
        if existing.get("build_identity") == manifest["build_identity"]:
            return "ALREADY_BUILT"
        raise DifferentBuildExists(
            f"{target_manifest} holds build {existing.get('build_identity')}; this build is "
            f"{manifest['build_identity']}; it is never overwritten (move the old build aside to rebuild)")
    # No manifest: an earlier publish may have stopped half way. Its datasets must equal this build's, file for file.
    moves = []
    for name in DATASETS:
        source = _dataset_session_dir(staging, name, session_date)
        target = _dataset_session_dir(root, name, session_date)
        wanted = _published_files(source, staging) if source.exists() else {}
        if target.exists():
            present = _published_files(target, root)
            if present != wanted:
                raise DifferentBuildExists(f"{target} exists without a manifest and differs from this build")
            continue
        if source.exists():
            moves.append((source, target))
    for source, target in moves:
        target.parent.mkdir(parents=True, exist_ok=True)
        os.rename(source, target)
    target_manifest.parent.mkdir(parents=True, exist_ok=True)
    temporary = target_manifest.with_name(target_manifest.name + f".tmp-{os.getpid()}")
    temporary.write_text(json.dumps(manifest, indent=1, sort_keys=False, default=str) + "\n", encoding="utf-8")
    os.replace(temporary, target_manifest)
    return "BUILT"


@dataclass
class BuildRequest:
    session_date: date
    output_root: Path
    journals: Sequence[Path] = ()
    expected_generations: Sequence[str | None] = ()
    chain_copies: Path | None = None
    fmt: str = "auto"
    require_daily: bool = True
    allow_open_session: bool = False
    keep_staging: bool = False
    normalizer_version: str | None = None
    journal_root: Path = DEFAULT_JOURNAL_ROOT
    chunk_rows: int = 20_000
    trade_flush_rows: int = 32_768


@dataclass
class BuildResult:
    status: str
    manifest: dict
    manifest_path: Path
    staging: Path | None = None


def _semantics_identity(semantics) -> dict:
    pin = getattr(semantics, "pin", None)
    return {
        "version": getattr(semantics, "version", None),
        "semantics_sha256": getattr(semantics, "semantics_sha256", None),
        "payload_sha256": None if pin is None else pin.payload_sha256,
        "provenance": None if pin is None else pin.provenance,
    }


def classification_identity(semantics, aggression: AggressionPolicy) -> dict:
    config = QuoteCacheConfig()
    return {
        "source": "realtime.option_flow (flow role): QuoteCache + classify_aggression, journal arrival order",
        "aggression_version": AGGRESSION_VERSION,
        "aggression_policy": {"version": aggression.version, "fresh_quote_ms": aggression.fresh_quote_ms,
                              "stale_quote_ms": aggression.stale_quote_ms},
        "quote_cache": {"max_quotes_per_contract": config.max_quotes_per_contract,
                        "max_contracts": config.max_contracts * FLOW_SHARD_COUNT,
                        "flow_shards": FLOW_SHARD_COUNT},
        "quote_lookup": "newest quote stamped at or before the print's millisecond among those already received",
        "gaps_clear_quote_cache": [GAP_SESSION_CHANGED, GAP_OFFSET_HOLE, GAP_MESSAGE_HOLE, GAP_UNREADABLE_FRAME],
        "condition_semantics": _semantics_identity(semantics),
        "aggressor_side": {"rule": AGGRESSOR_SIDE_POLICY.version + " per print",
                           "bought": f"{_ASK} at {sorted(_COUNTED_CONFIDENCE)}",
                           "sold": f"{_BID} at {sorted(_COUNTED_CONFIDENCE)}", "unclear": "anything else"},
        "multiplier": MULTIPLIER,
    }


def resolve_journals(request: BuildRequest, db) -> tuple[list[Path], list[str | None], list[dict]]:
    if request.journals:
        expected = list(request.expected_generations) or [None] * len(request.journals)
        return [Path(path) for path in request.journals], expected, []
    if db is None:
        raise InputNotReady("no journal given and no database to find the session's journals")
    sessions = db.options_journals(request.session_date)
    if not sessions:
        raise InputNotReady(f"no Options stream session with a journal on {request.session_date}")
    paths, expected = [], []
    for row in sessions:
        path = Path(request.journal_root) / row["journal_generation"] / JOURNAL_FILE
        if not path.is_file():
            raise InputNotReady(f"journal {path} of stream session {row['session_id']} is not there")
        paths.append(path)
        expected.append(row["journal_generation"])
    return paths, expected, sessions


def build_session(request: BuildRequest, *, db=None, semantics=None, now: datetime | None = None,
                  log: Callable[[str], None] | None = None) -> BuildResult:
    """Build one session's datasets into staging, then publish them (see `publish`)."""
    log = log or (lambda message: None)
    started_wall = datetime.now(UTC)
    started = time.perf_counter()
    session_date = request.session_date
    if not request.allow_open_session:
        try:
            require_closed_session(session_date, now=now or started_wall)
        except SessionStillOpen as error:
            raise InputNotReady(str(error)) from error
    fmt, fmt_reason = output_format(request.fmt)
    if semantics is None:
        from .option_flow.conditions import load_default_live_semantics

        semantics = load_default_live_semantics()
    aggression = AggressionPolicy()
    root = Path(request.output_root)
    root.mkdir(parents=True, exist_ok=True)
    staging = root / STAGING_DIR / f"session_date={session_date.isoformat()}.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    staging.mkdir(parents=True)
    phases: dict[str, dict] = {}
    datasets: dict[str, dict] = {}
    inputs: dict[str, Any] = {}
    try:
        db_facts = db.read_only_facts() if db is not None else None
        journals, expected, stream_sessions = resolve_journals(request, db)
        if db is not None and hasattr(db, "end_transaction"):
            db.end_transaction()
        inputs["database"] = db_facts
        inputs["stream_sessions"] = [
            {key: (value.isoformat() if isinstance(value, datetime) else value) for key, value in row.items()}
            for row in stream_sessions]

        # 1. The journal pass: trades (streamed out) and the minute bars (kept until the end).
        phase_started = time.perf_counter()
        trades = PartitionedWriter(staging, "trades", session_date, fmt, flush_rows=request.trade_flush_rows)
        journal_pass = JournalPass(session_date=session_date, trades=trades, semantics=semantics,
                                   aggression=aggression, chunk_rows=request.chunk_rows)
        for path, generation in zip(journals, expected):
            log(f"journal {path}")
            journal_pass.run(path, expected_generation=generation, normalizer_version=request.normalizer_version)
        trade_files = trades.close()
        phases["trades"] = {"seconds": round(time.perf_counter() - phase_started, 1), "peak_rss_mb": peak_rss_mb()}
        phase_started = time.perf_counter()
        bars = PartitionedWriter(staging, "nbbo_1m", session_date, fmt)
        bar_files = journal_pass.write_bars(bars)
        phases["nbbo_1m"] = {"seconds": round(time.perf_counter() - phase_started, 1), "peak_rss_mb": peak_rss_mb()}
        journal_stats = journal_pass.stats()
        inputs["journals"] = journal_pass.journals
        datasets["trades"] = _dataset_entry("trades", trade_files, "BUILT", journal_stats)
        datasets["nbbo_1m"] = _dataset_entry("nbbo_1m", bar_files, "BUILT", {
            "bars": journal_pass.counts["bars"], "bars_with_quotes": journal_pass.counts["bars_with_quotes"],
            "contracts": journal_stats["contracts_quoted"],
            "quoted_minutes_per_contract": journal_stats["quoted_minutes_per_contract"]})
        if not journals or journal_pass.counts["events"] == 0:
            raise InputNotReady("the session's journal holds no events")

        # 2. The chains (database, one read-only snapshot).
        if db is not None:
            phase_started = time.perf_counter()
            writer = PartitionedWriter(staging, "chain_snapshots", session_date, fmt)
            snapshot_stats = build_chain_snapshots(db, session_date=session_date, copies=request.chain_copies,
                                                   writer=writer)
            datasets["chain_snapshots"] = _dataset_entry("chain_snapshots", writer.close(), "BUILT", snapshot_stats)
            phases["chain_snapshots"] = {"seconds": round(time.perf_counter() - phase_started, 1),
                                         "peak_rss_mb": peak_rss_mb()}
            phase_started = time.perf_counter()
            writer = PartitionedWriter(staging, "chain_daily", session_date, fmt)
            daily_stats = build_chain_daily(db, session_date=session_date, writer=writer)
            daily_files = writer.close()
            if daily_stats["rows"] == 0 and request.require_daily:
                raise InputNotReady(f"rt.option_breadth_daily has no rows for {session_date} (H1 not run yet)")
            datasets["chain_daily"] = _dataset_entry("chain_daily", daily_files,
                                                     "BUILT" if daily_stats["rows"] else "EMPTY", daily_stats)
            phases["chain_daily"] = {"seconds": round(time.perf_counter() - phase_started, 1),
                                     "peak_rss_mb": peak_rss_mb()}
        else:
            for name in ("chain_snapshots", "chain_daily"):
                datasets[name] = _dataset_entry(name, [], "SKIPPED_NO_DATABASE", {})
        inputs["chain_copies"] = None if request.chain_copies is None else str(request.chain_copies)

        identity = build_identity(session_date, fmt, datasets)
        manifest = {
            "contract": CONTRACT,
            "session_date": session_date.isoformat(),
            "build_identity": identity,
            "format": fmt,
            "format_reason": fmt_reason,
            "layout": "<dataset>/session_date=<D>/underlying=<U>/part-00000.<format> (Hive); session_date and "
                      "underlying are also columns of every file",
            "datasets": datasets,
            "classification": classification_identity(semantics, aggression),
            "inputs": inputs,
            "build": {
                "started_at": started_wall.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "seconds": round(time.perf_counter() - started, 1),
                "phases": phases,
                "peak_rss_mb": peak_rss_mb(),
                "pid": os.getpid(),
            },
        }
        status = publish(staging, root, session_date, manifest)
        return BuildResult(status=status, manifest=manifest, manifest_path=manifest_path(root, session_date),
                           staging=staging if request.keep_staging else None)
    finally:
        if not request.keep_staging:
            shutil.rmtree(staging, ignore_errors=True)
            try:
                (root / STAGING_DIR).rmdir()
            except OSError:
                pass


def _dataset_entry(name: str, files: list[dict], status: str, stats: dict) -> dict:
    return {
        "status": status,
        "rows": sum(item["rows"] for item in files),
        "bytes": sum(item["bytes"] for item in files),
        "order": DATASET_ORDER[name],
        "columns": [[column, kind] for column, kind in DATASET_COLUMNS[name]],
        "files": files,
        "stats": stats,
    }


# --- validation against the flow role's stored prints (read-only, reported, never part of the build) -----------------

def read_dataset_rows(root: Path, manifest: Mapping, dataset: str, columns: Sequence[str]) -> Iterator[dict]:
    for item in manifest["datasets"][dataset]["files"]:
        path = Path(root) / item["path"]
        if manifest["format"] == FORMAT_PARQUET:
            import pyarrow.parquet as pq

            parquet = pq.ParquetFile(str(path))
            for batch in parquet.iter_batches(columns=list(columns), batch_size=65_536):
                yield from batch.to_pylist()
        else:
            with gzip.open(path, "rt", encoding="ascii") as handle:
                for line in handle:
                    document = json.loads(line)
                    yield {name: document[name] for name in columns}


def validate_against_flow_events(root: Path, manifest: Mapping, db) -> dict:
    """Each print the flow role stored (rt.option_flow_events, revision 1, same journal generation) against this build's
    row of the same contract and sequence: side class, confidence, quote and spread position."""
    session_date = date.fromisoformat(manifest["session_date"])
    generations = [item["journal_generation"] for item in manifest["inputs"]["journals"]]
    stored = {(row["contract_ticker"], int(row["source_seq"])): row
              for row in db.flow_events(session_date, generations)}
    counts = Counter()
    examples = []
    wanted = set(stored)
    for row in read_dataset_rows(root, manifest, "trades",
                                 ("contract_ticker", "source_sequence", "raw_offset", "side_class", "side_confidence",
                                  "nbbo_bid", "nbbo_ask", "spread_position", "treatment")):
        key = (row["contract_ticker"], row["source_sequence"])
        if key not in wanted:
            continue
        wanted.discard(key)
        flow = stored[key]
        counts["matched"] += 1
        problems = []
        if flow["side_class"] != row["side_class"]:
            problems.append("side_class")
        if flow["side_confidence"] != row["side_confidence"]:
            problems.append("side_confidence")
        if flow["quote_bid"] is not None or flow["quote_ask"] is not None:
            if (row["nbbo_bid"] is None or abs(float(flow["quote_bid"]) - row["nbbo_bid"]) > 1e-9
                    or abs(float(flow["quote_ask"]) - row["nbbo_ask"]) > 1e-9):
                problems.append("quote")
        if (flow["spread_position"] is None) != (row["spread_position"] is None) or (
                flow["spread_position"] is not None
                and abs(float(flow["spread_position"]) - row["spread_position"]) > 1e-4):
            problems.append("spread_position")
        if flow["source_offset"] is not None and int(flow["source_offset"]) != row["raw_offset"]:
            problems.append("raw_offset")
        for problem in problems:
            counts[f"mismatch_{problem}"] += 1
        if problems:
            counts["rows_with_mismatch"] += 1
            if len(examples) < 10:
                examples.append({"contract": key[0], "seq": key[1], "problems": problems,
                                 "flow": {name: (str(value) if value is not None else None)
                                          for name, value in flow.items()},
                                 "build": row})
        else:
            counts["rows_equal"] += 1
    counts["stored_prints"] = len(stored)
    counts["stored_prints_missing_from_build"] = len(wanted)
    return {"counts": dict(sorted(counts.items())), "examples": examples}
