from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import threading
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Iterable
from uuid import UUID, uuid4

from .contracts import AssetClass, MarketChannel, MarketFeed, RawMessageEnvelope


if TYPE_CHECKING:
    from .normalizer import NormalizationBatch


JOURNAL_SCHEMA_VERSION = 1
JOURNAL_CODEC = "sqlite-wal-raw-v1"

# G102 R103: journal read cost on heavy days. A fast reader (a) takes the consumer's read limit into the SQL, so a
# consumer held at a window barrier no longer reads, converts and drops up to `limit` rows past it on every pass, and
# (b) converts normalized rows from plain tuples with small caches for repeated values. Same records, same order, same
# errors either way. Permanent since r189 (Nov 26 2026) on the two roles that ran it live since Nov 20 (was
# REALTIME_V3_JOURNAL_FAST_READ=ON on realtime-v3-options-p8-flow and -market-state only): those roles call
# `use_journal_fast_read()` at process start (scripts/run_advanced_options_v3_production.py); every other process
# (Equity ingress, bridge, acquisition, window, Options ingress) reads as it always did. No environment switch.
_PROCESS_FAST_READ = False


def use_journal_fast_read() -> None:
    """Readers built from now on in this process read fast (the Options flow and market-state roles only)."""
    global _PROCESS_FAST_READ
    _PROCESS_FAST_READ = True


def journal_fast_read_in_process() -> bool:
    return _PROCESS_FAST_READ


# G102 R102 (Nov 21): the window barrier `RawJournalReader.offsets_at`. OFF (default, unset, blank) = the reads as
# before: each SELECT in autocommit, so each sees its own WAL snapshot, and a commit landing between the first-later
# query and the barrier row can publish a barrier one event past the cutoff (Nov 20 E:19:05). ON = a reader built from
# now on (a) runs offsets_at's statements in one read transaction, so they all see one snapshot, and (b) keeps the
# answer per cutoff once a credible later event exists (event offsets follow commit order and frames commit whole, so
# that answer is final); never while no later event exists. The kept answer is tied to the journal path and generation
# and is checked against its rows on every use. Anything else and the reader (and the role) refuses to start.
JOURNAL_BARRIER_SNAPSHOT_ENV = "REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT"
JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT = "JOURNAL_BARRIER_SNAPSHOT_SETTING"
_JOURNAL_BARRIER_SNAPSHOT_MODES = frozenset({"OFF", "ON"})
# Kept barriers per reader. A session has ~80 window cutoffs plus the flow snapshot times; the oldest goes first.
JOURNAL_BARRIER_CACHE_LIMIT = 4096


def journal_barrier_snapshot_mode(environ=None) -> str:
    """OFF or ON from REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT (unset or blank = OFF); any other value raises."""
    raw = (os.environ if environ is None else environ).get(JOURNAL_BARRIER_SNAPSHOT_ENV)
    value = str(raw or "").strip().upper() or "OFF"
    if value not in _JOURNAL_BARRIER_SNAPSHOT_MODES:
        raise ValueError(f"{JOURNAL_BARRIER_SNAPSHOT_ENV} must be OFF or ON, not {raw!r}")
    return value


def announce_journal_barrier_snapshot(role: str, environ=None) -> str:
    """Check the switch when a role starts (an invalid value raises here); one setting line on stderr only when the
    key is set, so an unset key stays silent as before."""
    environment = os.environ if environ is None else environ
    mode = journal_barrier_snapshot_mode(environment)
    if str(environment.get(JOURNAL_BARRIER_SNAPSHOT_ENV) or "").strip():
        print(
            f"{JOURNAL_BARRIER_SNAPSHOT_SETTING_EVENT} "
            + json.dumps(
                {
                    "setting": JOURNAL_BARRIER_SNAPSHOT_ENV,
                    "mode": mode,
                    "role": str(role),
                    "cache_limit": JOURNAL_BARRIER_CACHE_LIMIT if mode == "ON" else 0,
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    return mode


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _stamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("journal timestamps must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_stamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(
        timezone.utc
    )


def _check_read_bound(value: int | None, name: str) -> None:
    if value is not None and (type(value) is not int or value < 0):
        raise ValueError(f"{name} must be a nonnegative integer")


# G102 R103 fast normalized read: the columns of NormalizedJournalRecord in field order.
_FAST_NORMALIZED_SQL = (
    "SELECT n.event_offset, n.raw_offset, n.event_index, n.normalizer_version, r.journal_generation, "
    "r.stream_session_id, n.instrument_id, n.provider_symbol, n.underlying, n.asset_class, n.shard_id, "
    "n.event_kind, n.source_session, n.source_sequence, n.source_timestamp, n.source_timestamp_unit, n.event_at, "
    "n.price_text, n.size_text, n.bid_text, n.ask_text, n.bid_size, n.ask_size, n.exchange, n.conditions_json, "
    "n.quality, n.reason_codes_json, n.details_json, n.payload_sha256, r.received_at, n.committed_at "
    "FROM normalized_events AS n JOIN raw_messages AS r ON r.raw_offset = n.raw_offset "
)
# Nov 24 (REALTIME_V3_MARKET_STATE_ROUTER_READ=LEAN): what the detector router reads of an event (offset, symbol,
# kind, event time, size, the details text) and what the source checks of it (normalizer, asset class, generation,
# stream session), instead of all 31 columns.
_ROUTER_VIEW_SQL = (
    "SELECT n.event_offset, n.provider_symbol, n.event_kind, n.event_at, n.size_text, n.details_json, "
    "n.normalizer_version, n.asset_class, r.journal_generation, r.stream_session_id "
    "FROM normalized_events AS n JOIN raw_messages AS r ON r.raw_offset = n.raw_offset "
)
_FAST_CACHE_LIMIT = 4096
_ASSET_CLASS_BY_VALUE = {member.value: member for member in AssetClass}
_CHANNEL_BY_VALUE = {member.value: member for member in MarketChannel}
_IMMUTABLE_JSON_ITEMS = (int, float, str, bool, type(None))


def _json_tuple(text: str, cache: dict) -> tuple:
    """tuple(json.loads(text)) as the row path builds it; kept for reuse only when every item is immutable."""
    value = tuple(json.loads(text))
    if all(type(item) in _IMMUTABLE_JSON_ITEMS for item in value):
        cache[text] = value
    return value


@dataclass(frozen=True, slots=True)
class JournalCommit:
    generation: UUID
    first_offset: int
    last_offset: int
    inserted_count: int
    duplicate_count: int
    payload_bytes: int
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class RawJournalRecord:
    raw_offset: int
    generation: UUID
    stream_session_id: UUID
    message_number: int
    feed: MarketFeed
    received_at: datetime
    received_monotonic_ns: int
    payload: bytes
    payload_sha256: str
    schema_version: int
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class JournalHealth:
    generation: UUID
    journal_mode: str
    synchronous: int
    schema_version: int
    last_offset: int
    page_count: int
    page_size: int

    @property
    def allocated_bytes(self) -> int:
        return self.page_count * self.page_size


@dataclass(frozen=True, slots=True)
class NormalizedCommit:
    generation: UUID
    normalizer_version: str
    committed_raw_offset: int
    committed_event_offset: int
    event_count: int
    quarantine_count: int
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class DecoderProgress:
    generation: UUID
    normalizer_version: str
    committed_raw_offset: int
    committed_event_offset: int
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class NormalizedJournalRecord:
    event_offset: int
    raw_offset: int
    event_index: int
    normalizer_version: str
    journal_generation: UUID
    stream_session_id: UUID
    instrument_id: int
    provider_symbol: str
    underlying: str
    asset_class: AssetClass
    shard_id: int
    event_kind: MarketChannel
    source_session: date
    source_sequence: int | None
    source_timestamp: int
    source_timestamp_unit: str
    event_at: datetime
    price: Decimal | None
    size: Decimal | None
    bid: Decimal | None
    ask: Decimal | None
    bid_size: int | None
    ask_size: int | None
    exchange: int | None
    conditions: tuple[int, ...]
    quality: str
    reason_codes: tuple[str, ...]
    details_json: str
    payload_sha256: str
    received_at: datetime
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class QuarantineJournalRecord:
    raw_offset: int
    event_index: int
    normalizer_version: str
    reason_code: str
    payload_sha256: str
    committed_at: datetime


@dataclass(frozen=True, slots=True)
class JournalRecoveryState:
    generation: UUID
    schema_version: int
    raw_committed_offset: int
    normalized_committed_raw_offset: int
    normalized_committed_event_offset: int
    quarantine_count: int
    integrity_check: str


def journal_files_sha256(path: str | Path) -> str:
    journal = Path(path)
    if not journal.is_file():
        raise FileNotFoundError(journal)
    digest = hashlib.sha256()
    for suffix in ("", "-wal"):
        candidate = Path(str(journal) + suffix)
        if not candidate.is_file():
            continue
        size = candidate.stat().st_size
        if suffix == "-wal" and size == 0:
            continue
        digest.update(suffix.encode("ascii"))
        digest.update(size.to_bytes(8, "big"))
        with candidate.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    return digest.hexdigest()


def checkpoint_journal_wal(
    path: str | Path,
    *,
    timeout_seconds: float = 5.0,
) -> tuple[int, int]:
    journal = Path(path)
    if not journal.is_file():
        raise FileNotFoundError(journal)
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    connection = _connect(
        journal,
        timeout_seconds=timeout_seconds,
        read_only=False,
    )
    try:
        busy, logged, checkpointed = (
            int(value)
            for value in connection.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
        )
    finally:
        connection.close()
    if busy or logged != checkpointed:
        raise RuntimeError("SQLite WAL checkpoint did not fully truncate")
    return logged, checkpointed


def _connect(path: Path, *, timeout_seconds: float, read_only: bool) -> sqlite3.Connection:
    if read_only:
        connection = sqlite3.connect(
            path.resolve().as_uri() + "?mode=ro",
            uri=True,
            timeout=timeout_seconds,
        )
        connection.execute("PRAGMA query_only=ON")
    else:
        connection = sqlite3.connect(path, timeout=timeout_seconds)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute(f"PRAGMA busy_timeout={int(timeout_seconds * 1000)}")
    return connection


class RawJournalWriter:
    def __init__(
        self,
        path: str | Path,
        *,
        generation: UUID | None = None,
        timeout_seconds: float = 5.0,
        clock=_utc_now,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.parent.is_dir():
            raise ValueError("journal parent must be a local directory")
        self._owner_thread = threading.get_ident()
        self._clock = clock
        self._connection = _connect(
            self.path,
            timeout_seconds=timeout_seconds,
            read_only=False,
        )
        mode = self._connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            self._connection.close()
            raise RuntimeError("SQLite journal_mode WAL is required")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.execute("PRAGMA wal_autocheckpoint=1000")
        self._initialize(generation)

    def _assert_owner(self) -> None:
        if threading.get_ident() != self._owner_thread:
            raise RuntimeError("raw journal writer may only be used by its owner thread")

    def _initialize(self, requested_generation: UUID | None) -> None:
        self._connection.executescript(
            """
            BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS journal_metadata (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                journal_generation TEXT NOT NULL,
                schema_version INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                CHECK (schema_version > 0)
            );
            CREATE TABLE IF NOT EXISTS raw_messages (
                raw_offset INTEGER PRIMARY KEY AUTOINCREMENT,
                journal_generation TEXT NOT NULL,
                stream_session_id TEXT NOT NULL,
                message_number INTEGER NOT NULL,
                feed TEXT NOT NULL,
                received_at TEXT NOT NULL,
                received_monotonic_ns INTEGER NOT NULL,
                byte_length INTEGER NOT NULL,
                payload BLOB NOT NULL,
                payload_sha256 TEXT NOT NULL,
                schema_version INTEGER NOT NULL,
                committed_at TEXT NOT NULL,
                UNIQUE (stream_session_id, message_number),
                CHECK (message_number >= 0),
                CHECK (feed IN ('STOCKS', 'OPTIONS')),
                CHECK (received_monotonic_ns >= 0),
                CHECK (byte_length > 0 AND byte_length = length(payload)),
                CHECK (length(payload_sha256) = 64),
                CHECK (schema_version > 0)
            );
            CREATE TABLE IF NOT EXISTS normalized_events (
                event_offset INTEGER PRIMARY KEY AUTOINCREMENT,
                raw_offset INTEGER NOT NULL REFERENCES raw_messages(raw_offset),
                event_index INTEGER NOT NULL,
                normalizer_version TEXT NOT NULL,
                instrument_id INTEGER NOT NULL,
                provider_symbol TEXT NOT NULL,
                underlying TEXT NOT NULL,
                asset_class TEXT NOT NULL,
                shard_id INTEGER NOT NULL,
                event_kind TEXT NOT NULL,
                source_session TEXT NOT NULL,
                source_sequence INTEGER,
                source_timestamp INTEGER NOT NULL,
                source_timestamp_unit TEXT NOT NULL,
                event_at TEXT NOT NULL,
                price_text TEXT,
                size_text TEXT,
                bid_text TEXT,
                ask_text TEXT,
                bid_size INTEGER,
                ask_size INTEGER,
                exchange INTEGER,
                conditions_json TEXT NOT NULL,
                quality TEXT NOT NULL,
                reason_codes_json TEXT NOT NULL,
                details_json TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                committed_at TEXT NOT NULL,
                UNIQUE (raw_offset, event_index, normalizer_version),
                CHECK (event_index >= 0),
                CHECK (instrument_id > 0),
                CHECK (asset_class IN ('EQUITY', 'OPTION')),
                CHECK (shard_id >= 0),
                CHECK (event_kind IN ('T', 'Q', 'AM')),
                CHECK (source_timestamp_unit = 'ms'),
                CHECK (length(payload_sha256) = 64),
                CHECK (json_valid(conditions_json)),
                CHECK (json_valid(reason_codes_json)),
                CHECK (json_valid(details_json))
            );
            CREATE INDEX IF NOT EXISTS idx_normalized_event_shard_offset
                ON normalized_events (shard_id, event_offset);
            CREATE INDEX IF NOT EXISTS idx_normalized_event_instrument_time
                ON normalized_events (instrument_id, source_timestamp, event_offset);
            CREATE TABLE IF NOT EXISTS quarantined_events (
                raw_offset INTEGER NOT NULL REFERENCES raw_messages(raw_offset),
                event_index INTEGER NOT NULL,
                normalizer_version TEXT NOT NULL,
                reason_code TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                committed_at TEXT NOT NULL,
                PRIMARY KEY (raw_offset, event_index, normalizer_version),
                CHECK (event_index >= -1),
                CHECK (trim(reason_code) <> ''),
                CHECK (length(payload_sha256) = 64)
            );
            CREATE TABLE IF NOT EXISTS decoder_progress (
                normalizer_version TEXT PRIMARY KEY,
                journal_generation TEXT NOT NULL,
                committed_raw_offset INTEGER NOT NULL,
                committed_event_offset INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                CHECK (committed_raw_offset >= 0),
                CHECK (committed_event_offset >= 0)
            );
            COMMIT;
            """
        )
        row = self._connection.execute(
            "SELECT journal_generation, schema_version "
            "FROM journal_metadata WHERE singleton = 1"
        ).fetchone()
        if row is None:
            generation = requested_generation or uuid4()
            with self._connection:
                self._connection.execute(
                    "INSERT INTO journal_metadata "
                    "(singleton, journal_generation, schema_version, created_at) "
                    "VALUES (1, ?, ?, ?)",
                    (
                        str(generation),
                        JOURNAL_SCHEMA_VERSION,
                        _stamp(self._clock()),
                    ),
                )
        else:
            generation = UUID(row["journal_generation"])
            if row["schema_version"] != JOURNAL_SCHEMA_VERSION:
                self._connection.close()
                raise RuntimeError("unsupported raw journal schema version")
            if requested_generation is not None and requested_generation != generation:
                self._connection.close()
                raise RuntimeError("journal generation does not match the existing file")
        self.generation = generation

    def append_batch(
        self, messages: Iterable[RawMessageEnvelope]
    ) -> JournalCommit:
        self._assert_owner()
        batch = tuple(messages)
        if not batch:
            raise ValueError("raw journal append batch cannot be empty")
        identities = tuple(
            (message.stream_session_id, message.message_number) for message in batch
        )
        if len(identities) != len(set(identities)):
            raise ValueError("raw journal append batch contains duplicate identities")
        committed_at = self._clock()
        committed_stamp = _stamp(committed_at)
        offsets: list[int] = []
        inserted_count = 0
        duplicate_count = 0
        payload_bytes = 0
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            for message in batch:
                digest = hashlib.sha256(message.payload).hexdigest()
                existing = self._connection.execute(
                    "SELECT raw_offset, feed, byte_length, payload_sha256, schema_version "
                    "FROM raw_messages "
                    "WHERE stream_session_id = ? AND message_number = ?",
                    (str(message.stream_session_id), message.message_number),
                ).fetchone()
                if existing is not None:
                    expected = (
                        message.feed.value,
                        message.byte_length,
                        digest,
                        message.schema_version,
                    )
                    observed = (
                        existing["feed"],
                        existing["byte_length"],
                        existing["payload_sha256"],
                        existing["schema_version"],
                    )
                    if observed != expected:
                        raise ValueError(
                            "raw message identity conflicts with committed payload"
                        )
                    offsets.append(existing["raw_offset"])
                    duplicate_count += 1
                    payload_bytes += message.byte_length
                    continue
                cursor = self._connection.execute(
                    "INSERT INTO raw_messages ("
                    "journal_generation, stream_session_id, message_number, feed, "
                    "received_at, received_monotonic_ns, byte_length, payload, "
                    "payload_sha256, schema_version, committed_at"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        str(self.generation),
                        str(message.stream_session_id),
                        message.message_number,
                        message.feed.value,
                        _stamp(message.received_at),
                        message.received_monotonic_ns,
                        message.byte_length,
                        sqlite3.Binary(message.payload),
                        digest,
                        message.schema_version,
                        committed_stamp,
                    ),
                )
                offsets.append(cursor.lastrowid)
                inserted_count += 1
                payload_bytes += message.byte_length
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        return JournalCommit(
            generation=self.generation,
            first_offset=min(offsets),
            last_offset=max(offsets),
            inserted_count=inserted_count,
            duplicate_count=duplicate_count,
            payload_bytes=payload_bytes,
            committed_at=committed_at,
        )

    def health(self) -> JournalHealth:
        self._assert_owner()
        mode = str(
            self._connection.execute("PRAGMA journal_mode").fetchone()[0]
        ).lower()
        synchronous = int(
            self._connection.execute("PRAGMA synchronous").fetchone()[0]
        )
        page_count = int(
            self._connection.execute("PRAGMA page_count").fetchone()[0]
        )
        page_size = int(self._connection.execute("PRAGMA page_size").fetchone()[0])
        last_offset = int(
            self._connection.execute(
                "SELECT COALESCE(MAX(raw_offset), 0) FROM raw_messages"
            ).fetchone()[0]
        )
        return JournalHealth(
            generation=self.generation,
            journal_mode=mode,
            synchronous=synchronous,
            schema_version=JOURNAL_SCHEMA_VERSION,
            last_offset=last_offset,
            page_count=page_count,
            page_size=page_size,
        )

    def commit_normalized(self, batch: NormalizationBatch) -> NormalizedCommit:
        return self.commit_normalized_many((batch,))

    def commit_normalized_many(
        self,
        batches: tuple[NormalizationBatch, ...],
    ) -> NormalizedCommit:
        self._assert_owner()
        if not batches:
            raise ValueError("normalized batches cannot be empty")
        version = batches[0].normalizer_version.strip()
        if (
            not version
            or any(
                batch.normalizer_version.strip() != version
                for batch in batches
            )
        ):
            raise ValueError("normalizer_version cannot be blank")
        raw_offsets = tuple(batch.raw_offset for batch in batches)
        if (
            raw_offsets[0] <= 0
            or raw_offsets != tuple(range(
                raw_offsets[0],
                raw_offsets[0] + len(raw_offsets),
            ))
        ):
            raise ValueError("normalized batch raw offsets must be consecutive")
        for batch in batches:
            event_indices = [event.event_index for event in batch.events]
            quarantine_indices = [
                row.event_index for row in batch.quarantines
            ]
            all_indices = event_indices + quarantine_indices
            if len(all_indices) != len(set(all_indices)):
                raise ValueError(
                    "normalized batch event indexes must be unique"
                )
            if any(
                event.raw_offset != batch.raw_offset
                or event.normalizer_version != version
                for event in batch.events
            ) or any(
                row.raw_offset != batch.raw_offset
                or row.normalizer_version != version
                for row in batch.quarantines
            ):
                raise ValueError(
                    "normalized batch lineage does not match its events"
                )
        raw_rows = self._connection.execute(
            "SELECT raw_offset,journal_generation FROM raw_messages "
            "WHERE raw_offset BETWEEN ? AND ? ORDER BY raw_offset",
            (raw_offsets[0], raw_offsets[-1]),
        ).fetchall()
        if (
            tuple(row["raw_offset"] for row in raw_rows) != raw_offsets
            or any(
                UUID(row["journal_generation"]) != self.generation
                for row in raw_rows
            )
        ):
            raise ValueError(
                "normalized batch has no raw lineage in this generation"
            )
        progress = self._connection.execute(
            "SELECT committed_raw_offset, committed_event_offset "
            "FROM decoder_progress WHERE normalizer_version = ?",
            (version,),
        ).fetchone()
        if progress is None:
            first_raw = self._connection.execute(
                "SELECT MIN(raw_offset) FROM raw_messages"
            ).fetchone()[0]
            expected_raw_offset = first_raw
            committed_event_offset = 0
        else:
            expected_raw_offset = progress["committed_raw_offset"] + 1
            committed_event_offset = progress["committed_event_offset"]
        if raw_offsets[0] != expected_raw_offset:
            raise ValueError(
                "normalized progress must consume the next retained raw offset"
            )
        committed_at = self._clock()
        committed_stamp = _stamp(committed_at)
        event_values = []
        quarantine_values = []
        for batch in batches:
            event_values.extend(
                (
                    event.raw_offset,
                    event.event_index,
                    event.normalizer_version,
                    event.instrument_id,
                    event.provider_symbol,
                    event.underlying,
                    event.asset_class.value,
                    event.shard_id,
                    event.event_kind.value,
                    event.source_session.isoformat(),
                    event.source_sequence,
                    event.source_timestamp,
                    event.source_timestamp_unit,
                    _stamp(event.event_at),
                    str(event.price) if event.price is not None else None,
                    str(event.size) if event.size is not None else None,
                    str(event.bid) if event.bid is not None else None,
                    str(event.ask) if event.ask is not None else None,
                    event.bid_size,
                    event.ask_size,
                    event.exchange,
                    json.dumps(event.conditions, separators=(",", ":")),
                    event.quality.value,
                    json.dumps(event.reason_codes, separators=(",", ":")),
                    event.details_json,
                    event.payload_sha256,
                    committed_stamp,
                )
                for event in batch.events
            )
            quarantine_values.extend(
                (
                    row.raw_offset,
                    row.event_index,
                    row.normalizer_version,
                    row.reason_code,
                    row.payload_sha256,
                    committed_stamp,
                )
                for row in batch.quarantines
            )
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            if event_values:
                self._connection.executemany(
                    "INSERT INTO normalized_events ("
                    "raw_offset, event_index, normalizer_version, instrument_id, "
                    "provider_symbol, underlying, asset_class, shard_id, event_kind, "
                    "source_session, source_sequence, source_timestamp, "
                    "source_timestamp_unit, event_at, price_text, size_text, bid_text, "
                    "ask_text, bid_size, ask_size, exchange, conditions_json, quality, "
                    "reason_codes_json, details_json, payload_sha256, committed_at"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    event_values,
                )
                committed_event_offset = self._connection.execute(
                    "SELECT MAX(event_offset) FROM normalized_events "
                    "WHERE normalizer_version = ? AND raw_offset BETWEEN ? AND ?",
                    (version, raw_offsets[0], raw_offsets[-1]),
                ).fetchone()[0]
            if quarantine_values:
                self._connection.executemany(
                    "INSERT INTO quarantined_events ("
                    "raw_offset, event_index, normalizer_version, reason_code, "
                    "payload_sha256, committed_at) VALUES (?, ?, ?, ?, ?, ?)",
                    quarantine_values,
                )
            self._connection.execute(
                "INSERT INTO decoder_progress ("
                "normalizer_version, journal_generation, committed_raw_offset, "
                "committed_event_offset, updated_at) VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(normalizer_version) DO UPDATE SET "
                "journal_generation = excluded.journal_generation, "
                "committed_raw_offset = excluded.committed_raw_offset, "
                "committed_event_offset = excluded.committed_event_offset, "
                "updated_at = excluded.updated_at",
                (
                    version,
                    str(self.generation),
                    raw_offsets[-1],
                    committed_event_offset,
                    committed_stamp,
                ),
            )
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        return NormalizedCommit(
            generation=self.generation,
            normalizer_version=version,
            committed_raw_offset=raw_offsets[-1],
            committed_event_offset=committed_event_offset,
            event_count=sum(len(batch.events) for batch in batches),
            quarantine_count=sum(
                len(batch.quarantines) for batch in batches
            ),
            committed_at=committed_at,
        )

    def close(self) -> None:
        self._assert_owner()
        self._connection.close()

    def __enter__(self) -> RawJournalWriter:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


# An event stamped this far past when its frame was received has a bad source
# clock, so it says nothing about how far the feed has come. Normalized events
# hold only the source time, and their frame's raw row holds the receive time.
MAXIMUM_EVENT_AHEAD_OF_RECEIPT_MS = 60_000
_EVENT_IS_CREDIBLE_SQL = (
    "event.source_timestamp<=CAST(("
    "julianday(frame.received_at)-2440587.5"
    f")*86400000 AS INTEGER)+{MAXIMUM_EVENT_AHEAD_OF_RECEIPT_MS}"
)
# Walks each instrument's time index, so the cost is the events past the cutoff
# and not the length of the journal. The upper bound leaves far-future stamps out
# through the index, without reading a row for each of them.
_FIRST_EVENT_AFTER_TEMPLATE = (
    "WITH RECURSIVE instrument(instrument_id) AS ("
    "SELECT MIN(instrument_id) FROM normalized_events "
    "UNION ALL SELECT ("
    "SELECT MIN(event.instrument_id) FROM normalized_events AS event "
    "WHERE event.instrument_id>instrument.instrument_id"
    ") FROM instrument WHERE instrument.instrument_id IS NOT NULL"
    ") SELECT MIN(("
    "SELECT MIN(event.event_offset) FROM normalized_events AS event {join}"
    "WHERE event.instrument_id=instrument.instrument_id "
    "AND event.source_timestamp>? AND event.source_timestamp<=? {check}"
    ")) FROM instrument WHERE instrument.instrument_id IS NOT NULL"
)
_FIRST_EVENT_AFTER_SQL = _FIRST_EVENT_AFTER_TEMPLATE.format(join="", check="")
_FIRST_CREDIBLE_EVENT_AFTER_SQL = _FIRST_EVENT_AFTER_TEMPLATE.format(
    join="JOIN raw_messages AS frame ON frame.raw_offset=event.raw_offset ",
    check=f"AND {_EVENT_IS_CREDIBLE_SQL}",
)
_EVENT_CREDIBLE_AT_OFFSET_SQL = (
    f"SELECT {_EVENT_IS_CREDIBLE_SQL} FROM normalized_events AS event "
    "JOIN raw_messages AS frame ON frame.raw_offset=event.raw_offset "
    "WHERE event.event_offset=?"
)


def _event_raw_offset(connection, event_offset: int) -> int | None:
    """G102 R102: the frame of one normalized event (a primary-key read), or None when the row is not there."""
    row = connection.execute(
        "SELECT raw_offset FROM normalized_events WHERE event_offset=?",
        (event_offset,),
    ).fetchone()
    return None if row is None else int(row[0])


class RawJournalReader:
    def __init__(
        self,
        path: str | Path,
        *,
        timeout_seconds: float = 5.0,
        fast_read: bool | None = None,
        barrier_snapshot: bool | None = None,
    ) -> None:
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        self.timeout_seconds = timeout_seconds
        # G102 R103: None = the process's role default (`use_journal_fast_read`), read once here.
        self.fast_read = _PROCESS_FAST_READ if fast_read is None else bool(fast_read)
        self._fast_cache: dict[str, dict] = {"uuid": {}, "date": {}, "json": {}}
        # G102 R102: None = REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT, read once here (an invalid value raises here).
        self.barrier_snapshot = (
            journal_barrier_snapshot_mode() == "ON" if barrier_snapshot is None else bool(barrier_snapshot)
        )
        # (path, journal generation, cutoff ms) -> (raw barrier, event barrier, first later event, its raw offset)
        self._barrier_cache: dict[tuple[str, str, int], tuple[int, int, int, int]] = {}
        self._barrier_generation: tuple[str, str] | None = None
        self._barrier_lock = threading.Lock()
        self.barrier_cache_hits = 0
        self.barrier_cache_misses = 0

    def _reader_connection(self):
        """A read-only connection for one read, closed after it."""
        return closing(
            _connect(
                self.path,
                timeout_seconds=self.timeout_seconds,
                read_only=True,
            )
        )

    def read_after(
        self,
        raw_offset: int,
        *,
        limit: int = 1000,
        maximum_raw_offset: int | None = None,
    ) -> tuple[RawJournalRecord, ...]:
        """Up to `limit` raw messages after `raw_offset`, in offset order. With `maximum_raw_offset` (G102 R103) only
        messages at or below it: the same prefix the caller would keep after filtering the unbounded read."""
        if type(raw_offset) is not int or raw_offset < 0:
            raise ValueError("raw_offset must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be in [1, 10000]")
        _check_read_bound(maximum_raw_offset, "maximum_raw_offset")
        if maximum_raw_offset is not None and maximum_raw_offset <= raw_offset:
            return ()
        with self._reader_connection() as connection:
            if maximum_raw_offset is None:
                rows = connection.execute(
                    "SELECT raw_offset, journal_generation, stream_session_id, "
                    "message_number, feed, received_at, received_monotonic_ns, payload, "
                    "payload_sha256, schema_version, committed_at "
                    "FROM raw_messages WHERE raw_offset > ? "
                    "ORDER BY raw_offset LIMIT ?",
                    (raw_offset, limit),
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT raw_offset, journal_generation, stream_session_id, "
                    "message_number, feed, received_at, received_monotonic_ns, payload, "
                    "payload_sha256, schema_version, committed_at "
                    "FROM raw_messages WHERE raw_offset > ? AND raw_offset <= ? "
                    "ORDER BY raw_offset LIMIT ?",
                    (raw_offset, maximum_raw_offset, limit),
                ).fetchall()
        records = tuple(
            RawJournalRecord(
                raw_offset=row["raw_offset"],
                generation=UUID(row["journal_generation"]),
                stream_session_id=UUID(row["stream_session_id"]),
                message_number=row["message_number"],
                feed=MarketFeed(row["feed"]),
                received_at=_parse_stamp(row["received_at"]),
                received_monotonic_ns=row["received_monotonic_ns"],
                payload=bytes(row["payload"]),
                payload_sha256=row["payload_sha256"],
                schema_version=row["schema_version"],
                committed_at=_parse_stamp(row["committed_at"]),
            )
            for row in rows
        )
        for record in records:
            if hashlib.sha256(record.payload).hexdigest() != record.payload_sha256:
                raise ValueError("raw journal payload checksum mismatch")
        return records

    def decoder_progress(self, normalizer_version: str) -> DecoderProgress | None:
        version = normalizer_version.strip()
        if not version:
            raise ValueError("normalizer_version cannot be blank")
        with self._reader_connection() as connection:
            row = connection.execute(
                "SELECT journal_generation, normalizer_version, "
                "committed_raw_offset, committed_event_offset, updated_at "
                "FROM decoder_progress WHERE normalizer_version = ?",
                (version,),
            ).fetchone()
        if row is None:
            return None
        return DecoderProgress(
            generation=UUID(row["journal_generation"]),
            normalizer_version=row["normalizer_version"],
            committed_raw_offset=row["committed_raw_offset"],
            committed_event_offset=row["committed_event_offset"],
            updated_at=_parse_stamp(row["updated_at"]),
        )

    def recovery_state(
        self,
        normalizer_version: str,
    ) -> JournalRecoveryState:
        """The journal's committed offsets, decoder progress and quarantine count, read in ONE snapshot.

        G102 R113 (Nov 23): the statements ran in autocommit, each in its own WAL snapshot, so an ingress commit (raw
        frame, then its normalized events + decoder progress) landing between MAX(raw_offset) / MAX(event_offset) and
        the decoder_progress read made the progress look ahead of the committed rows ("journal decoder progress exceeds
        committed rows"; the Equity bridge quarantined the journal and restarted at 18:41 UTC). As R102 did for
        `offsets_at`: `BEGIN` (deferred) pins one snapshot at the first read, the statements and their order are
        unchanged, and the transaction ends (rollback, nothing was written) before the call returns. On a journal no
        one writes to the answer is the same as before; under writes it is one committed state, never a mix."""
        version = normalizer_version.strip()
        if not version:
            raise ValueError("normalizer_version cannot be blank")
        with self._reader_connection() as connection:
            began = not connection.in_transaction
            if began:
                connection.execute("BEGIN")
            try:
                integrity = str(
                    connection.execute("PRAGMA quick_check").fetchone()[0]
                )
                metadata = connection.execute(
                    "SELECT journal_generation,schema_version "
                    "FROM journal_metadata WHERE singleton=1"
                ).fetchone()
                if metadata is None:
                    raise ValueError("raw journal metadata is unavailable")
                raw_offset = int(
                    connection.execute(
                        "SELECT COALESCE(MAX(raw_offset),0) FROM raw_messages"
                    ).fetchone()[0]
                )
                event_offset = int(
                    connection.execute(
                        "SELECT COALESCE(MAX(event_offset),0) "
                        "FROM normalized_events"
                    ).fetchone()[0]
                )
                progress = connection.execute(
                    "SELECT committed_raw_offset,committed_event_offset "
                    "FROM decoder_progress WHERE normalizer_version=?",
                    (version,),
                ).fetchone()
                quarantine_count = int(
                    connection.execute(
                        "SELECT COUNT(*) FROM quarantined_events"
                    ).fetchone()[0]
                )
            finally:
                if began and connection.in_transaction:
                    connection.rollback()
        normalized_raw = int(progress[0]) if progress is not None else 0
        normalized_event = int(progress[1]) if progress is not None else 0
        if normalized_raw > raw_offset or normalized_event > event_offset:
            raise ValueError("journal decoder progress exceeds committed rows")
        return JournalRecoveryState(
            generation=UUID(metadata["journal_generation"]),
            schema_version=int(metadata["schema_version"]),
            raw_committed_offset=raw_offset,
            normalized_committed_raw_offset=normalized_raw,
            normalized_committed_event_offset=normalized_event,
            quarantine_count=quarantine_count,
            integrity_check=integrity,
        )

    def read_normalized_after(
        self,
        event_offset: int,
        *,
        limit: int = 1000,
        maximum_event_offset: int | None = None,
    ) -> tuple[NormalizedJournalRecord, ...]:
        """Up to `limit` normalized events after `event_offset`, in offset order. With `maximum_event_offset` (G102
        R103) only events at or below it: the same prefix the caller would keep after filtering the unbounded read."""
        if type(event_offset) is not int or event_offset < 0:
            raise ValueError("event_offset must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be in [1, 10000]")
        _check_read_bound(maximum_event_offset, "maximum_event_offset")
        if maximum_event_offset is not None and maximum_event_offset <= event_offset:
            return ()
        if self.fast_read or maximum_event_offset is not None:
            return self._read_normalized_fast(event_offset, limit, maximum_event_offset)
        with self._reader_connection() as connection:
            rows = connection.execute(
                "SELECT normalized_events.*, "
                "raw_messages.journal_generation AS raw_journal_generation, "
                "raw_messages.stream_session_id AS raw_stream_session_id, "
                "raw_messages.received_at AS raw_received_at "
                "FROM normalized_events JOIN raw_messages USING (raw_offset) "
                "WHERE event_offset > ? ORDER BY event_offset LIMIT ?",
                (event_offset, limit),
            ).fetchall()
        return tuple(
            NormalizedJournalRecord(
                event_offset=row["event_offset"],
                raw_offset=row["raw_offset"],
                event_index=row["event_index"],
                normalizer_version=row["normalizer_version"],
                journal_generation=UUID(row["raw_journal_generation"]),
                stream_session_id=UUID(row["raw_stream_session_id"]),
                instrument_id=row["instrument_id"],
                provider_symbol=row["provider_symbol"],
                underlying=row["underlying"],
                asset_class=AssetClass(row["asset_class"]),
                shard_id=row["shard_id"],
                event_kind=MarketChannel(row["event_kind"]),
                source_session=date.fromisoformat(row["source_session"]),
                source_sequence=row["source_sequence"],
                source_timestamp=row["source_timestamp"],
                source_timestamp_unit=row["source_timestamp_unit"],
                event_at=_parse_stamp(row["event_at"]),
                price=Decimal(row["price_text"]) if row["price_text"] else None,
                size=Decimal(row["size_text"]) if row["size_text"] else None,
                bid=Decimal(row["bid_text"]) if row["bid_text"] else None,
                ask=Decimal(row["ask_text"]) if row["ask_text"] else None,
                bid_size=row["bid_size"],
                ask_size=row["ask_size"],
                exchange=row["exchange"],
                conditions=tuple(json.loads(row["conditions_json"])),
                quality=row["quality"],
                reason_codes=tuple(json.loads(row["reason_codes_json"])),
                details_json=row["details_json"],
                payload_sha256=row["payload_sha256"],
                received_at=_parse_stamp(row["raw_received_at"]),
                committed_at=_parse_stamp(row["committed_at"]),
            )
            for row in rows
        )

    def _read_normalized_fast(
        self,
        event_offset: int,
        limit: int,
        maximum_event_offset: int | None,
    ) -> tuple[NormalizedJournalRecord, ...]:
        """G102 R103: the rows of read_normalized_after as plain tuples (sqlite3.Row lookups by name were most of the
        conversion time) and repeated values (ids, sessions, condition lists, commit stamps) parsed once. Every
        value is built by the same function as the row path, so the records are equal field for field."""
        with self._reader_connection() as connection:
            cursor = connection.cursor()
            cursor.row_factory = None
            try:
                if maximum_event_offset is None:
                    rows = cursor.execute(
                        _FAST_NORMALIZED_SQL + "WHERE n.event_offset > ? ORDER BY n.event_offset LIMIT ?",
                        (event_offset, limit),
                    ).fetchall()
                else:
                    rows = cursor.execute(
                        _FAST_NORMALIZED_SQL
                        + "WHERE n.event_offset > ? AND n.event_offset <= ? ORDER BY n.event_offset LIMIT ?",
                        (event_offset, maximum_event_offset, limit),
                    ).fetchall()
            finally:
                cursor.close()
        return self._fast_normalized_records(rows)

    def read_normalized_shard_after(
        self,
        event_offset: int,
        *,
        shard_id: int,
        limit: int = 1000,
        maximum_event_offset: int | None = None,
    ) -> tuple[tuple[NormalizedJournalRecord, ...], int]:
        """Nov 24 (REALTIME_V3_MARKET_STATE_SHARD_PROCESSES): one shard's normalized events after `event_offset`, in
        offset order, through the `(shard_id, event_offset)` index, and the offset the caller has now scanned through.

        The scanned-through offset is the journal's newest event offset (capped by `maximum_event_offset`) when fewer
        than `limit` records came back: every event of this shard up to it is in the result, so a shard with no events
        of its own still advances to the head. With `limit` records it is the last record's offset (more may follow).
        The head is read before the records and the records are bounded by it; offsets are assigned in commit order,
        so every event at or below the head was already durable when the head was read."""
        if type(event_offset) is not int or event_offset < 0:
            raise ValueError("event_offset must be a nonnegative integer")
        if type(shard_id) is not int or shard_id < 0:
            raise ValueError("shard_id must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be in [1, 10000]")
        _check_read_bound(maximum_event_offset, "maximum_event_offset")
        with self._reader_connection() as connection:
            cursor = connection.cursor()
            cursor.row_factory = None
            try:
                head = int(cursor.execute(
                    "SELECT COALESCE(MAX(event_offset),0) FROM normalized_events"
                ).fetchone()[0])
                if maximum_event_offset is not None:
                    head = min(head, maximum_event_offset)
                if head <= event_offset:
                    return (), event_offset
                rows = cursor.execute(
                    _FAST_NORMALIZED_SQL
                    + "WHERE n.shard_id = ? AND n.event_offset > ? AND n.event_offset <= ? "
                    "ORDER BY n.event_offset LIMIT ?",
                    (shard_id, event_offset, head, limit),
                ).fetchall()
            finally:
                cursor.close()
        records = self._fast_normalized_records(rows)
        return records, (records[-1].event_offset if len(records) == limit else head)

    def read_normalized_router_rows_after(
        self,
        event_offset: int,
        *,
        limit: int = 1000,
        maximum_event_offset: int | None = None,
    ) -> list[tuple]:
        """Nov 24 (REALTIME_V3_MARKET_STATE_ROUTER_READ=LEAN): the rows of `_ROUTER_VIEW_SQL` after `event_offset`, in
        offset order, as plain tuples: the same events `read_normalized_after` returns, with only the ten columns the
        detector router and the source's identity checks use. The caller builds its records from them."""
        if type(event_offset) is not int or event_offset < 0:
            raise ValueError("event_offset must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 10_000:
            raise ValueError("limit must be in [1, 10000]")
        _check_read_bound(maximum_event_offset, "maximum_event_offset")
        if maximum_event_offset is not None and maximum_event_offset <= event_offset:
            return []
        with self._reader_connection() as connection:
            cursor = connection.cursor()
            cursor.row_factory = None
            try:
                if maximum_event_offset is None:
                    return cursor.execute(
                        _ROUTER_VIEW_SQL + "WHERE n.event_offset > ? ORDER BY n.event_offset LIMIT ?",
                        (event_offset, limit),
                    ).fetchall()
                return cursor.execute(
                    _ROUTER_VIEW_SQL
                    + "WHERE n.event_offset > ? AND n.event_offset <= ? ORDER BY n.event_offset LIMIT ?",
                    (event_offset, maximum_event_offset, limit),
                ).fetchall()
            finally:
                cursor.close()

    def _fast_normalized_records(self, rows) -> tuple[NormalizedJournalRecord, ...]:
        caches = self._fast_cache
        for cache in caches.values():
            if len(cache) > _FAST_CACHE_LIMIT:
                cache.clear()
        uuids, dates, lists = caches["uuid"], caches["date"], caches["json"]
        asset_classes, channels = _ASSET_CLASS_BY_VALUE, _CHANNEL_BY_VALUE
        record = NormalizedJournalRecord
        records = []
        append = records.append
        last_event_text = last_received_text = last_committed_text = None
        event_at = received_at = committed_at = None
        for (
            offset, raw_offset, event_index, normalizer_version, generation_text, session_text, instrument_id,
            provider_symbol, underlying, asset_class_text, shard_id, event_kind_text, session_date_text,
            source_sequence, source_timestamp, source_timestamp_unit, event_text, price_text, size_text, bid_text,
            ask_text, bid_size, ask_size, exchange, conditions_text, quality, reasons_text, details_json,
            payload_sha256, received_text, committed_text,
        ) in rows:
            generation = uuids.get(generation_text)
            if generation is None:
                generation = uuids[generation_text] = UUID(generation_text)
            session = uuids.get(session_text)
            if session is None:
                session = uuids[session_text] = UUID(session_text)
            asset_class = asset_classes.get(asset_class_text)
            if asset_class is None:
                asset_class = AssetClass(asset_class_text)
            event_kind = channels.get(event_kind_text)
            if event_kind is None:
                event_kind = MarketChannel(event_kind_text)
            source_session = dates.get(session_date_text)
            if source_session is None:
                source_session = dates[session_date_text] = date.fromisoformat(session_date_text)
            if event_text != last_event_text:
                event_at, last_event_text = _parse_stamp(event_text), event_text
            if received_text != last_received_text:
                received_at, last_received_text = _parse_stamp(received_text), received_text
            if committed_text != last_committed_text:
                committed_at, last_committed_text = _parse_stamp(committed_text), committed_text
            conditions = lists.get(conditions_text)
            if conditions is None:
                conditions = _json_tuple(conditions_text, lists)
            reason_codes = lists.get(reasons_text)
            if reason_codes is None:
                reason_codes = _json_tuple(reasons_text, lists)
            append(
                record(
                    offset, raw_offset, event_index, normalizer_version, generation, session, instrument_id,
                    provider_symbol, underlying, asset_class, shard_id, event_kind, source_session, source_sequence,
                    source_timestamp, source_timestamp_unit, event_at,
                    Decimal(price_text) if price_text else None,
                    Decimal(size_text) if size_text else None,
                    Decimal(bid_text) if bid_text else None,
                    Decimal(ask_text) if ask_text else None,
                    bid_size, ask_size, exchange, conditions, quality, reason_codes, details_json, payload_sha256,
                    received_at, committed_at,
                )
            )
        return tuple(records)

    def offsets_at(self, cutoff: datetime) -> tuple[int, int]:
        """Where a window cut at this time ends: the last event before the frame
        that holds the first event later than the cutoff.

        The feed is not in event-time order and one frame can span the cutoff, so
        the last event at or before the cutoff can sit behind later events, and it
        moves whenever a late print arrives. This point cannot move once a later
        event is durable, so every role gets the same answer whenever it asks.
        Until then it is simply the newest event.

        A later event counts only if it is credible: stamped at most
        MAXIMUM_EVENT_AHEAD_OF_RECEIPT_MS past when its frame was received. That
        never changes for an event, so the point above still holds, and one bad
        stamp cannot freeze every later barrier until its time comes. The common
        call reads the index only and checks one row. Only while a bad stamp is
        the first candidate does it read each candidate's frame.
        """
        if cutoff.tzinfo is None or cutoff.utcoffset() is None:
            raise ValueError("cutoff must be timezone-aware")
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        milliseconds = timedelta(milliseconds=1)
        cutoff_ms = (cutoff.astimezone(timezone.utc) - epoch) // milliseconds
        if self.barrier_snapshot:
            return self._offsets_at_one_snapshot(cutoff_ms)
        with self._reader_connection() as connection:
            newest_frame = connection.execute(
                "SELECT received_at FROM raw_messages "
                "ORDER BY raw_offset DESC LIMIT 1"
            ).fetchone()
            if newest_frame is None:
                return 0, 0
            latest_credible_ms = (
                (_parse_stamp(newest_frame["received_at"]) - epoch)
                // milliseconds
                + MAXIMUM_EVENT_AHEAD_OF_RECEIPT_MS
            )
            bounds = (cutoff_ms, latest_credible_ms)
            first_later = connection.execute(
                _FIRST_EVENT_AFTER_SQL,
                bounds,
            ).fetchone()[0]
            if (
                first_later is not None
                and not connection.execute(
                    _EVENT_CREDIBLE_AT_OFFSET_SQL,
                    (first_later,),
                ).fetchone()[0]
            ):
                first_later = connection.execute(
                    _FIRST_CREDIBLE_EVENT_AFTER_SQL,
                    bounds,
                ).fetchone()[0]
            if first_later is None:
                row = connection.execute(
                    "SELECT raw_offset,event_offset FROM normalized_events "
                    "ORDER BY event_offset DESC LIMIT 1"
                ).fetchone()
            else:
                row = connection.execute(
                    "SELECT raw_offset,event_offset FROM normalized_events "
                    "WHERE event_offset<? AND raw_offset<("
                    "SELECT raw_offset FROM normalized_events "
                    "WHERE event_offset=?"
                    ") ORDER BY event_offset DESC LIMIT 1",
                    (first_later, first_later),
                ).fetchone()
        if row is None:
            return 0, 0
        return int(row["raw_offset"]), int(row["event_offset"])

    def _offsets_at_one_snapshot(self, cutoff_ms: int) -> tuple[int, int]:
        """G102 R102, REALTIME_V3_JOURNAL_BARRIER_SNAPSHOT=ON: offsets_at's statements in one read transaction, and
        the answer kept per cutoff once it is final.

        `BEGIN` (deferred) pins one WAL snapshot at the first read, so the newest frame, the first later event and the
        barrier row all come from the same committed journal: a normalizer commit can no longer land between the
        first-later query and the barrier row (where the "newest event" fallback then read the later event itself).
        The statements and their order are those of the OFF path; the transaction ends before the call returns, so no
        snapshot is held between reads.

        Kept: once a credible later event exists, the answer cannot change (event offsets follow commit order and the
        normalizer commits whole frames, so no smaller later event and no other row before its frame can appear).
        While no later event exists the answer is the newest event and is read again on every call. A kept answer is
        used only for the same path and journal generation (read in the same snapshot) and only while its barrier row
        and first later event are still there with the same frames; otherwise it is dropped and read again.
        """
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        milliseconds = timedelta(milliseconds=1)
        path_key = str(self.path)
        with self._reader_connection() as connection:
            began = not connection.in_transaction
            if began:
                connection.execute("BEGIN")
            try:
                newest_frame = connection.execute(
                    "SELECT received_at,journal_generation FROM raw_messages "
                    "ORDER BY raw_offset DESC LIMIT 1"
                ).fetchone()
                if newest_frame is None:
                    return 0, 0
                generation = str(newest_frame["journal_generation"])
                key = (path_key, generation, cutoff_ms)
                with self._barrier_lock:
                    if self._barrier_generation != (path_key, generation):
                        self._barrier_cache.clear()
                        self._barrier_generation = (path_key, generation)
                    kept = self._barrier_cache.get(key)
                if kept is not None:
                    if self._kept_barrier_holds(connection, kept):
                        self.barrier_cache_hits += 1
                        return kept[0], kept[1]
                    with self._barrier_lock:
                        self._barrier_cache.pop(key, None)
                self.barrier_cache_misses += 1
                latest_credible_ms = (
                    (_parse_stamp(newest_frame["received_at"]) - epoch)
                    // milliseconds
                    + MAXIMUM_EVENT_AHEAD_OF_RECEIPT_MS
                )
                bounds = (cutoff_ms, latest_credible_ms)
                first_later = connection.execute(
                    _FIRST_EVENT_AFTER_SQL,
                    bounds,
                ).fetchone()[0]
                if (
                    first_later is not None
                    and not connection.execute(
                        _EVENT_CREDIBLE_AT_OFFSET_SQL,
                        (first_later,),
                    ).fetchone()[0]
                ):
                    first_later = connection.execute(
                        _FIRST_CREDIBLE_EVENT_AFTER_SQL,
                        bounds,
                    ).fetchone()[0]
                if first_later is None:
                    row = connection.execute(
                        "SELECT raw_offset,event_offset FROM normalized_events "
                        "ORDER BY event_offset DESC LIMIT 1"
                    ).fetchone()
                    later_raw = None
                else:
                    row = connection.execute(
                        "SELECT raw_offset,event_offset FROM normalized_events "
                        "WHERE event_offset<? AND raw_offset<("
                        "SELECT raw_offset FROM normalized_events "
                        "WHERE event_offset=?"
                        ") ORDER BY event_offset DESC LIMIT 1",
                        (first_later, first_later),
                    ).fetchone()
                    later_raw = _event_raw_offset(connection, int(first_later))
                result = (0, 0) if row is None else (int(row["raw_offset"]), int(row["event_offset"]))
                if first_later is not None and later_raw is not None:
                    with self._barrier_lock:
                        if self._barrier_generation == (path_key, generation):
                            self._barrier_cache[key] = (result[0], result[1], int(first_later), later_raw)
                            while len(self._barrier_cache) > JOURNAL_BARRIER_CACHE_LIMIT:
                                self._barrier_cache.pop(next(iter(self._barrier_cache)))
                return result
            finally:
                if began and connection.in_transaction:
                    connection.rollback()

    @staticmethod
    def _kept_barrier_holds(connection, kept: tuple[int, int, int, int]) -> bool:
        """A kept barrier still describes this journal: its first later event and its barrier row are there, in the
        same frames (two primary-key reads in the caller's snapshot)."""
        raw_barrier, event_barrier, first_later, later_raw = kept
        if _event_raw_offset(connection, first_later) != later_raw:
            return False
        return event_barrier == 0 or _event_raw_offset(connection, event_barrier) == raw_barrier

    def latest_event_at(self, *, after_event_offset: int = 0) -> datetime | None:
        """The newest event time past one offset, so a caller can keep a running maximum."""
        with self._reader_connection() as connection:
            row = connection.execute(
                "SELECT max(event_at) AS event_at FROM normalized_events "
                "WHERE event_offset > ?",
                (after_event_offset,),
            ).fetchone()
        if row is None or row["event_at"] is None:
            return None
        return _parse_stamp(row["event_at"])

    def started_at(self) -> datetime | None:
        """When this journal began: the earlier of its registration (journal_metadata.created_at) and its first
        frame's receipt, or None when it has neither. G102 R67 follow-up: the consumers' first-frame start reads it."""
        with self._reader_connection() as connection:
            row = connection.execute(
                "SELECT (SELECT created_at FROM journal_metadata WHERE singleton=1) AS created_at,"
                "(SELECT received_at FROM raw_messages ORDER BY raw_offset LIMIT 1) AS first_frame_at"
            ).fetchone()
        stamps = [
            _parse_stamp(value)
            for value in (row["created_at"], row["first_frame_at"])
            if value
        ]
        return min(stamps) if stamps else None

    def read_quarantines(
        self, *, raw_offset: int | None = None
    ) -> tuple[QuarantineJournalRecord, ...]:
        parameters: tuple[object, ...] = ()
        predicate = ""
        if raw_offset is not None:
            if type(raw_offset) is not int or raw_offset <= 0:
                raise ValueError("raw_offset must be a positive integer")
            predicate = "WHERE raw_offset = ?"
            parameters = (raw_offset,)
        with self._reader_connection() as connection:
            rows = connection.execute(
                "SELECT raw_offset, event_index, normalizer_version, reason_code, "
                "payload_sha256, committed_at FROM quarantined_events "
                f"{predicate} ORDER BY raw_offset, event_index",
                parameters,
            ).fetchall()
        return tuple(
            QuarantineJournalRecord(
                raw_offset=row["raw_offset"],
                event_index=row["event_index"],
                normalizer_version=row["normalizer_version"],
                reason_code=row["reason_code"],
                payload_sha256=row["payload_sha256"],
                committed_at=_parse_stamp(row["committed_at"]),
            )
            for row in rows
        )


class PersistentRawJournalReader(RawJournalReader):
    """V3-1 (Nov 11): the same reads on one read-only connection kept open for a long-lived role, instead of a new
    connection (and three PRAGMAs) per read. No transaction is held between reads (every read fetches all its rows),
    so each read sees the writer's latest commit and WAL checkpoints are not held back. After an SQLite error the
    connection is dropped and the next read opens a new one. Used by the long-lived Options roles (the V3 market-state
    loop, the only one since G102 C9, and the flow role's barrier snapshot); every other reader keeps a connection per
    read."""

    def __init__(
        self,
        path: str | Path,
        *,
        timeout_seconds: float = 5.0,
        fast_read: bool | None = None,
        barrier_snapshot: bool | None = None,
    ) -> None:
        super().__init__(
            path, timeout_seconds=timeout_seconds, fast_read=fast_read, barrier_snapshot=barrier_snapshot
        )
        self._connection: sqlite3.Connection | None = None

    @contextmanager
    def _reader_connection(self):
        if self._connection is None:
            self._connection = _connect(self.path, timeout_seconds=self.timeout_seconds, read_only=True)
        try:
            yield self._connection
        except sqlite3.Error:
            self.close()
            raise

    def close(self) -> None:
        connection, self._connection = self._connection, None
        if connection is not None:
            connection.close()
