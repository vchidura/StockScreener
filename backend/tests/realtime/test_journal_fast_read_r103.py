"""G102 R103: the fast journal read (permanent since r189 on the flow and market-state roles). Fast must return exactly the records OFF returns (same values, same types,
same order, same errors) while (a) taking the consumer's hold limit into the query and (b) converting normalized rows
from plain tuples with caches. Built on the hold test's real journal (pump + normalizer)."""
from __future__ import annotations

import json
import time
from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone

import pytest

from realtime.advanced_options_ingress import AdvancedOptionsJournalPump, AdvancedOptionsJournalSource
from realtime.buffer import BufferLimits, RawMessageBuffer
from realtime.contracts import AssetClass, MarketFeed, RawMessageEnvelope
import realtime.journal as journal_module
from realtime.journal import (
    NormalizedJournalRecord,
    PersistentRawJournalReader,
    RawJournalReader,
    _json_tuple,
    journal_fast_read_in_process,
    use_journal_fast_read,
)
from realtime.normalizer import InstrumentAdmission
from tests.realtime import test_advanced_options_consumer_hold as hold

UTC = timezone.utc
START = datetime(2026, 11, 19, 15, 0, tzinfo=UTC)
CALL = "O:SPY261120C00450000"
PUT = "O:SPY261120P00440000"


def _ms(at):
    return int(at.timestamp() * 1000)


def _mixed_frame(index):
    """Quotes and trades on two contracts; trades carry conditions and an exchange, some quotes lack sizes."""
    at = START + timedelta(milliseconds=137 * index)
    rows = [
        {"ev": "Q", "sym": CALL, "bp": 4.9 + index / 100, "ap": 5.0 + index / 100, "bs": 10, "as": 12,
         "t": _ms(at), "q": 3 * index + 1},
        {"ev": "T", "sym": PUT if index % 2 else CALL, "p": 2.15 + index / 1000, "s": 1 + index % 7, "x": 300 + index % 3,
         "c": [209, 219] if index % 3 else [], "t": _ms(at + timedelta(milliseconds=5)), "q": 3 * index + 2},
        {"ev": "Q", "sym": PUT, "bp": 1.0, "ap": 1.05, "bs": 1 + index % 4, "as": 2,
         "t": _ms(at + timedelta(milliseconds=9)), "q": 3 * index + 3},
    ]
    return at, json.dumps(rows).encode("ascii")


class _MixedJournal(hold._Journal):
    def append_mixed(self, count, *, start=0):
        buffer = RawMessageBuffer(BufferLimits(10_000, 64 * 1024 * 1024, 60_000_000_000), monotonic_ns=time.monotonic_ns)
        for index in range(start, start + count):
            at, payload = _mixed_frame(index)
            buffer.put_nowait(RawMessageEnvelope(
                self.stream, self.message_number, MarketFeed.OPTIONS, at, time.monotonic_ns(), payload,
            ))
            self.message_number += 1
        admissions = {
            CALL: InstrumentAdmission(101, CALL, "SPY", AssetClass.OPTION, 0),
            PUT: InstrumentAdmission(102, PUT, "SPY", AssetClass.OPTION, 0),
        }
        pump = AdvancedOptionsJournalPump(
            buffer, self.path, self.control.source_flow.journal_generation, admissions,
            maximum_batch_messages=4, maximum_batch_bytes=64 * 1024,
        )
        pump.start()
        pump.request_stop()
        return pump.join(10)


@pytest.fixture(scope="module")
def mixed(tmp_path_factory):
    journal = _MixedJournal(tmp_path_factory.mktemp("r103"))
    progress = journal.append_mixed(40)
    assert progress.last_event_offset >= 100
    return journal, progress


def _readers(path):
    return RawJournalReader(path, fast_read=False), RawJournalReader(path, fast_read=True)


def _assert_same(slow, fast):
    assert fast == slow
    for a, b in zip(slow, fast):
        for field in fields(NormalizedJournalRecord) if isinstance(a, NormalizedJournalRecord) else fields(a):
            left, right = getattr(a, field.name), getattr(b, field.name)
            assert type(left) is type(right), field.name
            assert repr(left) == repr(right), field.name


# --- the role default (no environment switch since r189) ------------------------------------------------------


@pytest.mark.parametrize("old_key", [None, "OFF", "ON", "maybe"])
def test_reader_takes_the_process_role_default_and_ignores_the_old_key(mixed, monkeypatch, old_key):
    journal, _ = mixed
    if old_key is None:
        monkeypatch.delenv("REALTIME_V3_JOURNAL_FAST_READ", raising=False)
    else:
        monkeypatch.setenv("REALTIME_V3_JOURNAL_FAST_READ", old_key)
    monkeypatch.setattr(journal_module, "_PROCESS_FAST_READ", False)
    assert journal_fast_read_in_process() is False
    assert RawJournalReader(journal.path).fast_read is False  # Equity ingress, bridge, acquisition, window, ingress
    use_journal_fast_read()  # what the flow and market-state roles do at start
    assert journal_fast_read_in_process() is True
    assert RawJournalReader(journal.path).fast_read is True
    assert PersistentRawJournalReader(journal.path).fast_read is True
    assert RawJournalReader(journal.path, fast_read=False).fast_read is False  # an explicit value still wins


def test_only_the_flow_and_market_state_roles_turn_it_on():
    import inspect

    from scripts import run_advanced_options_v3_production as production

    source = inspect.getsource(production._docker_service_main)
    on = source.index("use_journal_fast_read()")
    assert "kind in (AdvancedOptionsProcessKind.FLOW, AdvancedOptionsProcessKind.MARKET_STATE)" in source[:on]
    assert source.count("use_journal_fast_read()") == 1


# --- normalized reads: ON == OFF -------------------------------------------------------------------------------


def test_fast_normalized_read_equals_the_row_read_at_every_offset_and_limit(mixed):
    journal, progress = mixed
    slow, fast = _readers(journal.path)
    last = progress.last_event_offset
    for offset in range(0, last + 2):
        for limit in (1, 2, 7, 10_000):
            _assert_same(slow.read_normalized_after(offset, limit=limit), fast.read_normalized_after(offset, limit=limit))


def test_fast_read_covers_trades_quotes_conditions_and_missing_values(mixed):
    journal, _ = mixed
    records = RawJournalReader(journal.path, fast_read=True).read_normalized_after(0, limit=10_000)
    kinds = {record.event_kind.value for record in records}
    assert kinds == {"T", "Q"}
    assert any(record.conditions for record in records) and any(not record.conditions for record in records)
    assert any(record.price is not None for record in records) and any(record.price is None for record in records)
    assert {record.instrument_id for record in records} == {101, 102}


def test_bounded_read_is_the_prefix_the_filter_keeps(mixed):
    journal, progress = mixed
    slow, fast = _readers(journal.path)
    last = progress.last_event_offset
    for offset in range(0, last + 1, 3):
        for maximum in range(0, last + 3, 5):
            for limit in (1, 4, 10_000):
                expected = tuple(r for r in slow.read_normalized_after(offset, limit=limit) if r.event_offset <= maximum)
                for reader in (slow, fast):
                    _assert_same(expected, reader.read_normalized_after(offset, limit=limit, maximum_event_offset=maximum))


def test_bound_at_or_below_the_offset_reads_nothing_and_opens_nothing(mixed, monkeypatch):
    journal, _ = mixed
    fast = RawJournalReader(journal.path, fast_read=True)

    def refuse():
        raise AssertionError("no connection may be opened")

    monkeypatch.setattr(fast, "_reader_connection", refuse)
    assert fast.read_normalized_after(50, limit=10_000, maximum_event_offset=50) == ()
    assert fast.read_normalized_after(50, limit=10_000, maximum_event_offset=10) == ()
    assert fast.read_after(5, limit=10_000, maximum_raw_offset=5) == ()


@pytest.mark.parametrize("bad", [-1, 1.5, "3", True])
def test_invalid_bounds_raise(mixed, bad):
    journal, _ = mixed
    fast = RawJournalReader(journal.path, fast_read=True)
    with pytest.raises(ValueError):
        fast.read_normalized_after(0, limit=10, maximum_event_offset=bad)
    with pytest.raises(ValueError):
        fast.read_after(0, limit=10, maximum_raw_offset=bad)


def test_offset_and_limit_errors_are_unchanged(mixed):
    journal, _ = mixed
    for reader in _readers(journal.path):
        with pytest.raises(ValueError, match="event_offset"):
            reader.read_normalized_after(-1, limit=10)
        with pytest.raises(ValueError, match="limit"):
            reader.read_normalized_after(0, limit=10_001)


def test_persistent_reader_on_equals_off_across_appends(tmp_path):
    journal = _MixedJournal(tmp_path)
    journal.append_mixed(10)
    slow = PersistentRawJournalReader(journal.path, fast_read=False)
    fast = PersistentRawJournalReader(journal.path, fast_read=True)
    try:
        _assert_same(slow.read_normalized_after(0, limit=10_000), fast.read_normalized_after(0, limit=10_000))
        journal.append_mixed(10, start=10)  # the open connection must see the new commit
        first = slow.read_normalized_after(0, limit=10_000)
        assert len(first) > 30
        _assert_same(first, fast.read_normalized_after(0, limit=10_000))
    finally:
        slow.close()
        fast.close()


def test_a_bad_stored_value_raises_on_both_paths(tmp_path):
    import sqlite3

    journal = _MixedJournal(tmp_path)
    journal.append_mixed(3)
    connection = sqlite3.connect(journal.path)
    with connection:
        connection.execute("DROP TRIGGER IF EXISTS normalized_events_no_update")
        triggers = [row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='trigger'")]
        for name in triggers:
            connection.execute(f"DROP TRIGGER {name}")
        connection.execute("PRAGMA ignore_check_constraints=ON")
        connection.execute("UPDATE normalized_events SET source_session='2026-13-45' WHERE event_offset=2")
    connection.close()
    for reader in _readers(journal.path):
        with pytest.raises(ValueError):
            reader.read_normalized_after(0, limit=10_000)
        assert len(reader.read_normalized_after(2, limit=10_000)) > 0


# --- raw reads -------------------------------------------------------------------------------------------------


def test_bounded_raw_read_is_the_prefix_the_filter_keeps(mixed):
    journal, progress = mixed
    slow, fast = _readers(journal.path)
    last = progress.last_raw_offset
    for offset in range(0, last + 1):
        for maximum in range(0, last + 2):
            for limit in (1, 3, 10_000):
                expected = tuple(r for r in slow.read_after(offset, limit=limit) if r.raw_offset <= maximum)
                assert fast.read_after(offset, limit=limit, maximum_raw_offset=maximum) == expected
                assert slow.read_after(offset, limit=limit, maximum_raw_offset=maximum) == expected


# --- the source (market state and flow read through it) --------------------------------------------------------


def _source(journal, reader_factory):
    _, registration_source = journal, journal.source
    return AdvancedOptionsJournalSource(
        root=journal.path.parent,
        registration=registration_source.registration,
        source_flow=journal.control.source_flow,
        reader_factory=reader_factory,
    )


@pytest.fixture
def sourced(tmp_path):
    journal = _MixedJournal(tmp_path)
    progress = journal.append_mixed(30)
    registration = replace(
        hold.build_advanced_options_journal_registration(
            control_plane=journal.control,
            root=journal.path.parent,
            path=journal.path,
            stream_session_id=journal.stream,
            owner_epoch=1,
            normalizer_version=hold.NORMALIZER_VERSION,
            shard_ids=(0,),
            shard_map_sha256="f" * 64,
        ),
        status="WRITING",
        raw_committed_offset=progress.last_raw_offset,
        normalized_committed_offset=progress.last_event_offset,
    )
    journal.source = AdvancedOptionsJournalSource(
        root=journal.path.parent, registration=registration, source_flow=journal.control.source_flow,
    )
    return journal, progress


class _Spy:
    def __init__(self, reader):
        self.reader = reader
        self.fast_read = reader.fast_read
        self.calls = []

    def read_normalized_after(self, offset, **kwargs):
        self.calls.append(("normalized", offset, kwargs))
        return self.reader.read_normalized_after(offset, **kwargs)

    def read_after(self, offset, **kwargs):
        self.calls.append(("raw", offset, kwargs))
        return self.reader.read_after(offset, **kwargs)


def test_source_on_equals_off_under_every_hold(sourced):
    journal, progress = sourced
    off = _source(journal, lambda path: RawJournalReader(path, fast_read=False))
    on = _source(journal, lambda path: RawJournalReader(path, fast_read=True))
    holds = [None] + list(range(0, progress.last_event_offset + 2, 4))
    raw_holds = [None] + list(range(0, progress.last_raw_offset + 2))
    for event_limit, raw_limit in zip(holds, raw_holds + [None] * len(holds)):
        for source in (off, on):
            source.set_read_limits(raw_offset=raw_limit, event_offset=event_limit)
        for offset in range(0, progress.last_event_offset + 1, 5):
            _assert_same(off.read_normalized_after(offset, limit=10_000), on.read_normalized_after(offset, limit=10_000))
        for offset in range(0, progress.last_raw_offset + 1):
            assert on.read_after(offset, limit=10_000) == off.read_after(offset, limit=10_000)


def test_source_passes_the_hold_into_the_reader_only_when_on(sourced):
    journal, progress = sourced
    spies = {}

    def factory(fast):
        def build(path):
            spies[fast] = _Spy(RawJournalReader(path, fast_read=fast))
            return spies[fast]
        return build

    on = _source(journal, factory(True))
    off = _source(journal, factory(False))
    for source in (on, off):
        source.set_read_limits(raw_offset=3, event_offset=9)
        source.read_normalized_after(0, limit=10_000)
        source.read_after(0, limit=10_000)
        source.set_read_limits(raw_offset=None, event_offset=None)
        source.read_normalized_after(0, limit=10_000)
    assert spies[True].calls == [
        ("normalized", 0, {"limit": 10_000, "maximum_event_offset": 9}),
        ("raw", 0, {"limit": 10_000, "maximum_raw_offset": 3}),
        ("normalized", 0, {"limit": 10_000}),
    ]
    assert spies[False].calls == [
        ("normalized", 0, {"limit": 10_000}),
        ("raw", 0, {"limit": 10_000}),
        ("normalized", 0, {"limit": 10_000}),
    ]


def test_source_keeps_working_with_a_reader_double_without_the_switch(sourced):
    journal, _ = sourced

    class Double:
        def __init__(self, path):
            self.inner = RawJournalReader(path, fast_read=False)

        def read_normalized_after(self, offset, *, limit):
            return self.inner.read_normalized_after(offset, limit=limit)

        def read_after(self, offset, *, limit):
            return self.inner.read_after(offset, limit=limit)

    source = _source(journal, Double)
    source.set_read_limits(raw_offset=2, event_offset=6)
    assert [r.event_offset for r in source.read_normalized_after(0, limit=10_000)] == list(range(1, 7))
    assert [r.raw_offset for r in source.read_after(0, limit=10_000)] == [1, 2]


def test_held_source_reads_no_rows_past_the_hold(sourced):
    journal, progress = sourced
    spy = {}

    def build(path):
        spy["reader"] = _Spy(RawJournalReader(path, fast_read=True))
        return spy["reader"]

    source = _source(journal, build)
    source.set_read_limits(raw_offset=None, event_offset=12)
    assert [r.event_offset for r in source.read_normalized_after(12, limit=10_000)] == []
    assert [r.event_offset for r in source.read_normalized_after(10, limit=10_000)] == [11, 12]
    assert progress.last_event_offset > 12


# --- caches ----------------------------------------------------------------------------------------------------


def test_json_tuples_are_reused_only_when_immutable():
    cache = {}
    first = _json_tuple("[209, 219]", cache)
    assert first == (209, 219) and cache["[209, 219]"] is first
    nested = _json_tuple("[[1], 2]", cache)
    assert nested == ([1], 2) and "[[1], 2]" not in cache


def test_caches_stay_bounded(mixed, monkeypatch):
    journal, _ = mixed
    from realtime import journal as journal_module

    monkeypatch.setattr(journal_module, "_FAST_CACHE_LIMIT", 1)
    fast = RawJournalReader(journal.path, fast_read=True)
    slow = RawJournalReader(journal.path, fast_read=False)
    for _ in range(3):
        _assert_same(slow.read_normalized_after(0, limit=10_000), fast.read_normalized_after(0, limit=10_000))
        assert all(len(cache) <= 8 for cache in fast._fast_cache.values())
