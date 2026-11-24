"""G102 R113 (Nov 23): `RawJournalReader.recovery_state` in one read snapshot.

The Equity bridge stopped once on Nov 23 at 18:41 UTC: recovery_state read MAX(raw_offset), MAX(event_offset),
decoder_progress and the quarantine count in autocommit, each in its own WAL snapshot, while ingress kept writing. An
ingress commit (a raw frame, then its normalized events and the decoder progress) landing after the MAX(raw_offset)
read made the progress look ahead of the committed rows: "journal decoder progress exceeds committed rows" ->
JournalReplayQuarantine CORRUPT_JOURNAL -> the process exited and restarted. R113 runs the same statements, in the same
order, inside one deferred read transaction (as R102 did for `offsets_at`), ended before the call returns.

Gates here: a writer commits between every pair of statements (the reads as before fail right after the raw / event
maxima; R113 never fails and returns one committed state); a writer running beside repeated reads; the same answer as
before on a quiet journal; errors unchanged; no transaction left open. Built on R102's real journal (pump +
normalizer); the Equity and Options journals share the writer and the reader."""
from __future__ import annotations

import threading
from contextlib import closing, contextmanager

import pytest

from realtime.journal import PersistentRawJournalReader, RawJournalReader, _connect
from realtime.normalizer import NORMALIZER_VERSION
from tests.realtime import test_advanced_options_consumer_hold as hold
from tests.realtime.test_journal_barrier_snapshot_r102 import _Feed, _Statements

_at = hold._at

# The statements of recovery_state, in order (R113 adds BEGIN in front; the reads as before have no BEGIN).
_READS = (
    "PRAGMA quick_check",
    "journal_metadata",
    "MAX(raw_offset)",
    "MAX(event_offset)",
    "decoder_progress",
    "quarantined_events",
)


class _AutocommitStatements(_Statements):
    """The connection as recovery_state used it before R113: BEGIN is dropped, so every SELECT runs in autocommit in
    its own snapshot (the statements and their order are otherwise R113's)."""

    def execute(self, sql, *args):
        if sql.strip().upper() == "BEGIN":
            return None
        return super().execute(sql, *args)


class _RacingReader(RawJournalReader):
    """A reader whose connection lets a writer commit right after one of its statements (once); `autocommit=True`
    replays the reads as they were before R113. Records whether the connection was left in a transaction."""

    def __init__(self, path, *, after=None, action=None, autocommit=False, **kwargs):
        super().__init__(path, **kwargs)
        self.log = []
        self.after = after
        self.action = action
        self.autocommit = autocommit
        self.left_in_transaction = []

    @contextmanager
    def _reader_connection(self):
        with closing(_connect(self.path, timeout_seconds=5.0, read_only=True)) as connection:
            action, self.action = self.action, None
            wrapper = _AutocommitStatements if self.autocommit else _Statements
            statements = wrapper(connection, self.log, self.after, action)
            try:
                yield statements
            finally:
                self.left_in_transaction.append(connection.in_transaction)
                if statements._action is not None:
                    self.action = statements._action


def _quiet(path):
    return RawJournalReader(path).recovery_state(NORMALIZER_VERSION)


def _consistent(state):
    assert state.integrity_check == "ok"
    assert state.normalized_committed_raw_offset <= state.raw_committed_offset
    assert state.quarantine_count == 0


@pytest.fixture
def feed(tmp_path):
    feed = _Feed(tmp_path / "mounted" / "equity.sqlite")
    feed.append((_at(-3),), (_at(-2), _at(-2)), (_at(-1),))
    return feed


def _ingress_commit(feed):
    """One ingress step: a raw frame committed, then its normalized events and the decoder progress."""
    return lambda: feed.append((_at(0.5), _at(0.6)))


# --- the race (Nov 23 18:41) --------------------------------------------------------------------------------


@pytest.mark.parametrize("position", range(1, len(_READS) + 1))
def test_reads_as_before_fail_when_a_commit_lands_after_the_maxima(feed, position):
    before = _quiet(feed.path)
    reader = _RacingReader(feed.path, autocommit=True, after=lambda _sql, count: count == position,
                           action=_ingress_commit(feed))

    if _READS[position - 1] in ("MAX(raw_offset)", "MAX(event_offset)"):
        with pytest.raises(ValueError, match="journal decoder progress exceeds committed rows"):
            reader.recovery_state(NORMALIZER_VERSION)
    else:
        state = reader.recovery_state(NORMALIZER_VERSION)
        _consistent(state)
        assert state in (before, _quiet(feed.path))
    assert reader.action is None  # the commit did land
    assert [next(name for name in _READS if name in sql) for sql in reader.log] == list(_READS)


@pytest.mark.parametrize("position", range(1, len(_READS) + 2))
def test_one_snapshot_never_fails_and_returns_one_committed_state(feed, position):
    """The commit lands after each of R113's statements in turn (BEGIN, then the six reads)."""
    before = _quiet(feed.path)
    reader = _RacingReader(feed.path, after=lambda _sql, count: count == position, action=_ingress_commit(feed))

    state = reader.recovery_state(NORMALIZER_VERSION)

    assert reader.action is None  # the commit did land
    after = _quiet(feed.path)
    assert after.raw_committed_offset > before.raw_committed_offset
    assert after.normalized_committed_event_offset > before.normalized_committed_event_offset
    _consistent(state)
    # BEGIN is deferred: the snapshot is taken at the first read, so a commit right after BEGIN is in it, and a commit
    # after any read is not (the whole state is the one from before it).
    assert state == (after if position == 1 else before)
    assert reader.log[0] == "BEGIN"
    assert [next(name for name in _READS if name in sql) for sql in reader.log[1:]] == list(_READS)
    assert reader.left_in_transaction == [False]
    assert reader.recovery_state(NORMALIZER_VERSION) == after


def test_reads_beside_a_running_writer_never_fail(feed):
    """Ingress keeps committing on its own thread while the bridge reads recovery_state again and again."""
    errors = []
    done = threading.Event()

    def write():
        try:
            for step in range(24):
                feed.append((_at(1 + step), _at(1.2 + step)), (_at(1.5 + step),))
        except Exception as error:  # pragma: no cover - reported below
            errors.append(error)
        finally:
            done.set()

    writer = threading.Thread(target=write, daemon=True)
    reader = RawJournalReader(feed.path)
    previous = _quiet(feed.path)
    reads = 0
    writer.start()
    while not done.is_set() or reads < 5:
        state = reader.recovery_state(NORMALIZER_VERSION)
        _consistent(state)
        assert state.raw_committed_offset >= previous.raw_committed_offset
        assert state.normalized_committed_event_offset >= previous.normalized_committed_event_offset
        previous = state
        reads += 1
    writer.join(30)
    assert not errors
    final = _quiet(feed.path)
    assert final.raw_committed_offset == 3 + 24 * 2
    assert reader.recovery_state(NORMALIZER_VERSION) == final


# --- unchanged otherwise ----------------------------------------------------------------------------------------


def test_quiet_journal_same_answer_as_the_reads_before(feed):
    old = _RacingReader(feed.path, autocommit=True).recovery_state(NORMALIZER_VERSION)
    new = _RacingReader(feed.path).recovery_state(NORMALIZER_VERSION)
    assert new == old == _quiet(feed.path)
    assert new.generation == feed.generation
    assert new.raw_committed_offset == new.normalized_committed_raw_offset == 3
    assert new.normalized_committed_event_offset == 4


def test_errors_unchanged(feed, tmp_path):
    reader = RawJournalReader(feed.path)
    with pytest.raises(ValueError, match="normalizer_version cannot be blank"):
        reader.recovery_state("  ")
    # A file without the journal tables (ingress has not written its metadata yet): the same message as before, which
    # `inspect_registered_journal` treats as "initialization pending".
    empty = tmp_path / "empty.sqlite"
    with closing(_connect(empty, timeout_seconds=5.0, read_only=False)):
        pass
    with pytest.raises(Exception, match="no such table: journal_metadata"):
        RawJournalReader(empty).recovery_state(NORMALIZER_VERSION)
    # Tables there, metadata row not yet: unchanged message too.
    no_row = tmp_path / "no_row.sqlite"
    with closing(_connect(no_row, timeout_seconds=5.0, read_only=False)) as connection:
        connection.execute("CREATE TABLE journal_metadata (singleton INTEGER, journal_generation TEXT, "
                           "schema_version INTEGER)")
        connection.commit()
    with pytest.raises(ValueError, match="raw journal metadata is unavailable"):
        RawJournalReader(no_row).recovery_state(NORMALIZER_VERSION)
    # Unknown normalizer version: no progress row, zeros as before.
    state = reader.recovery_state("another_normalizer")
    assert (state.normalized_committed_raw_offset, state.normalized_committed_event_offset) == (0, 0)


def test_no_transaction_left_open_on_any_path(feed, tmp_path):
    reader = PersistentRawJournalReader(feed.path)
    reader.recovery_state(NORMALIZER_VERSION)
    assert reader._connection is not None and not reader._connection.in_transaction
    reader.recovery_state("another_normalizer")
    assert not reader._connection.in_transaction
    # The reader's next statement sees the writer's newest commit (no snapshot kept between reads).
    feed.append((_at(5),))
    assert reader.recovery_state(NORMALIZER_VERSION) == _quiet(feed.path)
    assert not reader._connection.in_transaction
    reader.close()

    no_row = tmp_path / "no_row.sqlite"
    with closing(_connect(no_row, timeout_seconds=5.0, read_only=False)) as connection:
        connection.execute("CREATE TABLE journal_metadata (singleton INTEGER, journal_generation TEXT, "
                           "schema_version INTEGER)")
        connection.commit()
    failing = _RacingReader(no_row)
    with pytest.raises(ValueError, match="raw journal metadata is unavailable"):
        failing.recovery_state(NORMALIZER_VERSION)
    assert failing.left_in_transaction == [False]
