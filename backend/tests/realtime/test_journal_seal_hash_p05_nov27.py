"""Nov 27 (fix session Nov 28): the V3 ingress observer sealed the 10.85 GB Options journal with
`hashlib.sha256(path.read_bytes())` at the session end (role 168 MiB -> 8.80 GiB, swap 6.0 -> 1.6 G free). The seal now
hashes in chunks: the same digest, bounded memory."""
import hashlib
import inspect
import tracemalloc

import pytest

from realtime import advanced_options_p8_roles as roles


@pytest.mark.parametrize("size", (0, 1, 1023, 1024, 1025, 4096 + 17))
def test_same_digest_as_reading_the_whole_file(tmp_path, monkeypatch, size):
    monkeypatch.setattr(roles, "JOURNAL_HASH_CHUNK_BYTES", 1024)
    path = tmp_path / "options.sqlite"
    path.write_bytes(bytes(range(256)) * (size // 256) + bytes(size % 256))
    assert roles._journal_file_sha256(path) == hashlib.sha256(path.read_bytes()).hexdigest()


def test_memory_stays_bounded(tmp_path):
    path = tmp_path / "options.sqlite"
    with open(path, "wb") as handle:
        for _ in range(8):
            handle.write(b"\xab" * (8 * 1024 * 1024))                 # 64 MiB
    tracemalloc.start()
    roles._journal_file_sha256(path)
    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert peak < 3 * roles.JOURNAL_HASH_CHUNK_BYTES                     # a chunk or two, never the file


def test_no_seal_reads_the_whole_journal():
    source = inspect.getsource(roles)
    assert "hashlib.sha256(path.read_bytes()).hexdigest()\n" not in source          # the old sealing expressions
    assert "sealed_files_sha256=hashlib" not in source
    # Nov 30: both seals hash before their transaction (`sealed_files_sha256 = _journal_file_sha256(path)`).
    assert source.count("sealed_files_sha256 = _journal_file_sha256(path)") == 2
