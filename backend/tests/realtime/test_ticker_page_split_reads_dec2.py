"""r204 (Dec 2 2026, allt): the page split's read path with the switch ON - cheaper proofs, one composition per summary.

Measured on the Dec 1 copy (real DUAL parts, `OPS/rollout/r204/allt.md`): with the split ON, the first read of each new
summary composed and hashed all 147 pages in the request thread (~2.2 ms per `canonical_sha256` of a ~119 KB page,
twice per page at :00 / :30), and every summary-driven route that arrived together composed them again. Now:
1. `jsonb_slow_sha256` / `jsonb_composed_sha256` give `canonical_sha256` of a slow part / composed page read back from
   jsonb byte for byte, keeping the canonical text of each untouched slow subtree with the slow part, so a page
   composed from a known slow part serializes only its fast leaves. The reader falls back to `canonical_sha256` on any
   difference, so the fast path can never pass what the canonical digest refuses.
2. `_load_snapshot` does not hash a composed page a second time (its digest was just computed from the same object).
3. With the switch DUAL / ON, one reader composes a new summary's member part; concurrent readers wait and take it from
   the member cache. OFF: no lock, nothing changes.
"""
from __future__ import annotations

import json
import random
import threading
from datetime import datetime, timezone
from decimal import Decimal

import pytest

import realtime.ticker_page_split as split_module
import realtime.ticker_repository as ticker_repository
from realtime.contracts import canonical_json, canonical_sha256
from realtime.ticker_page_split import (
    KNOWN_SLOW_PARTS, PageSplitError, TICKER_PAGE_SPLIT_SWITCH, compose_page, jsonb_composed_sha256, jsonb_order,
    jsonb_slow_sha256, merge_overlay, split_cycle_pages,
)
from realtime.ticker_repository import RealtimeTickerWorkspaceRepository
from tests.realtime import test_ticker_page_split_dec1 as dec1
from tests.realtime.test_ticker_vertical_slice import ticker_snapshots

SWITCH = TICKER_PAGE_SPLIT_SWITCH
READ_CACHE_V2 = "REALTIME_V2_API_READ_CACHE_V2"


@pytest.fixture(autouse=True)
def _switches(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)
    monkeypatch.delenv(READ_CACHE_V2, raising=False)
    KNOWN_SLOW_PARTS.clear()
    yield
    KNOWN_SLOW_PARTS.clear()


def _jsonb(value):
    """A body as psycopg2 returns a jsonb column: plain JSON, keys in jsonb order."""
    return jsonb_order(json.loads(canonical_json(value)))


def _parts():
    return split_cycle_pages(ticker_snapshots()).parts


# ---- 1. the digests ------------------------------------------------------------------------------------------------

def test_jsonb_digests_equal_the_canonical_digests_of_every_fixture_page():
    parts = _parts()
    assert len(parts) >= 9
    for part in parts:
        slow, fast = _jsonb(part.slow.payload), _jsonb(part.fast.payload)
        texts = {}
        assert jsonb_slow_sha256(slow, fast, texts) == canonical_sha256(slow) == part.slow.payload_sha256
        assert texts, "the untouched slow subtrees' texts are kept"
        kept = dict(texts)
        assert jsonb_composed_sha256(slow, fast, texts) == canonical_sha256(compose_page(slow, fast)) \
            == part.page.payload_sha256
        assert texts == kept, "a page composed from a known slow part serializes only its fast leaves"


def test_a_later_page_of_the_same_slow_part_reuses_the_kept_texts_and_still_matches():
    part = _parts()[0]
    slow, fast = _jsonb(part.slow.payload), _jsonb(part.fast.payload)
    texts = {}
    jsonb_slow_sha256(slow, fast, texts)
    later = json.loads(json.dumps(fast))  # the next window: new price, new stamps, same slow part
    later["quote"]["price"] = round(float(later["quote"]["price"]) + 1.25, 4)
    later["multi"]["as_of"] = "2026-12-02T15:05:00+00:00"
    later["chart_refs"] = dict(later["chart_refs"], extra={"note": "café → \U0001F600", "n": [1, 2.5, None]})
    written = []
    originals = split_module._plain_json, split_module._value_text
    split_module._plain_json = lambda value: written.append(len(originals[0](value))) or originals[0](value)
    split_module._value_text = lambda value: written.append(len(originals[1](value))) or originals[1](value)
    try:
        digest = jsonb_composed_sha256(slow, later, texts)
    finally:
        split_module._plain_json, split_module._value_text = originals
    composed = compose_page(slow, later)
    assert digest == canonical_sha256(composed)
    # only the fast leaves are serialized again; the slow subtrees (and their keys) come from `texts`
    assert sum(written) < len(canonical_json(composed)) // 5


@pytest.mark.parametrize("value", [
    None, True, False, 0, -1, 2 ** 70, -(2 ** 70), 0.1, -0.0, 1e21, 1e-7, 2.0, 1e16, 123.456789, float("nan"),
    float("inf"), -float("inf"), "", "plain", "café", "\U0001F600", "\x00\n\"\\", "</script>", "\ud800",
])
def test_a_scalar_is_written_as_json_dumps_writes_it(value):
    assert split_module._value_text(value) == json.dumps(value, ensure_ascii=True)
    assert split_module._encode_string("k" + str(value)) == json.dumps("k" + str(value), ensure_ascii=True)


def _random_tree(rng, depth):
    choice = rng.random()
    if depth <= 0 or choice < 0.35:
        return rng.choice([
            None, True, False, 0, -7, 2 ** 63 + 11, 0.1, -0.0, 1e-7, 1e21, 123.456789, float(rng.randint(-5, 5)) / 3,
            "", "plain", "café", "☃ \U0001F600", 'quote " back \\ slash', "\n\t\u0000", "</script>",
        ])
    if choice < 0.65:
        return [_random_tree(rng, depth - 1) for _ in range(rng.randint(0, 4))]
    keys = ["a", "b", "aa", "B", "é", "1", "10", "9", "_", "key with space", "z" * 12]
    return {key: _random_tree(rng, depth - 1) for key in rng.sample(keys, rng.randint(0, 6))}


def _random_overlay(rng, slow, depth):
    """Fast leaves on new keys of dicts reachable in `slow`, through lists by element (with {} placeholders)."""
    if isinstance(slow, dict):
        overlay = {}
        for key, value in slow.items():
            if isinstance(value, (dict, list)) and rng.random() < 0.5 and depth > 0:
                child = _random_overlay(rng, value, depth - 1)
                if child not in ({}, []):
                    overlay[key] = child
        if rng.random() < 0.7:
            overlay[f"fast{rng.randint(0, 99)}"] = _random_tree(rng, 2)
        return {key: value for key, value in overlay.items() if key not in slow or isinstance(slow[key], (dict, list))}
    if isinstance(slow, list) and slow:
        size = rng.randint(1, len(slow))
        out = []
        for item in slow[:size]:
            child = _random_overlay(rng, item, depth - 1) if isinstance(item, dict) and depth > 0 else {}
            out.append(child if isinstance(child, dict) else {})
        return out
    return {}


@pytest.mark.parametrize("seed", range(40))
def test_jsonb_digests_equal_the_canonical_digests_of_generated_trees(seed):
    rng = random.Random(seed)
    slow = {"root": _random_tree(rng, 5), "list": [_random_tree(rng, 3) for _ in range(3)],
            "dicts": [{"x": _random_tree(rng, 2)} for _ in range(3)]}
    slow = _jsonb(slow)
    texts = {}
    for _ in range(3):
        overlay = _jsonb(_random_overlay(rng, slow, 4))
        try:
            expected = canonical_sha256(merge_overlay(slow, overlay))
        except PageSplitError:
            with pytest.raises(PageSplitError):
                jsonb_composed_sha256(slow, overlay, texts)
            continue
        assert jsonb_slow_sha256(slow, overlay, texts) == canonical_sha256(slow)
        assert jsonb_composed_sha256(slow, overlay, texts) == expected


def test_a_fast_leaf_on_a_slow_leaf_is_refused_as_compose_refuses_it():
    with pytest.raises(PageSplitError):
        compose_page({"quote": 1}, {"quote": {"price": 2}})
    with pytest.raises(PageSplitError):
        jsonb_composed_sha256({"quote": 1}, {"quote": {"price": 2}}, {})


def test_a_body_that_is_not_plain_json_is_refused_and_the_reader_hashes_it_canonically():
    with pytest.raises(TypeError):
        jsonb_slow_sha256({"a": {"b": Decimal("1.5")}}, {"c": 1}, {})
    stamped = {"a": {"when": datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)}, "b": [1]}
    texts = {}
    assert ticker_repository._jsonb_slow_digest(stamped, {"c": 1}, texts, canonical_sha256(stamped)) \
        == canonical_sha256(stamped)
    assert texts == {}
    # int keys: json.dumps would sort 9 < 10, canonical_json sorts "10" < "9" - the expected digest decides
    numbered = {"a": {10: "x", 9: "y"}}
    assert ticker_repository._jsonb_slow_digest(numbered, {"c": 1}, {}, canonical_sha256(numbered)) \
        == canonical_sha256(numbered)


# ---- 2. the reader -------------------------------------------------------------------------------------------------

def _no_whole_page_hash(monkeypatch):
    """canonical_sha256 refuses any page-sized body (slow part, page): a split read must not hash one whole."""
    original = ticker_repository.canonical_sha256

    def guarded(value):
        if isinstance(value, dict) and "evidence_index" in value:
            raise AssertionError("a page-sized body was hashed whole")
        return original(value)

    monkeypatch.setattr(ticker_repository, "canonical_sha256", guarded)


def test_split_reads_answer_as_before_without_hashing_a_whole_page(monkeypatch):
    expected, _ = dec1._answers(dec1._full_store())
    _no_whole_page_hash(monkeypatch)
    answers, reader = dec1._answers(dec1._split_store())
    assert [key for key in expected if expected[key] != answers[key]] == []
    assert all(part.texts for part in reader._slow_cache._items.values())


def test_on_api_with_full_entries_answers_as_before_without_hashing_a_composed_page_twice(monkeypatch):
    expected, _ = dec1._answers(dec1._full_store())
    monkeypatch.setenv(SWITCH, "ON")
    store = dec1._full_store(parts=True)
    hashed = []
    original = ticker_repository.canonical_sha256

    def counting(value):
        if isinstance(value, dict) and "evidence_index" in value:
            hashed.append(value.get("ticker"))
        return original(value)

    monkeypatch.setattr(ticker_repository, "canonical_sha256", counting)
    answers, _reader = dec1._answers(store)
    assert answers == expected
    assert hashed == []


def test_a_tampered_slow_part_is_still_refused(monkeypatch):
    store = dec1._split_store()
    ticker = dec1.MEMBERS[0]
    part = next(part for part in _parts() if part.page.snapshot_key == ticker)
    row = store.snapshots[str(part.slow.snapshot_id)]
    row["payload"] = dict(row["payload"], pattern_policy="tampered")
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    with pytest.raises((ticker_repository.TickerPublicationUnavailable, ValueError)):
        reader.read(ticker, "multi", **dec1.CLOCK)
    assert reader.read(dec1.MEMBERS[1], "multi", **dec1.CLOCK)["setups"]


def test_a_composed_page_whose_fast_path_digest_differs_is_decided_by_the_canonical_digest(monkeypatch):
    expected, _ = dec1._answers(dec1._full_store())
    monkeypatch.setattr(split_module, "jsonb_composed_sha256", lambda *args: "0" * 64)
    monkeypatch.setattr(split_module, "jsonb_slow_sha256", lambda *args: "1" * 64)
    answers, _ = dec1._answers(dec1._split_store())
    assert [key for key in expected if expected[key] != answers[key]] == []


# ---- 3. one composition per summary --------------------------------------------------------------------------------

def test_concurrent_first_readers_of_a_new_summary_compose_its_members_once(monkeypatch):
    monkeypatch.setenv(SWITCH, "ON")
    monkeypatch.setenv(READ_CACHE_V2, "ON")
    store = dec1._split_store()
    reader = RealtimeTickerWorkspaceRepository(store.cursor)
    entered, go, waiting = threading.Event(), threading.Event(), threading.Event()
    calls = []
    original_members = RealtimeTickerWorkspaceRepository._split_summary_members
    original_lock = RealtimeTickerWorkspaceRepository._summary_member_lock

    def members(self, *args):
        calls.append(threading.current_thread().name)
        entered.set()
        assert go.wait(10)
        return original_members(self, *args)

    def lock(self, key):
        if threading.current_thread().name == "second":
            waiting.set()
        return original_lock(self, key)

    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_split_summary_members", members)
    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_summary_member_lock", lock)
    results = {}

    def read(name):
        results[name] = json.dumps(reader.workspace_publication(**dec1.CLOCK), default=str)

    first = threading.Thread(target=read, args=("first",), name="first")
    first.start()
    assert entered.wait(10)
    second = threading.Thread(target=read, args=("second",), name="second")
    second.start()
    assert waiting.wait(10)
    second.join(0.2)
    assert second.is_alive(), "the second reader waits for the first one's composition"
    go.set()
    first.join(10)
    second.join(10)
    assert calls == ["first"]
    assert results["first"] == results["second"]
    assert len(reader._summary_member_cache) == 1


def test_off_takes_no_member_lock(monkeypatch):
    monkeypatch.setenv(READ_CACHE_V2, "ON")

    def refuse(self, key):
        raise AssertionError("OFF must not take the summary member lock")

    monkeypatch.setattr(RealtimeTickerWorkspaceRepository, "_summary_member_lock", refuse)
    expected, _ = dec1._answers(dec1._full_store())
    again, _ = dec1._answers(dec1._full_store())
    assert again == expected
    reader = RealtimeTickerWorkspaceRepository(dec1._split_store().cursor)
    assert sorted(reader.workspace_publication(**dec1.CLOCK)["setup_evidence_refs"]) == list(dec1.MEMBERS)


def test_the_member_locks_stay_bounded():
    reader = RealtimeTickerWorkspaceRepository(dec1._split_store().cursor)
    locks = [reader._summary_member_lock(("cohort", str(index), "digest", False)) for index in range(40)]
    assert len(reader._summary_member_locks) == reader.SUMMARY_MEMBER_LOCKS
    assert reader._summary_member_lock(("cohort", "39", "digest", False)) is locks[-1]
