"""r203 (Dec 1 2026): the Ticker Workspace page split - a slow part and a fast part that compose to the page.

Every Equity window stores one TICKER_WORKSPACE_V1 page per member (~119 KB), and most of a page is analysis of
completed 30m..1mo bars, reference data and evidence references that does not move between two 5-minute windows. The
split is mechanical: the projection still builds today's full page (the summary, Pattern Watch, TICKER_QUOTES_V1 and
every check keep reading it in process), and a pure function cuts it into
- the slow part `TICKER_PAGE_SLOW_V1` (per ticker, content-addressed, no cutoff stamp): the page payload minus the
  leaves named by `FAST_PAYLOAD_PATHS`, so its id stays the same while its content does;
- the fast part `TICKER_PAGE_FAST_V1` (per page): the page's source manifest unchanged, the fast leaves at their own
  page paths (a sparse overlay: SQL readers of `payload->'quote'`, `->'chart_refs'`, `->'chart_market_times'`,
  `->'missing_producers'` work on it unchanged) and the `split` header naming the page and its slow part. Its id is
  derived from the page id (`fast_snapshot_id`), so a reader holding a page id finds it by primary key.
`compose_page(slow, fast)` rebuilds the page payload; the page keeps its id (`page_snapshot_id` of the composed digest
and the fast part's manifest digest) and every pin, member list and digest that names it.

REALTIME_V2_TICKER_PAGE_SPLIT (Equity scheduler, publication retry and API; read where it is used):
- unset / blank / OFF: nothing is split, nothing new is written; the API reads full pages as before and composes only
  pages a release names `representation: SPLIT` (a release an ON writer made).
- DUAL: the window writes full pages as today plus every fast part and every new slow part (release entries stay
  full); the API serves full pages and compares a composed page with every full page it loads (log line
  `ticker_page_split_shadow`).
- ON: the window writes fast parts and new slow parts instead of full pages; the release names each page with
  `representation: SPLIT`; a ticker whose split failed publishes its full page. The API serves composed pages where
  the parts exist (log `ticker_page_split_read source=COMPOSED|FULL_FALLBACK`).
Anything else raises (a window fails before any write, the API refuses to start), as the other REALTIME_V2_* switches.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime
from threading import Lock
from typing import Mapping
from uuid import NAMESPACE_URL, UUID, uuid5

from .contracts import canonical_sha256
from .portal_projection import RealtimePortalSnapshot, _jsonb_stable, build_portal_snapshot
from .preflight import ProviderTier

TICKER_PAGE_SPLIT_SWITCH = "REALTIME_V2_TICKER_PAGE_SPLIT"
SPLIT_MODES = ("OFF", "DUAL", "ON")
# Kept equal to ticker_projection.TICKER_WORKSPACE_VERSION (a test pins it); not imported, so the release writer can
# use this module without loading the projection.
WORKSPACE_SNAPSHOT_TYPE = "TICKER_WORKSPACE_V1"
TICKER_PAGE_SLOW_VERSION = "TICKER_PAGE_SLOW_V1"
TICKER_PAGE_FAST_VERSION = "TICKER_PAGE_FAST_V1"
PAGE_PART_TYPES = (TICKER_PAGE_FAST_VERSION, TICKER_PAGE_SLOW_VERSION)
PAGE_SPLIT_VERSION = "ticker-page-split-v1"
SPLIT_HEADER_KEY = "split"  # the reserved top-level key of a fast payload (never a page key)
REPRESENTATION_KEY = "representation"
REPRESENTATION_SPLIT = "SPLIT"
REPRESENTATION_FULL = "FULL"
SLOW_PART_WRITE_CHUNK = 50
STAR = "*"

# The page leaves that move with the window (DESIGN.md section 1; validated on all 5,750 Nov 27 pages): the cutoff
# stamps, the quote, the 5m / 1m-driven fields and the retired 5m / 15m channel frames. Everything else is slow.
# Order: whole subtrees first, then the stamps inside the remaining subtrees (`channels.*` no longer sees 5m / 15m).
FAST_PAYLOAD_PATHS = (
    ("quote",),
    ("chart_market_times",),
    ("chart_refs",),
    ("missing_producers",),
    ("profile", "missing_producers"),
    ("channels", "5m"),
    ("channels", "15m"),
    ("calendar", "generated_at"),
    ("calendar", "as_of"),
    ("calendar", "data", "decision_window_start"),
    ("calendar", "data", "decision_window_end"),
    ("multi", "as_of"),
    ("multi", "setups", STAR, "computed_at"),
    ("multi", "setup_read_metrics", STAR, "process_started_at"),
    ("multi", "setup_read_metrics", STAR, "published_at"),
    ("patterns", STAR, "computed_at"),
    ("channels", STAR, "computed_at"),
    ("cross_patterns", "computed_at"),
    ("context", "as_of"),
    ("context", "cohort", "available_at"),
    ("context", "cohort", "generation"),
    ("context", "cohort", "market_time"),
    ("context", "rows", 0, "frames", STAR, "available_at"),
)
FAST_PATHS_SHA256 = canonical_sha256([list(path) for path in FAST_PAYLOAD_PATHS])
# The page manifest fields a slow part records (all constant within a cohort and generation; none is cutoff-stamped).
_SLOW_MANIFEST_FIELDS = ("cohort_id", "provider_tier", "source_generation", "source_manifest_sha256", "code_sha256",
                         "setup_version")

logger = logging.getLogger(__name__)


class PageSplitError(ValueError):
    """A page that cannot be split exactly (its ticker then publishes the full page)."""


def ticker_page_split_mode(environ=None) -> str:
    """`REALTIME_V2_TICKER_PAGE_SPLIT`: unset, blank or OFF -> "OFF"; DUAL; ON. Anything else raises."""
    raw = (os.environ if environ is None else environ).get(TICKER_PAGE_SPLIT_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in SPLIT_MODES:
        raise ValueError(f"{TICKER_PAGE_SPLIT_SWITCH} must be OFF, DUAL or ON, not {raw!r}")
    return value


def fast_snapshot_id(page_snapshot_id) -> UUID:
    """The fast part's id: derived from the page id (itself content-derived), so any reader holding a page id finds
    the page's fast part by primary key."""
    return uuid5(NAMESPACE_URL, "realtime-portal-page-fast:" + str(UUID(str(page_snapshot_id))))


def page_snapshot_id(cohort_id, ticker, manifest_sha256, payload_sha256) -> UUID:
    """`build_portal_snapshot`'s id of a TICKER_WORKSPACE_V1 page."""
    return uuid5(NAMESPACE_URL, ":".join((
        "realtime-portal", str(UUID(str(cohort_id))), WORKSPACE_SNAPSHOT_TYPE, ticker, manifest_sha256, payload_sha256,
    )))


def content_snapshot_id(cohort_id, snapshot_type, snapshot_key, manifest_sha256, payload_sha256) -> UUID:
    return uuid5(NAMESPACE_URL, ":".join((
        "realtime-portal", str(UUID(str(cohort_id))), snapshot_type, snapshot_key, manifest_sha256, payload_sha256,
    )))


def entry_representation(entry) -> str:
    """A release entry's representation: SPLIT when the writer named the page by its parts, else FULL."""
    if entry is not None and entry.get(REPRESENTATION_KEY) == REPRESENTATION_SPLIT:
        return REPRESENTATION_SPLIT
    return REPRESENTATION_FULL


# ---- split / compose -----------------------------------------------------------------------------------------------

def _expand(node, path, prefix=()):
    """Concrete paths matching `path` in `node` (wildcards over dict keys; ints index lists)."""
    if not path:
        yield prefix
        return
    head, rest = path[0], path[1:]
    if head == STAR:
        if isinstance(node, Mapping):
            for key in list(node):
                yield from _expand(node[key], rest, prefix + (key,))
        return
    if isinstance(head, int):
        if isinstance(node, list) and 0 <= head < len(node):
            yield from _expand(node[head], rest, prefix + (head,))
        return
    if isinstance(node, Mapping) and head in node:
        yield from _expand(node[head], rest, prefix + (head,))


def _owned_parent(root, path, owned):
    """The parent container of `path` inside `root`, every container on the way copied once (path copying: the
    page itself is never changed and every subtree off the fast paths stays shared)."""
    node = root
    for key in path[:-1]:
        child = node[key]
        if id(child) not in owned:
            if isinstance(child, Mapping):
                child = dict(child)
            elif isinstance(child, list):
                child = list(child)
            else:
                raise PageSplitError(f"fast path crosses a leaf: {list(path)}")
            node[key] = child
            owned.add(id(child))
        node = child
    return node


def split_payload(payload):
    """(slow payload, taken) - `taken` is [(path, value)] in extraction order."""
    if not isinstance(payload, Mapping):
        raise PageSplitError("a page payload must be an object")
    if SPLIT_HEADER_KEY in payload:
        raise PageSplitError("a page key collides with the split header")
    slow = dict(payload)
    owned = {id(slow)}
    taken = []
    for pattern in FAST_PAYLOAD_PATHS:
        for concrete in list(_expand(slow, pattern)):
            parent = _owned_parent(slow, concrete, owned)
            if not isinstance(parent, dict):
                raise PageSplitError(f"fast path ends in a list element: {list(concrete)}")
            taken.append((concrete, parent.pop(concrete[-1])))
    return slow, taken


def to_overlay(taken):
    """The fast leaves as a sparse page: each leaf at its own path; a list on a path (only `context.rows`) holds the
    elements up to the extracted index, the others as {} (placeholders the composer skips)."""
    overlay = {}
    for concrete, value in taken:
        node = overlay
        for position, key in enumerate(concrete[:-1]):
            empty = [] if isinstance(concrete[position + 1], int) else {}
            if isinstance(node, list):
                while len(node) <= key:
                    node.append({})
                if isinstance(empty, list) and node[key] == {}:
                    node[key] = empty
                node = node[key]
            else:
                node = node.setdefault(key, empty)
        if isinstance(node, list) or concrete[-1] in node:
            raise PageSplitError(f"fast leaf cannot be placed: {list(concrete)}")
        node[concrete[-1]] = value
    if SPLIT_HEADER_KEY in overlay:
        raise PageSplitError("a page key collides with the split header")
    return overlay


def _jsonb_key(key):
    encoded = key.encode("utf-8")
    return len(encoded), encoded


def merge_overlay(slow, overlay):
    """The page from a slow payload and a fast overlay: dicts merge key by key (a leaf present on both sides is an
    error), a list merges element by element over the overlay's length ({} = no change). Every dict on an overlay
    path is a new dict in PostgreSQL jsonb key order (shorter key first, then bytes) - the order a page read back
    from jsonb has - and every other subtree is shared with `slow` / `overlay` (never changed)."""
    if isinstance(slow, Mapping) and isinstance(overlay, Mapping):
        merged = dict(slow)
        for key, value in overlay.items():
            merged[key] = merge_overlay(slow[key], value) if key in slow else value
        return {key: merged[key] for key in sorted(merged, key=_jsonb_key)}
    if isinstance(slow, list) and isinstance(overlay, list) and len(overlay) <= len(slow):
        return [merge_overlay(item, overlay[index]) if index < len(overlay) and overlay[index] != {} else item
                for index, item in enumerate(slow)]
    raise PageSplitError("fast overlay collides with a slow leaf")


def compose_page(slow_payload, fast_payload):
    """The page payload from a slow payload and a stored fast payload (its `split` header is not part of the page)."""
    if not isinstance(fast_payload, Mapping) or not isinstance(slow_payload, Mapping):
        raise PageSplitError("page parts must be objects")
    overlay = {key: value for key, value in fast_payload.items() if key != SPLIT_HEADER_KEY}
    return merge_overlay(slow_payload, overlay)


def jsonb_order(value):
    """`value` with every dict's keys in PostgreSQL jsonb order (what a page read back from jsonb looks like)."""
    if isinstance(value, Mapping):
        return {key: jsonb_order(value[key]) for key in sorted(value, key=_jsonb_key)}
    if isinstance(value, list):
        return [jsonb_order(item) for item in value]
    return value


# ---- r204 (Dec 2): digests of parts read back from jsonb, without re-serializing the slow part ---------------------
#
# A reader proves every page it composes: the slow part's digest once, then the composed page's digest - each a
# `canonical_sha256` of ~116-119 KB (~2.2 ms each; 147 pages per new summary, measured on the Dec 1 copy). Bodies read
# back from jsonb are plain JSON trees (dict with str keys, list, str, int, float, bool, None), for which
# `canonical_json` is exactly `json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=True)` (the
# `_canonical_value` walk changes nothing). So the canonical text of a dict is "{" + its sorted "key":text pairs + "}"
# and of a list "[" + the texts + "]", and the text of a slow subtree that no fast leaf touches is the same in every
# page composed from that slow part. `jsonb_slow_sha256` / `jsonb_composed_sha256` assemble the texts and keep each
# untouched slow subtree's text in `texts` (one dict per slow part: subtree texts keyed by the subtree's id, and each
# descended dict's untouched `"key":text` pairs keyed ("pairs", id); the reader keeps the slow body and its `texts`
# together, never changes the body and never hands it out uncopied), so after the first page of a slow part only the
# fast leaves are serialized. The digests are byte-for-byte those of `canonical_sha256` for plain JSON (tests: the
# fixture pages and generated trees; replay on the real Dec 1 parts). Only for bodies decoded from jsonb: the reader
# compares the result with the stored digest and, on any difference (or a TypeError for a value json.dumps refuses),
# hashes the body with `canonical_sha256` before it decides - so this path can only make a check faster, never pass a
# body the canonical digest would refuse.

_ABSENT = object()


def _plain_json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


# What json.dumps(..., ensure_ascii=True) writes for a scalar, without a json.dumps call per leaf (its C string encoder;
# int and float as the encoder writes them).
_encode_string = json.encoder.encode_basestring_ascii
_INFINITY = float("inf")


def _value_text(value) -> str:
    kind = type(value)
    if kind is str:
        return _encode_string(value)
    if kind is bool:
        return "true" if value else "false"
    if kind is int:
        return int.__repr__(value)
    if kind is float:
        if value != value:
            return "NaN"
        if value == _INFINITY:
            return "Infinity"
        if value == -_INFINITY:
            return "-Infinity"
        return float.__repr__(value)
    if value is None:
        return "null"
    if kind is dict or kind is list:
        return _plain_json(value)
    raise TypeError(f"not a jsonb body: {kind.__name__}")


def _subtree_text(node, texts) -> str:
    kind = type(node)
    if kind is dict or kind is list:
        key = id(node)
        text = texts.get(key)
        if text is None:
            text = texts[key] = _plain_json(node)
        return text
    return _value_text(node)


def _assembled_text(slow, overlay, texts, merge) -> str:
    """The canonical text of `merge_overlay(slow, overlay)` (merge) or of `slow` alone (not merge, descending along the
    overlay's paths so the untouched subtrees' texts are shared with the composed pages)."""
    if overlay is _ABSENT:
        return _subtree_text(slow, texts)
    if type(slow) is dict and type(overlay) is dict:
        # `"key":text` of this slow dict's children no fast leaf touches, kept like the subtree texts
        pairs = texts.get(("pairs", id(slow)))
        if pairs is None:
            pairs = texts[("pairs", id(slow))] = {}
        parts = []
        for key in (sorted(slow.keys() | overlay.keys()) if merge else sorted(slow)):
            if type(key) is not str:
                raise TypeError("not a jsonb body: a key is not a string")
            if key in overlay:
                if key in slow:
                    parts.append(_encode_string(key) + ":" + _assembled_text(slow[key], overlay[key], texts, merge))
                else:
                    parts.append(_encode_string(key) + ":" + _value_text(overlay[key]))
                continue
            pair = pairs.get(key)
            if pair is None:  # the pair keeps the child's text (not kept a second time by the child's id)
                pair = pairs[key] = _encode_string(key) + ":" + _value_text(slow[key])
            parts.append(pair)
        return "{" + ",".join(parts) + "}"
    if type(slow) is list and type(overlay) is list and len(overlay) <= len(slow):
        return "[" + ",".join(
            _assembled_text(item, overlay[index] if index < len(overlay) and overlay[index] != {} else _ABSENT, texts,
                            merge)
            for index, item in enumerate(slow)) + "]"
    if not merge:
        return _subtree_text(slow, texts)
    raise PageSplitError("fast overlay collides with a slow leaf")


def _overlay_of(fast_payload):
    if type(fast_payload) is not dict:
        raise PageSplitError("page parts must be objects")
    return {key: value for key, value in fast_payload.items() if key != SPLIT_HEADER_KEY}


def jsonb_slow_sha256(slow_payload, fast_payload, texts) -> str:
    """`canonical_sha256(slow_payload)` for a slow body read back from jsonb, filling `texts` (see above)."""
    if type(slow_payload) is not dict:
        raise PageSplitError("page parts must be objects")
    text = _assembled_text(slow_payload, _overlay_of(fast_payload), texts, False)
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def jsonb_composed_sha256(slow_payload, fast_payload, texts) -> str:
    """`canonical_sha256(compose_page(slow_payload, fast_payload))` for parts read back from jsonb, reusing `texts`."""
    if type(slow_payload) is not dict:
        raise PageSplitError("page parts must be objects")
    text = _assembled_text(slow_payload, _overlay_of(fast_payload), texts, True)
    return hashlib.sha256(text.encode("ascii")).hexdigest()


# ---- the parts of one page -----------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class SplitPage:
    page: RealtimePortalSnapshot
    slow: RealtimePortalSnapshot
    fast: RealtimePortalSnapshot


@dataclass(frozen=True, slots=True)
class RealtimeSplitPagePublication:
    """A page named by its parts: what the release writer reads of a published snapshot (`_publish_portal_release`).
    `snapshot_id` is the page id P, `source_manifest*` the page manifest (= the fast part's), `payload_sha256` the
    page digest; `payload` is the fast payload (its `deliverable` is absent, so True); the catalog rows checked are
    `fast` and `slow`."""

    snapshot_id: UUID
    cohort_id: UUID
    provider_tier: ProviderTier
    snapshot_type: str
    snapshot_key: str
    source_generation: int
    source_manifest_sha256: str
    source_manifest: Mapping[str, object]
    payload_sha256: str
    payload: Mapping[str, object]
    generated_at: datetime
    valid_until: datetime | None
    fast: RealtimePortalSnapshot
    slow: RealtimePortalSnapshot
    representation: str = REPRESENTATION_SPLIT

    @classmethod
    def of(cls, part: SplitPage) -> "RealtimeSplitPagePublication":
        page = part.page
        return cls(
            snapshot_id=page.snapshot_id, cohort_id=page.cohort_id, provider_tier=page.provider_tier,
            snapshot_type=page.snapshot_type, snapshot_key=page.snapshot_key,
            source_generation=page.source_generation, source_manifest_sha256=page.source_manifest_sha256,
            source_manifest=page.source_manifest, payload_sha256=page.payload_sha256, payload=part.fast.payload,
            generated_at=page.generated_at, valid_until=page.valid_until, fast=part.fast, slow=part.slow,
        )


def slow_manifest(page: RealtimePortalSnapshot) -> dict:
    manifest = page.source_manifest
    reference = manifest.get("reference") or {}
    result = dict(
        version=TICKER_PAGE_SLOW_VERSION, split_version=PAGE_SPLIT_VERSION, fast_paths_sha256=FAST_PATHS_SHA256,
        ticker=page.snapshot_key,
        reference={key: reference.get(key) for key in sorted(reference)},
    )
    for name in _SLOW_MANIFEST_FIELDS:
        result[name] = manifest.get(name)
    return result


def split_header(page: RealtimePortalSnapshot, slow: RealtimePortalSnapshot) -> dict:
    return dict(
        version=PAGE_SPLIT_VERSION, page_snapshot_id=str(page.snapshot_id), page_payload_sha256=page.payload_sha256,
        slow_snapshot_id=str(slow.snapshot_id), slow_payload_sha256=slow.payload_sha256,
        slow_manifest_sha256=slow.source_manifest_sha256,
    )


def split_workspace_snapshot(page: RealtimePortalSnapshot) -> SplitPage:
    """The page's slow and fast parts, verified: compose(slow, fast) has the page digest and rebuilds the page id.
    Raises PageSplitError when the page cannot be split exactly."""
    if page.snapshot_type != WORKSPACE_SNAPSHOT_TYPE:
        raise PageSplitError(f"only {WORKSPACE_SNAPSHOT_TYPE} pages are split, not {page.snapshot_type}")
    slow_payload, taken = split_payload(page.payload)
    overlay = to_overlay(taken)
    slow = build_portal_snapshot(
        cohort_id=page.cohort_id, provider_tier=page.provider_tier, snapshot_type=TICKER_PAGE_SLOW_VERSION,
        snapshot_key=page.snapshot_key, source_generation=page.source_generation,
        source_manifest=slow_manifest(page), payload=slow_payload, generated_at=page.generated_at,
    )
    fast_payload, fast_sha256 = _jsonb_stable(dict(overlay, **{SPLIT_HEADER_KEY: split_header(page, slow)}))
    fast = RealtimePortalSnapshot(
        snapshot_id=fast_snapshot_id(page.snapshot_id), cohort_id=page.cohort_id, provider_tier=page.provider_tier,
        snapshot_type=TICKER_PAGE_FAST_VERSION, snapshot_key=page.snapshot_key,
        source_generation=page.source_generation, source_manifest_sha256=page.source_manifest_sha256,
        source_manifest=page.source_manifest, payload_sha256=fast_sha256, payload=fast_payload,
        generated_at=page.generated_at, valid_until=page.valid_until,
    )
    # The composer only moves the page's own objects (it creates no value), so value equality with the page is the
    # digest equality the readers check (they recompute the digest from the stored parts); the page id must rebuild
    # from the fast part's manifest digest and the page digest.
    if (compose_page(slow.payload, fast.payload) != page.payload
            or page_snapshot_id(page.cohort_id, page.snapshot_key, fast.source_manifest_sha256, page.payload_sha256)
            != page.snapshot_id):
        raise PageSplitError("the composed page does not rebuild the page")
    return SplitPage(page=page, slow=slow, fast=fast)


@dataclass(frozen=True, slots=True)
class CycleSplit:
    """The split of one cycle's pages: `parts` (one per split page, in page order), `failed` ((ticker, reason) of the
    pages that publish full), `seconds`."""

    parts: tuple
    failed: tuple = ()
    seconds: float = 0.0

    def by_page(self) -> dict:
        return {str(part.page.snapshot_id): part for part in self.parts}


def split_cycle_pages(snapshots) -> CycleSplit:
    """Every TICKER_WORKSPACE_V1 page of a cycle split; a page that cannot be split is reported (one fault line) and
    publishes in full."""
    started = time.perf_counter()
    parts, failed = [], []
    for snapshot in snapshots:
        if snapshot.snapshot_type != WORKSPACE_SNAPSHOT_TYPE:
            continue
        try:
            parts.append(split_workspace_snapshot(snapshot))
        except Exception as error:  # noqa: BLE001 - that ticker publishes its full page
            failed.append((snapshot.snapshot_key, f"{type(error).__name__}: {str(error)[:160]}"))
    if failed:
        logger.warning("ticker_page_split PAGE_SPLIT_FALLBACK failed=%d pages=%s", len(failed),
                       "; ".join(f"{ticker}:{reason}" for ticker, reason in failed[:20]))
        try:
            from .fault_journal import emit_fault

            emit_fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="PAGE_SPLIT_FALLBACK",
                       service="equity-scheduler", key="ticker-page-split|" + ",".join(sorted(t for t, _ in failed)),
                       message=f"{len(failed)} pages publish in full: the split did not rebuild them",
                       context={"pages": [f"{ticker}:{reason}" for ticker, reason in failed[:40]]})
        except Exception:  # noqa: BLE001 - a fault line never fails the window
            pass
    return CycleSplit(parts=tuple(parts), failed=tuple(failed), seconds=time.perf_counter() - started)


# ---- slow parts known to exist (per process; correctness never depends on it) ------------------------------------

class _KnownSlowParts:
    """Slow part ids this process has seen committed in the catalog (by the compute stage, or found there), for the
    current cohort only. It only saves the existence check of the next window; a wrong entry would make the release
    writer refuse the page (ON) or the API shadow report it (DUAL), never serve a wrong page."""

    LIMIT = 8192

    def __init__(self):
        self._guard = Lock()
        self._cohort = None
        self._ids = set()

    def known(self, cohort_id, ids):
        with self._guard:
            if self._cohort != str(cohort_id):
                return set()
            return {value for value in ids if value in self._ids}

    def add(self, cohort_id, ids):
        with self._guard:
            if self._cohort != str(cohort_id):
                self._cohort, self._ids = str(cohort_id), set()
            if len(self._ids) + len(ids) > self.LIMIT:
                self._ids = set()
            self._ids.update(ids)

    def clear(self):
        with self._guard:
            self._cohort, self._ids = None, set()


KNOWN_SLOW_PARTS = _KnownSlowParts()


def _row_value(row, name, index=0):
    return row[name] if isinstance(row, Mapping) else row[index]


def stored_snapshot_ids_cursor(cursor, ids) -> set:
    """Which of `ids` the catalog holds (one primary-key statement)."""
    wanted = sorted({str(value) for value in ids})
    if not wanted:
        return set()
    cursor.execute("SELECT snapshot_id FROM rt.snapshot_catalog WHERE snapshot_id=ANY(%s::uuid[])", (wanted,))
    return {str(_row_value(row, "snapshot_id")) for row in cursor.fetchall()}


def unique_slow_parts(parts):
    slow = {}
    for part in parts:
        slow.setdefault(str(part.slow.snapshot_id), part.slow)
    return slow


def persist_slow_parts(database, parts, *, cohort_id, should_stop=None) -> dict:
    """Compute stage (DUAL / ON): write the slow parts the catalog does not hold yet, before publication, in
    transactions of SLOW_PART_WRITE_CHUNK. A slow row is inert until a release names a page whose fast part names it;
    an abandoned window leaves inert rows the hot retention drops with their day. Returns the counts for the log."""
    from .portal_projection_repository import persist_portal_snapshot_cursor

    slow = unique_slow_parts(parts)
    known = KNOWN_SLOW_PARTS.known(cohort_id, slow)
    unknown = sorted(set(slow) - known)
    stored = set()
    if unknown:
        with database.transaction(read_only=True, dict_cursor=True) as cursor:
            stored = stored_snapshot_ids_cursor(cursor, unknown)
        KNOWN_SLOW_PARTS.add(cohort_id, stored)
    missing = [value for value in unknown if value not in stored]
    written_bytes = 0
    for offset in range(0, len(missing), SLOW_PART_WRITE_CHUNK):
        if should_stop is not None and should_stop():
            from .ticker_projection import TickerProjectionCancelled

            raise TickerProjectionCancelled("ticker cycle was cancelled")
        chunk = missing[offset:offset + SLOW_PART_WRITE_CHUNK]
        with database.transaction() as cursor:
            for snapshot_id in chunk:
                persist_portal_snapshot_cursor(cursor, slow[snapshot_id])
        KNOWN_SLOW_PARTS.add(cohort_id, chunk)  # committed
        written_bytes += sum(len(_canonical_text(slow[snapshot_id].payload)) for snapshot_id in chunk)
    return dict(slow_parts=len(slow), slow_known=len(known) + len(stored), slow_new=len(missing),
                slow_bytes=written_bytes)


def _canonical_text(value) -> str:
    from .contracts import canonical_json

    return canonical_json(value)


def log_window_split(mode, *, cutoff, pages, split: CycleSplit, stage, **counts) -> None:
    """One line per window and stage: `ticker_page_split mode=... cutoff=... pages=147 split=147 failed=0 ...`
    (WARNING, like the other per-window record lines: the scheduler logs at the default level)."""
    fields = " ".join(f"{name}={value}" for name, value in counts.items())
    logger.warning(
        "ticker_page_split stage=%s mode=%s cutoff=%s pages=%d split=%d failed=%d split_seconds=%.3f %s",
        stage, mode, getattr(cutoff, "isoformat", lambda: cutoff)(), pages, len(split.parts), len(split.failed),
        split.seconds, fields,
    )
