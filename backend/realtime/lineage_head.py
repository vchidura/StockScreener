"""Lineage-head manifests: bounded, verifiable provenance for portal snapshots (V2-9).

A snapshot manifest used to embed every source bar row (about 13 MB per ticker) and hash the whole
input set globally. A lineage head replaces the rows with, per (interval, adjustment basis): the
count, the first and last revision, the first and last bar time and an ordered chain hash over
(revision id, payload hash). It stays a few KB however long the history is, so `rt.portal_snapshot_hot`
can enforce its 16 KiB cap and the hash cost no longer scales with retained bars. The rows themselves
are still reachable through `rt.bar_current` and the evidence catalog at this exact head.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Callable, TypeVar

from .contracts import canonical_json, canonical_sha256

LINEAGE_HEAD_VERSION = "bar_lineage_head_v1"
# Design bar for a hot manifest (the database CHECK is 16 KiB; this leaves headroom).
BOUNDED_MANIFEST_BYTES = 10 * 1024
# A by-reference per-ticker workspace payload is about 60 KB on the nine-name fixture (it was 1.76 MB while
# charts and evidence were embedded); the cap fails a producer that embeds bar or evidence bodies again.
BOUNDED_WORKSPACE_PAYLOAD_BYTES = 128 * 1024

T = TypeVar("T")


def manifest_bytes(manifest: Mapping[str, object]) -> int:
    return len(canonical_json(manifest).encode("ascii"))


def require_bounded_payload(
    payload: Mapping[str, object], *, name: str, limit: int = BOUNDED_WORKSPACE_PAYLOAD_BYTES,
):
    size = len(canonical_json(payload).encode("ascii"))
    if size > limit:
        raise ValueError(f"{name} payload is {size} bytes; a by-reference payload must stay within {limit}")
    return payload


# --- r204 item A (Dec 2): REALTIME_V2_MANIFEST_BOUND_AS_STORED (unset, blank or OFF = r204-base: the canonical-JSON
# measure above, 16 KiB for a ticker workspace and 10 KiB for the other hot manifests). `rt.portal_snapshot_hot` checks
# `octet_length(source_manifest::text) <= 16384`: PostgreSQL's jsonb text form (", " and ": " separators, keys by
# length, numbers as numeric prints them, non-ASCII as UTF-8), about 4 % larger than canonical JSON. Since r203a the
# workspace guard (16 KiB canonical) let the CHECK trip first, and a CHECK violation fails the whole publication
# transaction (every ticker) instead of one unavailable ticker. ON measures every hot-snapshot manifest the way the
# CHECK does (`stored_manifest_bytes`, proven equal to octet_length(m::text) on the Dec 1 copy) and requires it within
# 16,384 - 512 bytes, so a too-large manifest fails its own producer (one ticker, or the one platform snapshot) before
# the database can fail the publication. Read per call by the process that projects; any other value raises.
MANIFEST_BOUND_AS_STORED_SWITCH = "REALTIME_V2_MANIFEST_BOUND_AS_STORED"
HOT_MANIFEST_CHECK_BYTES = 16 * 1024  # rt.portal_snapshot_hot CHECK (sql_v2/007)
HOT_MANIFEST_MARGIN_BYTES = 512
HOT_MANIFEST_STORED_LIMIT = HOT_MANIFEST_CHECK_BYTES - HOT_MANIFEST_MARGIN_BYTES


def manifest_bound_as_stored(environ: Mapping[str, str] | None = None) -> bool:
    """True when REALTIME_V2_MANIFEST_BOUND_AS_STORED is ON; False when unset, blank or OFF; raises otherwise."""
    raw = (os.environ if environ is None else environ).get(MANIFEST_BOUND_AS_STORED_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{MANIFEST_BOUND_AS_STORED_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def _jsonb_number(value: int | float) -> str:
    if isinstance(value, int):
        return str(value)
    if not math.isfinite(value):
        raise ValueError("a jsonb number must be finite")
    # jsonb keeps a number as numeric: Python's shortest repr parsed by numeric_in and printed by numeric_out is the
    # plain decimal form (1e-05 -> 0.00001, 1e+16 -> 10000000000000000, 2.0 -> 2.0); numeric has no negative zero.
    text = format(Decimal(repr(value)), "f")
    return text[1:] if text.startswith("-") and not Decimal(text) else text


def jsonb_text(value: object) -> str:
    """PostgreSQL's text form of a JSON value (`value::jsonb::text`): what `octet_length(... ::text)` measures. `value`
    holds JSON types only (dict with str keys, list, str, int, float, bool, None), as `json.loads` returns them."""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, (int, float)):
        return _jsonb_number(value)
    if isinstance(value, str):
        # escape_json: \" \\ \b \f \n \r \t, other controls as \u00xx, everything else (non-ASCII too) as is.
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "[" + ", ".join(jsonb_text(item) for item in value) + "]"
    if isinstance(value, dict):
        # jsonb orders object keys by byte length, then bytewise.
        keys = sorted(value, key=lambda key: (len(key.encode("utf-8", "surrogatepass")),
                                              key.encode("utf-8", "surrogatepass")))
        return "{" + ", ".join(f"{json.dumps(key, ensure_ascii=False)}: {jsonb_text(value[key])}" for key in keys) + "}"
    raise TypeError(f"not a JSON value: {type(value).__name__}")


def stored_manifest_bytes(manifest: Mapping[str, object]) -> int:
    """`octet_length(source_manifest::text)` of the manifest once written (the writer sends `canonical_json`)."""
    return len(jsonb_text(json.loads(canonical_json(manifest))).encode("utf-8", "surrogatepass"))


# --- end r204 item A


def require_bounded_manifest(
    manifest: Mapping[str, object], *, name: str, limit: int = BOUNDED_MANIFEST_BYTES, hot: bool = True,
    environ: Mapping[str, str] | None = None,
):
    """`hot`: the manifest is written to `rt.portal_snapshot_hot` (every producer's but the screening generation's).
    r204 A: with REALTIME_V2_MANIFEST_BOUND_AS_STORED ON a hot manifest is measured as the database CHECK measures it
    and must stay within HOT_MANIFEST_STORED_LIMIT, whatever `limit` says; OFF (or not hot) is the canonical measure
    against `limit`, as before."""
    if hot and manifest_bound_as_stored(environ):
        size = stored_manifest_bytes(manifest)
        if size > HOT_MANIFEST_STORED_LIMIT:
            raise ValueError(
                f"{name} manifest is {size} bytes as stored; a hot snapshot manifest must stay within "
                f"{HOT_MANIFEST_STORED_LIMIT} (database CHECK {HOT_MANIFEST_CHECK_BYTES} less {HOT_MANIFEST_MARGIN_BYTES})"
            )
        return manifest
    size = manifest_bytes(manifest)
    if size > limit:
        raise ValueError(f"{name} manifest is {size} bytes; a lineage-head manifest must stay within {limit}")
    return manifest


# A screening generation is cohort-wide, so its manifest carries one lineage record per member (the daily and
# hourly bar heads, never a per-bar list) next to constants that do not grow: the field, gap and hourly
# contracts, the code hashes and the coverage counters. It was 5.2 MB for nine names (about 226 MB for 400)
# while it listed every source bar; it is now measured in KiB and linear in members only.
BOUNDED_SCREENING_MANIFEST_BASE_BYTES = 24 * 1024
BOUNDED_SCREENING_MANIFEST_MEMBER_BYTES = 3 * 1024


def screening_manifest_limit(members: int) -> int:
    return BOUNDED_SCREENING_MANIFEST_BASE_BYTES + BOUNDED_SCREENING_MANIFEST_MEMBER_BYTES * members


def require_bounded_screening_manifest(manifest: Mapping[str, object], *, members: int, name: str = "screening generation"):
    """Fail a producer (or a writer) whose generation manifest grows with bars instead of members."""
    # Not a hot manifest: rt.screening_generations (r204 A leaves its canonical bound as it is).
    return require_bounded_manifest(manifest, name=name, limit=screening_manifest_limit(members), hot=False)


def id_set_identity(ids: Iterable[object]) -> dict[str, object]:
    """Count and digest of a set of identifiers (order independent): what a manifest keeps of an id list."""
    ordered = sorted(str(value) for value in ids)
    return dict(count=len(ordered), sha256=canonical_sha256(ordered))


def revision_chain_sha256(pairs: Iterable[tuple[object, str]]) -> str:
    """Order-sensitive digest over (revision id, payload hash) pairs; a replaced, dropped, added or
    reordered revision changes it."""
    digest = hashlib.sha256()
    segments = [f"{revision_id}:{payload_sha256};" for revision_id, payload_sha256 in pairs]
    digest.update("".join(segments).encode("ascii"))
    return digest.hexdigest()


def _stamp(value: datetime) -> str:
    return value.isoformat()


def group_key(row: Mapping[str, object]) -> str:
    return f"{row['interval']}:{row['adjustment_basis']}"


def group_head(
    *, count: int, first_revision_id, last_revision_id, first_bar_start: datetime, last_bar_end: datetime,
    chain_sha256: str,
) -> dict[str, object]:
    return dict(
        count=count, first_revision_id=str(first_revision_id), last_revision_id=str(last_revision_id),
        first_bar_start=_stamp(first_bar_start), last_bar_end=_stamp(last_bar_end),
        chain_sha256=chain_sha256,
    )


def assemble_lineage_head(groups: Mapping[str, Mapping[str, object]]) -> dict[str, object]:
    ordered = {key: groups[key] for key in sorted(groups)}
    head = dict(
        version=LINEAGE_HEAD_VERSION, bars=sum(group["count"] for group in ordered.values()), groups=ordered,
    )
    head["sha256"] = canonical_sha256(ordered)
    return head


def rows_identity(rows: Sequence[Mapping[str, object]]) -> dict[str, object]:
    """Constant-size identity of a variable-length input list (count and canonical digest)."""
    return dict(count=len(rows), sha256=canonical_sha256(list(rows)))


def mapping_identity(mapping: Mapping[str, object]) -> dict[str, object]:
    """Constant-size identity of a keyed collection (count and canonical digest, key-order independent)."""
    return dict(count=len(mapping), sha256=canonical_sha256(mapping))


def bar_group_head(ordered_rows: Sequence[Mapping[str, object]]) -> dict[str, object]:
    """Head of one (interval, basis) group. Rows must already be ordered by bar start."""
    if not ordered_rows:
        raise ValueError("a lineage head needs at least one bar")
    first, last = ordered_rows[0], ordered_rows[-1]
    return group_head(
        count=len(ordered_rows), first_revision_id=first["bar_revision_id"],
        last_revision_id=last["bar_revision_id"], first_bar_start=first["bar_start"],
        last_bar_end=last["bar_end"],
        chain_sha256=revision_chain_sha256(
            (row["bar_revision_id"], row["payload_sha256"]) for row in ordered_rows
        ),
    )


def bar_lineage_head(rows: Iterable[Mapping[str, object]]) -> dict[str, object]:
    """Lineage head of a set of bar rows (any order; ties on bar start break by revision id)."""
    grouped: dict[str, list[Mapping[str, object]]] = {}
    for row in rows:
        grouped.setdefault(group_key(row), []).append(row)
    return assemble_lineage_head({
        key: bar_group_head(sorted(group, key=lambda row: (row["bar_start"], str(row["bar_revision_id"]))))
        for key, group in grouped.items()
    })


def universe_lineage_sha256(heads: Mapping[str, Mapping[str, object]]) -> str:
    """One digest for a set of per-ticker heads: constant size however many tickers there are."""
    return canonical_sha256(sorted((ticker, head["sha256"]) for ticker, head in heads.items()))


def reference_set(members: Iterable[Mapping[str, object]]) -> dict[str, object]:
    """Constant-size identity of a member (reference) list, for aggregate manifests. The list itself
    lives in the payload under `references`; a reader recomputes this from it and compares."""
    ordered = sorted(members, key=lambda row: (row["ticker"], str(row["security_revision_id"])))
    return dict(count=len(ordered), sha256=canonical_sha256(ordered))


def workspace_set(workspaces: Iterable[Mapping[str, object]]) -> dict[str, object]:
    """Constant-size identity of the per-ticker workspace list (ticker, snapshot id, payload hash)."""
    ordered = sorted(workspaces, key=lambda row: row["ticker"])
    return dict(count=len(ordered), sha256=canonical_sha256(ordered))


def require_member_set(identity: object, computed: Mapping[str, object], *, name: str) -> None:
    if identity != computed:
        raise ValueError(f"{name} member-set identity drift")


def memoized_on(instance: object, name: str, factory: Callable[[], T]) -> T:
    """Cache a derived value on a frozen, non-slotted dataclass instance (invalidated by `replace`,
    which builds a new instance)."""
    cache = instance.__dict__.setdefault("_derived_cache", {})
    if name not in cache:
        cache[name] = factory()
    return cache[name]


def inputs_lineage(inputs) -> dict[str, dict[str, object]]:
    """Per-ticker lineage heads of a RealtimeScreeningInput, computed once per input object in one
    pass over the bars (no per-ticker rescan, no global serialization)."""
    def build():
        by_ticker: dict[str, list[Mapping[str, object]]] = {}
        for row in inputs.bars:
            by_ticker.setdefault(row["ticker"], []).append(row)
        return {ticker: bar_lineage_head(rows) for ticker, rows in sorted(by_ticker.items())}
    return memoized_on(inputs, "bar_lineage_heads", build)


def inputs_bar_lineage_sha256(inputs) -> str:
    """Constant-size digest of every ticker's bar lineage head (what aggregate manifests carry instead
    of per-bar revision lists)."""
    return memoized_on(inputs, "bar_lineage_sha256", lambda: universe_lineage_sha256(inputs_lineage(inputs)))


def inputs_sha256(inputs) -> str:
    """Digest of a RealtimeScreeningInput that replaces `canonical_sha256(inputs)`: identity fields,
    members, actions, coverage and the per-ticker lineage heads. Cost is linear in bars with a small
    constant and never serializes a bar row."""
    def build():
        return canonical_sha256(dict(
            cohort_id=inputs.cohort_id, provider_tier=inputs.provider_tier,
            source_manifest_sha256=inputs.source_manifest_sha256, source_generation=inputs.source_generation,
            session=inputs.session, cutoff=inputs.cutoff,
            members=inputs.members, actions=inputs.actions, coverage=inputs.coverage,
            bar_lineage=inputs_bar_lineage_sha256(inputs),
        ))
    return memoized_on(inputs, "inputs_sha256", build)
