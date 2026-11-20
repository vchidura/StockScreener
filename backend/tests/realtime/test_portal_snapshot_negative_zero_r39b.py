"""G102 R39b (Nov 20): a portal snapshot's checksums must match the body jsonb stores (jsonb has no negative zero).

Nov 19: the TSLA close publication was hashed with ``multi.confluence_zones[0].distance_pct = -0.0``; jsonb returned
0.0, the payload checksum no longer matched and every TSLA ticker read refused until the next publication.
"""
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from realtime.contracts import canonical_json, canonical_sha256
from realtime.portal_projection import build_portal_snapshot
from realtime.preflight import ProviderTier

COHORT = UUID("5a45aa30-32b5-58e6-8679-58f5234b545b")
AT = datetime(2026, 11, 19, 21, 0, tzinfo=timezone.utc)


def _jsonb(value):
    # What jsonb returns for canonical JSON: numbers keep their digits, a negative zero loses its sign.
    return json.loads(canonical_json(value), parse_float=lambda text: float(text) + 0.0)


def _build(payload, manifest=None):
    return build_portal_snapshot(
        cohort_id=COHORT, provider_tier=ProviderTier.MASSIVE_ADVANCED, snapshot_type="TICKER_WORKSPACE_V1",
        snapshot_key="TSLA", source_generation=13, source_manifest=manifest or {"version": "TICKER_WORKSPACE_V1"},
        payload=payload, generated_at=AT,
    )


def _tsla(distance):
    return {
        "ticker": "TSLA", "version": "TICKER_WORKSPACE_V1",
        "multi": {"confluence_zones": [{"distance_pct": distance, "price": 401.25}, {"distance_pct": -1.5}]},
        "quote": {"change_percent": -3.12, "levels": (1.0, -0.0, 2.5)},
    }


def test_tsla_shape_checksum_matches_the_stored_body():
    snapshot = _build(_tsla(-0.0))
    stored = _jsonb(snapshot.payload)
    assert canonical_sha256(stored) == snapshot.payload_sha256
    assert canonical_sha256(_jsonb(snapshot.source_manifest)) == snapshot.source_manifest_sha256
    assert "-0.0" not in canonical_json(snapshot.payload)


def test_negative_zero_and_zero_give_the_same_identity():
    assert _build(_tsla(-0.0)).snapshot_id == _build(_tsla(0.0)).snapshot_id
    assert _build(_tsla(-0.0)).payload_sha256 == _build(_tsla(0.0)).payload_sha256


def test_without_negative_zero_nothing_changes():
    payload = {"ticker": "TSLA", "values": [0.0, -0.01, 1e-07, -2.5, 0, -3], "nested": {"a": (1.5, -0.25)},
               "text": "range -0.0 to 1"}
    manifest = {"version": "TICKER_WORKSPACE_V1", "threshold": -0.5}
    snapshot = _build(payload, manifest)
    assert snapshot.payload is payload
    assert snapshot.source_manifest is manifest
    assert snapshot.payload_sha256 == canonical_sha256(payload)
    assert snapshot.source_manifest_sha256 == canonical_sha256(manifest)


def test_string_that_looks_like_negative_zero_is_kept():
    payload = {"note": "x:-0.0,y", "list": ["[-0.0]"]}
    snapshot = _build(payload)
    assert snapshot.payload == payload
    assert snapshot.payload_sha256 == canonical_sha256(payload)


def test_negative_zero_in_the_manifest():
    snapshot = _build({"ticker": "TSLA"}, {"version": "TICKER_WORKSPACE_V1", "zones": [{"d": -0.0}]})
    assert canonical_sha256(_jsonb(snapshot.source_manifest)) == snapshot.source_manifest_sha256
    assert snapshot.source_manifest == {"version": "TICKER_WORKSPACE_V1", "zones": [{"d": 0.0}]}


def test_negative_zero_the_walk_does_not_reach():
    @dataclass(frozen=True)
    class Zone:
        distance_pct: float

    snapshot = _build({"ticker": "TSLA", "zones": [Zone(-0.0)]})
    assert canonical_sha256(_jsonb(snapshot.payload)) == snapshot.payload_sha256
    assert "-0.0" not in canonical_json(snapshot.payload)


def test_other_values_are_kept_exactly():
    payload = _tsla(-0.0)
    snapshot = _build(payload)
    assert snapshot.payload["multi"]["confluence_zones"][1]["distance_pct"] == -1.5
    assert snapshot.payload["quote"]["levels"] == (1.0, 0.0, 2.5)
    assert snapshot.payload["quote"]["change_percent"] == -3.12
    # The caller's body is not mutated.
    assert str(payload["multi"]["confluence_zones"][0]["distance_pct"]) == "-0.0"
