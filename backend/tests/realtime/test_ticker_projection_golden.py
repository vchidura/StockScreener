"""Byte-identity oracle for the Ticker Workspace projection on the nine-name fixture.

The stored workspace payloads (without the screening-code-dependent `context.cohort.generation` digest), the
manifest identity (everything except the source-code hash, which changes with any edit of the producer), every
persisted evidence row and the inputs of the summary and Pattern Watch producers are pinned by digest. A
performance change to the projection must leave all of them untouched. When an intentional change to the
analysis or provenance identity (not a speed-up) alters them, regenerate with
`python -B backend/tests/realtime/test_ticker_projection_golden.py` from the repository root and review the diff.
"""
import json
import os
import sys
from copy import deepcopy
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from realtime.contracts import canonical_sha256  # noqa: E402
from realtime.pattern_watch_live import LIVE_PRICE_SWITCH  # noqa: E402
from realtime.ticker_projection import (  # noqa: E402
    produce_realtime_pattern_watch_publication, produce_realtime_ticker_workspace_summary,
)
from tests.realtime.test_ticker_vertical_slice import ticker_fixture, ticker_projection  # noqa: E402

GOLDEN = {
    "pattern_watch": "432b0026d4478a13aa0e741f13117a0bb19a33c86c46cdec3cfb49ee301ba3e4",
    "screening": {
        "hourly_lineage": "aab9ac46d1949935175b55add8cd9cf9cefd691bd081a52a4455a45d0c063bc8",
        "input_sha256": "22b4fb44f175e03b2dd1a4b3a3fcc98e60b448e92f47dd9a82d57be9dd5cc4e0",
        "lineage": "f2b3c22ccd879dc85871d376abe26696f3320100360af7a890a08b9834a4ca92",
        "rows": "1951c5b76fb3c0d0c7af186937459dc840081dceef4b07235af97c0edf3591af"
    },
    "summary": "fc9ca6ddaa41d4c9830a33db77147398155d046e1d3057fd0515c19d37332000",
    "summary_charts": "b915396d4c175aa1bade66211327b530ecba96362fe89cd445d4b7ec5cb748c7",
    "workspaces": {
        "AAPL": {
            "evidence": "e23a8007d5148572b5f0cd73dbc0b5a6d8f1325caa89da948c88a6d26d8fa39e",
            "manifest": "2cf04ddda27d807f851d8baa9ae612ce2034d248836a8840d585e164ad858ea7",
            "payload": "9ee4cbd9d76f7f8d721f1408051b8e2c5a28abed4f84a3afd554ea2bee42ec1b"
        },
        "AMZN": {
            "evidence": "f4d8900734c365888a1981d3f66a467639c92569fc8ec58e51acb317fa4bc74d",
            "manifest": "d6f72685d00ebfe107de3d19df0fef51c25e8cd466c80dd89946158033adb00f",
            "payload": "bbc1f638b489b334e8d99606625d684bc8be1c689b4bc47aa8ba73d79408e999"
        },
        "IWM": {
            "evidence": "0cc8cf94a9b81c979df85eccd98c582de6c967e2cae89f82bb6d247ae953f13a",
            "manifest": "0b1bb5f8960a70a8f1103c9aac8151a5cca3708b0b61484e2c9b358fd2c3686b",
            "payload": "980c743e36cef7ab85dc5f6c60cac1d0569e363f26b86b14639066feff764c40"
        },
        "MSFT": {
            "evidence": "e1be1b51a24613400c117bf4612fdc094446e3c78eddbf602c3f6f14bd2becdc",
            "manifest": "8348fd6bc19b7f6f9f5a67433dbdf5788f671a4d1208735c6145e31cfb7ee808",
            "payload": "bc6a51324cf3e6d9b2133628119302288a228960a28c2fe0b7b2c3efd848cc15"
        },
        "NFLX": {
            "evidence": "1f73059292fea3d9d906494c6df16798f2d3aec96f9578ed5b5d4020c7d09583",
            "manifest": "92b5a33fc536895eefa0c91178f0eecc07478c9ec1058576ab3d00e72da4e8d5",
            "payload": "534d34db558d854a77e96fbb79ae685f05be0d9cf719e7a54f7da66488896d89"
        },
        "NVDA": {
            "evidence": "24c11eb03301c16b464df3da997b475e5dd1a8033df14a7b5f3b5ee70de13c11",
            "manifest": "316b8796b997539fadd35cf8e85edab6fa1cb80abf034abe9681aea1da1e2b94",
            "payload": "9fd1e678b1182998794d4d3410c66b3ad167a4b1b4055305f8f10c74fb579a7f"
        },
        "QQQ": {
            "evidence": "33f4d44736a26669075f6b27f03e7e2c650b6cd004d38ce1453ce1550741864a",
            "manifest": "aa5b0c7b6544559d19ed898eee18c1ab3286ae7f99753feff3c3d84c299ef090",
            "payload": "3d08c82fa6ac517cd72d32cfc815c2b487e7a78f9438770048b7833c5e9f46d8"
        },
        "SPY": {
            "evidence": "b2ba69dece872159c4c783d04a922170ba6210d37f5c2e7b131eb3d8883a250a",
            "manifest": "65558d1354cb43af63a239bf38a7d6b78c864588f69e866c9fb33b80a9bd11ee",
            "payload": "81ab0f2b5a04bcf713cea14f551cc48be4bcee79840df1c50a373d517c33da09"
        },
        "TSLA": {
            "evidence": "ee7e500360b472413a03b9087e33dd71593fe2733e4ca8893a45d453f7fa710c",
            "manifest": "0b0a1e659b22e376c3fa77e74390233b80f18903fee08de89f9bf60213bc8447",
            "payload": "5f693c61262a379a0f629666056b2ee01ff3ea0e057a5218e769301e512b1271"
        }
    }
}


def payload_without_generation(snapshot):
    """The stored payload minus `context.cohort.generation`: that one value is the screening manifest digest,
    which embeds the source hash of the screening modules, so it moves with any edit of them (it is checked
    against the projection's own screening generation by test_ticker_screening_generation)."""
    payload = deepcopy(snapshot.payload)
    generation = payload["context"]["cohort"].pop("generation")
    assert len(generation) == 64
    return canonical_sha256(payload)


def fingerprint(projection, inputs):
    evidence = {}
    for result in (*projection.materializations, *projection.pattern_materializations):
        for row in result.materialization.evidence:
            evidence.setdefault(row.ticker, []).append((str(row.evidence_id), row.payload_sha256))
    summary = produce_realtime_ticker_workspace_summary(inputs, projection.snapshots, projection.summary_charts)
    # Nov 23: the pinned digest is today's completed-bar publication (live-price switch OFF); ON only adds row keys,
    # which test_pattern_watch_live_nov23 checks against this same fixture.
    previous = os.environ.get(LIVE_PRICE_SWITCH)
    os.environ[LIVE_PRICE_SWITCH] = "OFF"
    try:
        pattern = produce_realtime_pattern_watch_publication(inputs, projection.snapshots)
    finally:
        if previous is None:
            os.environ.pop(LIVE_PRICE_SWITCH, None)
        else:
            os.environ[LIVE_PRICE_SWITCH] = previous
    generation = projection.screening_generation
    return dict(
        # The screening generation the workspaces name: its rows and the compact lineage heads and input identity
        # of its manifest (everything of it that does not embed the source hash of a code file).
        screening=dict(
            rows=canonical_sha256([(row.ticker, row.payload_sha256) for row in generation.rows]),
            lineage=canonical_sha256(generation.manifest["lineage"]),
            hourly_lineage=canonical_sha256(generation.manifest["hourly_lineage"]),
            input_sha256=generation.manifest["input_sha256"],
        ),
        workspaces={
            snapshot.snapshot_key: dict(
                payload=payload_without_generation(snapshot),
                manifest=canonical_sha256({
                    key: value for key, value in snapshot.source_manifest.items() if key != "code_sha256"}),
                evidence=canonical_sha256(sorted(evidence[snapshot.snapshot_key])),
            ) for snapshot in projection.snapshots
        },
        summary_charts=canonical_sha256(projection.summary_charts),
        summary=canonical_sha256([summary.payload["overview"], summary.payload["setup"]]),
        pattern_watch=canonical_sha256(pattern.payload["views"]),
    )


def test_projection_output_is_byte_identical_to_the_pinned_digests():
    assert GOLDEN, "no digests pinned: run this file as a script"
    assert fingerprint(ticker_projection(), ticker_fixture()) == GOLDEN


if __name__ == "__main__":
    print(json.dumps(fingerprint(ticker_projection(), ticker_fixture()), indent=4, sort_keys=True))
