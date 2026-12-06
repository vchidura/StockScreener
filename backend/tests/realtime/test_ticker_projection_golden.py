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
    "pattern_watch": "44e26eb2f17189c6789900b5cda51a0fda18e03bf14b9c3723dba60fddb11770",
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
            "evidence": "e48265cb460608ab67502bee4d04100c37a1e55f1539b3a2f122b888ba70888b",
            "manifest": "2cf04ddda27d807f851d8baa9ae612ce2034d248836a8840d585e164ad858ea7",
            "payload": "58760e6f15904b39f1995ac374c8bed285bad89de6d6e66a5d90c107ec8ccef9"
        },
        "AMZN": {
            "evidence": "02d7a2cfcba888ae610c4b2fe5edf14b290247e2d8137ad729022be3e6853c7c",
            "manifest": "d6f72685d00ebfe107de3d19df0fef51c25e8cd466c80dd89946158033adb00f",
            "payload": "c4968b977b3bbec9f63238ac2194b71bbdfaef148b5fc6f071033393735a718f"
        },
        "IWM": {
            "evidence": "520630f361a96a63c0750792cb089fafca67f15e810df19107694fb549b42b4b",
            "manifest": "0b1bb5f8960a70a8f1103c9aac8151a5cca3708b0b61484e2c9b358fd2c3686b",
            "payload": "20433cd3a56b21c6d7e510c7a1f37dd286d1a1dfa269e83670f62ce756909cbc"
        },
        "MSFT": {
            "evidence": "c3984ff124a6a938cd69ac42e823e2b4d31eb11106da59ed11d7dcb66b67f59f",
            "manifest": "8348fd6bc19b7f6f9f5a67433dbdf5788f671a4d1208735c6145e31cfb7ee808",
            "payload": "cd102e495fc8fc728bdb754990e718605b7fa79a9a8b5cb7c19a4b3df3b8409a"
        },
        "NFLX": {
            "evidence": "3e18c29001eaab77e2f4043ce90573aa14e180f2b4d8a844cdc932d48e8ec56e",
            "manifest": "92b5a33fc536895eefa0c91178f0eecc07478c9ec1058576ab3d00e72da4e8d5",
            "payload": "cbbb3b970a2f6e024427681e55391fcf1cf783a38e3c7c7549de2334cfc92cbf"
        },
        "NVDA": {
            "evidence": "a693efc0851881e1f93fe51959249be56ff36f926f2fe296919e4714f7578529",
            "manifest": "316b8796b997539fadd35cf8e85edab6fa1cb80abf034abe9681aea1da1e2b94",
            "payload": "095b360695f43df99efc7332d68bc7b08d878e454d76005f22f7e156d8a68151"
        },
        "QQQ": {
            "evidence": "944cad7fb7b06677b1094d30a8f0dbb6e575c0facbb80dcb0ad76c1eafbab5dd",
            "manifest": "aa5b0c7b6544559d19ed898eee18c1ab3286ae7f99753feff3c3d84c299ef090",
            "payload": "2a54afb2757f04fac1c8a9994008eb68d08dc22813edd7b08e3bffb1b6d47068"
        },
        "SPY": {
            "evidence": "6c72dedc01976e537919635ca5517f3468cfb314de9ff0861250f855e12374a7",
            "manifest": "65558d1354cb43af63a239bf38a7d6b78c864588f69e866c9fb33b80a9bd11ee",
            "payload": "65a5b766d21c7b6ae125b2741faaa11f3bac95e3294b82d9abf181cfa14f9007"
        },
        "TSLA": {
            "evidence": "32250cfbc93826f0b3c2324540433118a085df0f38f6b2e26421ab4292ee4792",
            "manifest": "0b0a1e659b22e376c3fa77e74390233b80f18903fee08de89f9bf60213bc8447",
            "payload": "2183f8760ce345f0845ac9bfa141dc8aff51bac4e718598ea275c50c31ea9ce2"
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
