"""r204 A (Dec 2), permanent since r205 (Dec 3; was REALTIME_V2_MANIFEST_BOUND_AS_STORED=ON): a hot manifest measured the
way rt.portal_snapshot_hot's CHECK measures it (`octet_length(source_manifest::text) <= 16384`), with a 512-byte margin.
The key is no longer read: a value still set (OFF, ON or anything else) changes nothing.

The measure (`lineage_head.stored_manifest_bytes` / `jsonb_text`) was proven equal to PostgreSQL 17 on the Dec 1 copy:
text and octet length equal on all 35,196 stored manifests of rt.portal_snapshot_hot / _kept (every snapshot type) and on
52 synthetic edge cases (numbers, non-ASCII, control characters, key order). The pinned case below is PostgreSQL's own
output for `canonical_json(case)::jsonb::text`."""
import json

import pytest

from realtime import lineage_head
from realtime.contracts import canonical_json
from realtime.lineage_head import (
    BOUNDED_MANIFEST_BYTES,
    HOT_MANIFEST_STORED_LIMIT,
    jsonb_text,
    manifest_bytes,
    require_bounded_manifest,
    require_bounded_screening_manifest,
    stored_manifest_bytes,
)

OLD_SWITCH = "REALTIME_V2_MANIFEST_BOUND_AS_STORED"
# canonical_json(case) and PostgreSQL 17's `%s::jsonb::text` of it (dec01-pg, Dec 2 05:40 UTC), JSON-escaped.
CANONICAL = json.loads(r'''"{\"a\":{\"\":false,\"y\":true,\"zz\":null},\"aa\":[1e+16,-0.0,2.0,1.5e-07,0.1,7],\"ab\":{},\"b\":1e-05,\"\\u00e9\":\"\\u00e9\\n\\u0001\\\"\\\\x7f\",\"\\ud83d\\ude00\":[]}"''')
POSTGRES = json.loads(r'''"{\"a\": {\"\": false, \"y\": true, \"zz\": null}, \"b\": 0.00001, \"aa\": [10000000000000000, 0.0, 2.0, 0.00000015, 0.1, 7], \"ab\": {}, \"\u00e9\": \"\u00e9\\n\\u0001\\\"\\\\x7f\", \"\ud83d\ude00\": []}"''')
POSTGRES_OCTETS = 161
CHAIN_ENTRY = {"cohort_id": "00000000-0000-0000-0000-000000000001", "provider_tier": "MASSIVE_ADVANCED",
               "history_before": "2026-11-02T14:30:00+00:00", "binding_sha256": "b" * 64}


def test_the_switch_is_gone_from_the_module():
    assert not hasattr(lineage_head, "manifest_bound_as_stored")
    assert not hasattr(lineage_head, "MANIFEST_BOUND_AS_STORED_SWITCH")


def test_the_measure_is_postgresql_jsonb_text():
    assert jsonb_text(json.loads(CANONICAL)) == POSTGRES
    assert len(POSTGRES.encode("utf-8", "surrogatepass")) == POSTGRES_OCTETS
    assert stored_manifest_bytes(json.loads(CANONICAL)) == POSTGRES_OCTETS


@pytest.mark.parametrize("value,text", [
    (1e-05, "0.00001"), (1e16, "10000000000000000"), (-0.0, "0.0"), (2.0, "2.0"), (1.5e-07, "0.00000015"),
    (-2.5e-10, "-0.00000000025"), (123456789.123456789, "123456789.12345679"), (2 ** 70, str(2 ** 70)), (True, "true"),
    ("é\u2028", '"é\u2028"'), ({"bb": 1, "a": 2, "é": 3}, '{"a": 2, "bb": 1, "é": 3}'), ([], "[]"), ({}, "{}"),
])
def test_numbers_strings_and_key_order(value, text):
    assert jsonb_text(value) == text


def test_odd_values_are_refused():
    with pytest.raises(ValueError, match="finite"):
        jsonb_text(float("nan"))
    with pytest.raises(TypeError):
        jsonb_text(object())


def _manifest_between_the_two_measures():
    """A manifest whose canonical size is within 16 KiB but whose stored (jsonb text) size passes the CHECK's 16,384:
    what r203a's 16 KiB canonical guard lets through to the database."""
    for depth in range(1, 200):
        manifest = dict(version="TICKER_WORKSPACE_V1", history_scope_chain=[CHAIN_ENTRY] * depth, pad="x" * 200)
        if manifest_bytes(manifest) <= 16 * 1024 < stored_manifest_bytes(manifest):
            return manifest
    raise AssertionError("no depth falls between the two measures")


def test_a_manifest_that_is_not_hot_keeps_the_canonical_measure():
    manifest = _manifest_between_the_two_measures()
    assert require_bounded_manifest(manifest, name="X", limit=16 * 1024, hot=False) is manifest
    with pytest.raises(ValueError, match="lineage-head manifest must stay within 10240"):
        require_bounded_manifest(manifest, name="X", hot=False)


def test_the_producer_fails_before_the_database_check_can_fail_the_publication():
    manifest = _manifest_between_the_two_measures()
    with pytest.raises(ValueError, match=r"Ticker workspace X manifest is \d+ bytes as stored; a hot snapshot manifest "
                                         r"must stay within 15872 \(database CHECK 16384 less 512\)"):
        require_bounded_manifest(manifest, name="Ticker workspace X", limit=16 * 1024)


def test_the_canonical_limit_of_a_hot_manifest_is_ignored_and_the_margin_kept():
    small = dict(history_scope_chain=[CHAIN_ENTRY] * 40)  # ~9.0 KB canonical / ~9.4 KB stored
    assert manifest_bytes(small) <= BOUNDED_MANIFEST_BYTES
    larger = dict(history_scope_chain=[CHAIN_ENTRY] * 60)  # over 10 KiB canonical, under 15,872 stored
    assert manifest_bytes(larger) > BOUNDED_MANIFEST_BYTES and stored_manifest_bytes(larger) <= HOT_MANIFEST_STORED_LIMIT
    assert require_bounded_manifest(larger, name="Dashboard") is larger
    edge = dict(pad="x" * (HOT_MANIFEST_STORED_LIMIT - len('{"pad": ""}')))
    assert stored_manifest_bytes(edge) == HOT_MANIFEST_STORED_LIMIT
    assert require_bounded_manifest(edge, name="edge") is edge
    with pytest.raises(ValueError, match="as stored"):
        require_bounded_manifest(dict(edge, pad=edge["pad"] + "x"), name="edge")


def test_the_screening_generation_is_not_a_hot_manifest(monkeypatch):
    monkeypatch.setattr(lineage_head, "stored_manifest_bytes", lambda manifest: pytest.fail("measured as stored"))
    manifest = dict(rows=["x" * 100] * 10)
    assert require_bounded_screening_manifest(manifest, members=1) is manifest


@pytest.mark.parametrize("raw", [None, "OFF", "ON", "garbage"])
def test_a_value_of_the_removed_key_still_set_is_ignored(monkeypatch, raw):
    """r205: the key is no longer read - OFF, ON or any other value left in an environment measures as stored."""
    manifest = dict(history_scope_chain=[CHAIN_ENTRY] * 60)
    if raw is None:
        monkeypatch.delenv(OLD_SWITCH, raising=False)
    else:
        monkeypatch.setenv(OLD_SWITCH, raw)
    assert require_bounded_manifest(manifest, name="Pattern Watch") is manifest
    with pytest.raises(ValueError, match="as stored"):
        require_bounded_manifest(_manifest_between_the_two_measures(), name="Pattern Watch", limit=16 * 1024)


def test_producers_bound_their_hot_manifests_as_stored(monkeypatch):
    """Every hot producer that went through the 10 KiB / 16 KiB canonical guard now goes through the stored measure."""
    from realtime.dashboard_projection import produce_realtime_dashboard
    from realtime.ticker_projection import (
        produce_realtime_pattern_watch_publication,
        produce_realtime_ticker_workspace_summary,
    )
    from tests.realtime.test_dashboard_vertical_slice import dashboard_fixture
    from tests.realtime.test_ticker_vertical_slice import ticker_fixture, ticker_projection

    seen = []
    measure = lineage_head.stored_manifest_bytes

    def recorder(manifest):
        seen.append(manifest.get("version"))
        return measure(manifest)

    monkeypatch.delenv(OLD_SWITCH, raising=False)
    monkeypatch.setattr(lineage_head, "stored_manifest_bytes", recorder)
    ticker = ticker_projection()
    produce_realtime_ticker_workspace_summary(ticker_fixture(), ticker.snapshots, ticker.summary_charts)
    produce_realtime_pattern_watch_publication(ticker_fixture(), ticker.snapshots)
    produce_realtime_dashboard(dashboard_fixture())
    assert {"TICKER_WORKSPACE_SUMMARY_V1", "PATTERN_WATCH_V1", "DASHBOARD_V1"} <= set(seen)
    monkeypatch.setattr(lineage_head, "HOT_MANIFEST_STORED_LIMIT", 64)
    with pytest.raises(ValueError, match="as stored"):
        produce_realtime_dashboard(dashboard_fixture())


def test_a_workspace_over_the_stored_bound_is_one_unavailable_ticker(monkeypatch):
    from realtime.ticker_projection import project_realtime_ticker_workspace
    from tests.realtime.test_ticker_vertical_slice import ticker_fixture

    inputs = ticker_fixture()
    tickers = sorted(member["ticker"] for member in inputs.members)
    measure = lineage_head.stored_manifest_bytes

    def one_too_large(manifest):
        size = measure(manifest)
        return size + HOT_MANIFEST_STORED_LIMIT if manifest.get("reference", {}).get("ticker") == tickers[0] else size

    monkeypatch.delenv(OLD_SWITCH, raising=False)
    monkeypatch.setattr(lineage_head, "stored_manifest_bytes", one_too_large)
    projection = project_realtime_ticker_workspace(inputs)
    assert [item["ticker"] for item in projection.unavailable_members] == [tickers[0]]
    assert "as stored" in projection.unavailable_members[0]["reason"]
    assert sorted(snapshot.snapshot_key for snapshot in projection.snapshots) == tickers[1:]
