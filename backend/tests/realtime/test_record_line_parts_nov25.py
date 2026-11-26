"""Nov 25 log-line bounds: OS_CHAIN_VERTICAL_RECORD, OPTIONS_VCRUSH_RECORD and F0DTE_RECORD go out as numbered parts
under 15,000 bytes instead of being cut (Nov 24: OS chain vertical cut to its summary in 19 of 21 windows, every V-CRUSH
line `truncated`, the F0DTE line at 14,706 bytes with 16 underlyings and no bound). Docker splits a line over 16 KiB."""
import json

from realtime import advanced_options_os_chain_vertical as cv
from realtime.advanced_options_levels import LINE_BYTE_LIMIT, record_parts, render_line

EVENT = "TEST_RECORD"


def widest(event, document):
    return len(event) + 1 + len(json.dumps(document, sort_keys=True, default=str).encode("utf-8"))


def compact(event, document):
    return f"{event} {json.dumps(document, sort_keys=True, default=str, separators=(',', ':'))}"


def items(n, size=180):
    return [{"i": index, "ticker": f"O:SPY261125C{index:08d}", "note": "x" * size} for index in range(n)]


def test_a_small_record_is_one_part_with_every_field():
    document = {"contract": "c-v1", "cutoff": "2026-11-25T15:00:00+00:00", "status": "OK", "rows": items(3)}
    (part,) = record_parts(document, "rows", event=EVENT)
    assert part == {**document, "part": 1, "parts": 1}


def test_a_large_record_is_split_in_order_and_nothing_is_cut():
    document = {"contract": "c-v1", "mode": "RECORD", "cutoff": "2026-11-25T15:00:00+00:00", "window_id": "w-1",
                "status": "OK", "summary": {"a": 1, "b": [1, 2, 3]}, "rows": items(400)}
    parts = record_parts(document, "rows", event=EVENT)
    assert len(parts) > 1
    assert [row for part in parts for row in part["rows"]] == document["rows"]
    assert [(part["part"], part["parts"]) for part in parts] == [(i + 1, len(parts)) for i in range(len(parts))]
    for part in parts:
        assert widest(EVENT, part) <= LINE_BYTE_LIMIT
        assert render_line(EVENT, part) == compact(EVENT, part)  # the levels limiter has nothing to shorten
    assert parts[0]["summary"] == document["summary"] and parts[0]["status"] == "OK"
    for part in parts[1:]:
        assert set(part) == {"contract", "mode", "cutoff", "window_id", "part", "parts", "rows"}
    # Parts are filled: each part but the last would overflow with the next part's first row.
    for part, following in zip(parts, parts[1:]):
        assert widest(EVENT, {**part, "rows": [*part["rows"], following["rows"][0]]}) > LINE_BYTE_LIMIT


def test_an_item_too_large_for_any_part_keeps_its_short_fields():
    big = {"i": 7, "ticker": "O:QQQ", "blob": "y" * 40_000, "nested": {"k": list(range(5_000))}}
    parts = record_parts({"cutoff": "c", "rows": [{"i": 1}, big, {"i": 2}]}, "rows", event=EVENT)
    rows = [row for part in parts for row in part["rows"]]
    assert rows == [{"i": 1}, {"i": 7, "ticker": "O:QQQ", "item_truncated": True}, {"i": 2}]
    assert all(widest(EVENT, part) <= LINE_BYTE_LIMIT for part in parts)


def test_a_head_that_leaves_no_room_moves_the_items_to_part_two():
    head = {"cutoff": "c", "summary": "z" * 14_850}  # leaves less room than one row (~240 bytes)
    parts = record_parts({**head, "rows": items(5)}, "rows", event=EVENT)
    assert parts[0]["rows"] == [] and parts[0]["summary"] == head["summary"]
    assert [row for part in parts[1:] for row in part["rows"]] == items(5)
    assert all(widest(EVENT, part) <= LINE_BYTE_LIMIT for part in parts)
    # A smaller head is filled first: rows go to part 1 while they fit.
    roomy = record_parts({"cutoff": "c", "summary": "z" * 14_000, "rows": items(5)}, "rows", event=EVENT)
    assert 0 < len(roomy[0]["rows"]) < 5 and all(widest(EVENT, part) <= LINE_BYTE_LIMIT for part in roomy)


def test_an_empty_list_is_one_part():
    assert record_parts({"cutoff": "c", "rows": []}, "rows") == [{"cutoff": "c", "rows": [], "part": 1, "parts": 1}]
    assert record_parts({"cutoff": "c"}, "rows") == [{"cutoff": "c", "rows": [], "part": 1, "parts": 1}]


def _signal(lane, index):
    return {"signal_id": f"{lane}-{index}", "underlyer": "NVDA", "structure": "PUT_DEBIT_VERTICAL",
            "long": {"ticker": f"O:NVDA261202P{index:08d}", "bid": 3.1, "ask": 3.2, "delta": -0.52, "oi": 1080},
            "short": {"ticker": f"O:NVDA261202P{index + 1:08d}", "bid": 1.1, "ask": 1.2, "delta": -0.28, "oi": 980},
            "scenarios": {"target": {"vertical": 0.69, "single": 1.09}, "stop": {"vertical": -0.4, "single": -0.5}},
            "today": {"contract": "O:NVDA261202P00150000", "package_legs": 1}, "reason_detail": "r" * 300}


def test_os_chain_vertical_window_parts_keep_every_build_visible():
    lanes = {lane: {"detector": lane, "status": "OK", "signals_n": 60, "built": 60, "rejected": {"OSCV_X": 2},
                    "signals": [_signal(lane, i) for i in range(60)], "truncated": False}
             for lane in ("OS1", "OS2")}
    document = cv.window_document(cv.datetime.fromisoformat("2026-11-25T15:00:00+00:00"), "w-1", lanes)
    assert len(render_line(cv.OS_CHAIN_VERTICAL_RECORD_EVENT, document, cv.LINE_BYTE_LIMIT)) < 2_000  # the old cut
    parts = cv.window_parts(document)
    assert len(parts) > 1
    signals = [entry for part in parts for entry in part["signals"]]
    assert [(entry["lane"], entry["signal_id"]) for entry in signals] == [
        (lane, f"{lane}-{i}") for lane in ("OS1", "OS2") for i in range(60)]
    assert parts[0]["lanes"]["OS2"] == {key: value for key, value in lanes["OS2"].items() if key != "signals"}
    assert parts[0]["built"] == 120 and all(part["detector_id"] == cv.DETECTOR_ID for part in parts)
    for part in parts:
        line = render_line(cv.OS_CHAIN_VERTICAL_RECORD_EVENT, part, cv.LINE_BYTE_LIMIT)
        assert line == compact(cv.OS_CHAIN_VERTICAL_RECORD_EVENT, part) and len(line.encode()) <= cv.LINE_BYTE_LIMIT


def test_os_chain_vertical_record_emits_every_part(monkeypatch):
    monkeypatch.setenv(cv.OS_CHAIN_VERTICAL_SETTING, "RECORD")
    cutoff = cv.datetime.fromisoformat("2026-11-25T15:00:00+00:00")
    cv._MEMO.update(key=("c-1", cutoff.isoformat()), lanes={
        "OS2": {"detector": "OS2", "status": "OK", "built": 60, "signals": [_signal("OS2", i) for i in range(60)]}})
    lines = []
    summary = cv.record_os_chain_verticals(cutoff=cutoff, window_id="w-1", emit=lambda e, d: lines.append((e, d)))
    assert summary == {"built": 60} and len(lines) > 1
    assert {event for event, _ in lines} == {cv.OS_CHAIN_VERTICAL_RECORD_EVENT}
    assert sum(len(document["signals"]) for _, document in lines) == 60
    assert [document["part"] for _, document in lines] == list(range(1, len(lines) + 1))


def test_vcrush_like_names_split_without_truncation():
    names = [{"underlyer": f"N{index:02d}", "verdict": "RICH_IV", "richness": 1.2, "atm_iv": 0.45, "hv20": 0.31,
              "expiries": [{"expiry": "2026-11-27", "iv": 0.5, "move": 0.031, "note": "e" * 120}] * 3,
              "structure": {"status": "OK", "legs": ["a" * 40] * 4}} for index in range(25)]
    document = {"mode": "RECORD", "session": "2026-11-25", "equity_cutoff": "2026-11-25T15:00:00+00:00",
                "window_id": "w-1", "version": "v", "policy_sha256": "s", "crush_setup": [], "rich_iv": ["N00"],
                "names": names}
    parts = record_parts(document, "names", event="OPTIONS_VCRUSH_RECORD")
    assert [name for part in parts for name in part["names"]] == names
    for part in parts:
        line = render_line("OPTIONS_VCRUSH_RECORD", part)
        assert "truncated" not in json.loads(line.split(" ", 1)[1]) and len(line.encode()) <= LINE_BYTE_LIMIT
