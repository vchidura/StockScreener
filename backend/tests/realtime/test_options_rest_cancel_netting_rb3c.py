"""G106 RB3c: a REST cancel is netted against the print it cancels (REALTIME_V3_OPTIONS_REST_CANCEL_NETTING OFF /
RECORD / ON). No provider calls, no database: `_StoreCursor` answers the module's own statements from an in-memory
trade store with the same semantics (the statements themselves were run read-only on the Nov 25 copy). The fixtures
are the real Nov 25 executions: QQQ 261130 P610 (same-batch cancel, then a 202 late print), NVDA 270115 C145 (cancel
two batches after the original) and AMZN 261127 C250 (original 41 minutes before the cancel, outside the window)."""
from __future__ import annotations

import hashlib
import importlib
import json
import random
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
from types import SimpleNamespace
from uuid import UUID

import pytest

from realtime import options_broad_scan as scan
from realtime import options_rest_trades as rest
from test_options_broad_scan_rb import _change

UTC = timezone.utc
DAY = date(2026, 11, 25)
QQQ = "O:QQQ261130P00610000"
NVDA = "O:NVDA270115C00145000"
AMZN = "O:AMZN261127C00250000"
SECOND = 1_000_000_000


@lru_cache(maxsize=1)
def _classifier():
    return rest.condition_classifier()


def _at(hours, minutes, seconds=0):
    return datetime(2026, 11, 25, hours, minutes, seconds, tzinfo=UTC)


def _ns_at(moment):
    return int(moment.timestamp()) * SECOND


def _trade(ticker, sip_ns, sequence, *, price, size, conditions, exchange=300, correction=0):
    return rest.RestTrade(
        contract_ticker=ticker, sip_timestamp_ns=sip_ns, sequence_number=sequence, exchange=exchange,
        price=Decimal(str(price)), size=size, correction=correction, conditions=tuple(conditions),
        participant_timestamp_ns=None, treatment=_classifier()(tuple(conditions)))


# The real Nov 25 executions (rt.option_rest_trades on the local copy of the close dump).
QQQ_ORIGINAL = _trade(QQQ, 1795621867614918237, 1095662022, price="11.18", size=24000, conditions=(235,))
QQQ_CANCEL = _trade(QQQ, 1795622010011611418, 1124709908, price="11.18", size=24000, conditions=(201,))
QQQ_LATE = _trade(QQQ, 1795622010011611418, 1124709909, price="11.18", size=10000, conditions=(202,))
NVDA_ORIGINAL = _trade(NVDA, 1795625293784170607, 1706587791, price="13.49", size=20000, conditions=(234,))
NVDA_CANCEL = _trade(NVDA, 1795625794315949975, 1778717097, price="13.49", size=20000, conditions=(203,))
AMZN_ORIGINAL = _trade(AMZN, 1795634633973968207, 3259003706, price="1.39", size=500, conditions=(242,), exchange=323)
AMZN_CANCEL = _trade(AMZN, 1795637107928397195, 3540876686, price="1.39", size=500, conditions=(201,), exchange=323)
# The batches' fetch ends on Nov 25 (rt.option_rest_trade_batches); each window ends 60 s earlier.
FETCH_TO = {16: _at(15, 56, 31), 27: _at(16, 52, 27), 28: _at(16, 56, 34), 29: _at(17, 2, 0), 58: _at(19, 26, 49),
            66: _at(20, 7, 45)}


# ---- the store -------------------------------------------------------------------------------------------------------

class _Store:
    """rt.option_rest_trades in memory: insert-only, the same key; `first_batch_sequence` is the first batch seen."""

    def __init__(self):
        self.trades, self.keys, self.statements = [], set(), []
        self.batches, self.activity, self.fail_on = [], [], None

    def add(self, trades, batch, session=DAY):
        inserted = []
        for trade in trades:
            key = (session, trade.contract_ticker, trade.sip_timestamp_ns, trade.sequence_number, trade.exchange,
                   trade.body_hash)
            if key in self.keys:
                continue
            self.keys.add(key)
            self.trades.append({"session_date": session, "contract_ticker": trade.contract_ticker,
                                "sip_timestamp_ns": trade.sip_timestamp_ns, "sequence_number": trade.sequence_number,
                                "exchange": trade.exchange, "price": trade.price, "size": trade.size,
                                "correction": trade.correction, "treatment": trade.treatment,
                                "first_batch_sequence": batch})
            inserted.append((trade.contract_ticker, trade.sip_timestamp_ns))
        return inserted

    def cursor(self):
        return _StoreCursor(self)


def _identities(rows):
    grouped = {}
    for row in rows:
        key = (row["contract_ticker"], row["sip_timestamp_ns"], row["sequence_number"], row["exchange"])
        grouped.setdefault(key, []).append(row)
    return [{"key": key, "contract_ticker": key[0], "sip": key[1], "sequence": key[2], "exchange": key[3],
             "bodies": len(bodies), "regular": all(body["correction"] == 0 for body in bodies),
             "included": all(body["treatment"] == "INCLUDED" for body in bodies),
             "canceled": all(body["treatment"] == "CANCELED" for body in bodies),
             "any_canceled": any(body["treatment"] == "CANCELED" for body in bodies),
             "price": max(body["price"] for body in bodies), "size": max(body["size"] for body in bodies),
             "first_batch_sequence": min(body["first_batch_sequence"] for body in bodies)}
            for key, bodies in grouped.items()]


class _StoreCursor:
    """Answers CANCEL_SCOPE_SQL, NETTING_SQL, AGGREGATE_SQL and AGGREGATE_NETTED_SQL with their SQL semantics."""

    def __init__(self, store):
        self.store, self.result = store, []

    def execute(self, sql, params=None):
        self.store.statements.append((sql, params))
        if self.store.fail_on is not None and sql == self.store.fail_on:
            raise RuntimeError("canceling statement due to statement timeout")
        if sql == rest.CANCEL_SCOPE_SQL:
            self.result = self._scope(params)
        elif sql == rest.NETTING_SQL:
            self.result = self._netting(params)
        elif sql in (rest.AGGREGATE_SQL, rest.AGGREGATE_NETTED_SQL):
            self.result = self._aggregate(params, netted=sql == rest.AGGREGATE_NETTED_SQL)
        else:
            self.result = []

    def fetchall(self):
        return self.result

    def _known(self, params, tickers):
        return [row for row in self.store.trades if row["session_date"] == params["session"]
                and row["contract_ticker"] in tickers and row["first_batch_sequence"] <= params["sequence"]]

    def _scope(self, params):
        rows = [row for row in self._known(params, params["tickers"])
                if params["from_ns"] <= row["sip_timestamp_ns"] < params["to_ns"] and row["treatment"] == "CANCELED"]
        return sorted({(row["contract_ticker"], row["exchange"], row["price"], row["size"]) for row in rows})

    def _netting(self, params):
        groups = set(zip(params["g_tickers"], params["g_exchanges"], params["g_prices"], params["g_sizes"]))
        known = self._known(params, params["cancel_tickers"])
        keyed = {(row["contract_ticker"], row["sip_timestamp_ns"], row["sequence_number"], row["exchange"])
                 for row in known if row["sip_timestamp_ns"] < params["to_ns"]
                 and (row["contract_ticker"], row["exchange"], row["price"], row["size"]) in groups}
        bodies = [row for row in known if
                  (row["contract_ticker"], row["sip_timestamp_ns"], row["sequence_number"], row["exchange"]) in keyed]
        out = []
        for item in _identities(bodies):
            usable = item["bodies"] == 1 and item["regular"]
            if not ((usable and (item["included"] or item["canceled"])) or item["any_canceled"]):
                continue
            role = "CANCEL" if usable and item["canceled"] else "ORIGINAL" if usable and item["included"] \
                else "CANCEL_UNUSABLE"
            out.append({"contract_ticker": item["contract_ticker"], "sip_timestamp_ns": item["sip"],
                        "sequence_number": item["sequence"], "exchange": item["exchange"], "price": item["price"],
                        "size": item["size"], "first_batch_sequence": item["first_batch_sequence"], "role": role})
        return sorted(out, key=lambda row: (row["contract_ticker"], row["exchange"], row["price"], row["size"],
                                            row["sip_timestamp_ns"], row["sequence_number"]))

    def _aggregate(self, params, *, netted):
        reversed_ids = set(zip(params["r_tickers"], params["r_sips"], params["r_sequences"],
                               params["r_exchanges"])) if netted else set()
        rows = [row for row in self._known(params, params["tickers"])
                if params["from_ns"] <= row["sip_timestamp_ns"] < params["to_ns"]]
        by_contract = {}
        for item in _identities(rows):
            by_contract.setdefault(item["contract_ticker"], []).append(item)
        out = []
        for ticker, items in sorted(by_contract.items()):
            eligible = [item for item in items if item["bodies"] == 1 and item["regular"] and item["included"]
                        and item["key"] not in reversed_ids]
            settled = [item for item in eligible if item["sip"] < params["end_ns"]]
            tail = [item for item in eligible if item["sip"] >= params["end_ns"]]
            values = {"contract_ticker": ticker}
            for seconds in (300, 600, 1800):
                chosen = [item for item in settled if item["sip"] >= params[f"w{seconds}"]]
                values[f"volume_{seconds}"] = sum(item["size"] for item in chosen)
                values[f"trades_{seconds}"] = len(chosen)
                values[f"premium_{seconds}"] = sum((item["price"] * item["size"] * 100 for item in chosen), Decimal(0))
            values.update(
                latest_ns=max((item["sip"] for item in settled), default=None),
                tail_volume=sum(item["size"] for item in tail), tail_trades=len(tail),
                tail_premium=sum((item["price"] * item["size"] * 100 for item in tail), Decimal(0)),
                tail_latest_ns=max((item["sip"] for item in tail), default=None),
                conflicts=sum(1 for item in items if item["bodies"] > 1),
                corrections=sum(1 for item in items if item["bodies"] == 1 and not item["regular"]),
                not_included=sum(1 for item in items if item["bodies"] == 1 and item["regular"]
                                 and not item["included"]))
            out.append(tuple(values[name] for name in ("contract_ticker",) + rest.AGGREGATE_FIELDS))
        return out


# ---- helpers ---------------------------------------------------------------------------------------------------------

def _candidate(ticker, underlying):
    candidate = scan.select_candidates([_change(ticker, 600)], session_date=DAY, monitored={ticker}).candidates[0]
    observation = replace(candidate.observation, underlying=underlying)
    return replace(candidate, change=replace(candidate.change, observation=observation))


def _build(store, candidates, sequence, mode, *, fetch_to=None):
    """One batch's rows as the recorder's closing step builds them (coverage COMPLETE over the last two hours)."""
    fetch_to = FETCH_TO[sequence] if fetch_to is None else fetch_to
    window_end = fetch_to - timedelta(seconds=60)
    coverage = {candidate.contract_ticker: rest.Coverage(fetch_to - timedelta(hours=2), fetch_to, window_end)
                for candidate in candidates}
    return rest.activity_rows_cursor(
        store.cursor(), candidates, batch_id=UUID(int=sequence), batch_sequence=sequence, session_date=DAY,
        fetch_to=fetch_to, window_end=window_end,
        states={candidate.contract_ticker: rest.COVERAGE_COMPLETE for candidate in candidates},
        coverage=coverage, results={}, cancel_netting=mode)


def _windows(row):
    return {name: row[f"window_{name}_volume"] for name in ("5m", "10m", "30m")}


def _small(ticker, moment, sequence, size, *, exchange=300, price="11.00", conditions=(209,)):
    return _trade(ticker, _ns_at(moment), sequence, price=price, size=size, conditions=conditions, exchange=exchange)


def _nt(sip, sequence, role, *, ticker=QQQ, exchange=300, price="11.18", size=24000, batch=16):
    return rest.NettingTrade(ticker, sip, sequence, exchange, Decimal(price), size, batch, role)


# ---- the switch ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [(None, "OFF"), ("", "OFF"), (" off ", "OFF"), ("record", "RECORD"),
                                          (" On ", "ON")])
def test_the_switch_is_off_unless_record_or_on(raw, expected):
    environ = {} if raw is None else {rest.CANCEL_NETTING_SETTING: raw}
    assert rest.cancel_netting_mode(environ).value == expected


@pytest.mark.parametrize("raw", ["1", "true", "YES", "RECORDING"])
def test_any_other_value_is_refused_and_stops_the_scheduler_at_start(raw, monkeypatch):
    with pytest.raises(ValueError, match=rest.CANCEL_NETTING_SETTING):
        rest.cancel_netting_mode({rest.CANCEL_NETTING_SETTING: raw})
    from realtime.migrations import EXPECTED_V2_DATABASE_NAME

    script = importlib.import_module("scripts.run_advanced_options_v3_scheduler")
    argv = ["--database", EXPECTED_V2_DATABASE_NAME, "--confirm-database-name", EXPECTED_V2_DATABASE_NAME,
            "--continuous", "--execute"]
    monkeypatch.setenv(rest.CANCEL_NETTING_SETTING, raw)
    with pytest.raises(ValueError, match=rest.CANCEL_NETTING_SETTING):
        script.parse_args(argv)
    for good in ("", "OFF", "RECORD", "ON"):
        monkeypatch.setenv(rest.CANCEL_NETTING_SETTING, good)
        assert script.parse_args(argv).continuous


def test_the_recorder_reads_the_switch_and_only_a_set_value_adds_to_the_start_line(monkeypatch):
    monkeypatch.delenv(rest.CANCEL_NETTING_SETTING, raising=False)
    lines = []
    emit = lambda event, document: lines.append((event, document))  # noqa: E731
    rest.RestTradesRecorder("RECORD", emit=emit).start()
    assert rest.RestTradesRecorder("RECORD").cancel_netting is rest.CancelNettingMode.OFF
    assert "cancel_netting" not in lines[-1][1]                       # OFF: the start line as before
    monkeypatch.setenv(rest.CANCEL_NETTING_SETTING, "on")
    recorder = rest.RestTradesRecorder("RECORD", emit=emit)
    recorder.start()
    assert recorder.cancel_netting is rest.CancelNettingMode.ON
    assert lines[-1][1]["cancel_netting"] == {
        "mode": "ON", "setting": rest.CANCEL_NETTING_SETTING, "version": rest.CANCEL_NETTING_VERSION,
        "policy": rest.CANCEL_NETTING_POLICY, "policy_sha256": rest.CANCEL_NETTING_POLICY_SHA256}
    assert rest.RestTradesRecorder("RECORD", cancel_netting="RECORD").cancel_netting is rest.CancelNettingMode.RECORD


# ---- treatments ------------------------------------------------------------------------------------------------------

def test_the_condition_treatments_are_unchanged():
    classify = _classifier()
    assert [classify((code,)) for code in (201, 203, 207)] == ["CANCELED"] * 3
    assert [classify((code,)) for code in (202, 204)] == ["EXCLUDED"] * 2
    assert [classify((code,)) for code in (248, 234, 235, 242, 209)] == ["INCLUDED"] * 5


def test_202_204_and_248_prints_keep_their_treatment_and_only_included_prints_are_candidates():
    """A cancel never reverses an EXCLUDED print (202 / 204), and an extended-hours 248 print is INCLUDED: it counts and
    a cancel of its key reverses it. Nothing else changes for those prints."""
    store = _Store()
    other = "O:QQQ261130P00605000"
    candidates = [_candidate(QQQ, "QQQ"), _candidate(other, "QQQ")]
    store.add([
        QQQ_LATE,                                                                    # 202: excluded
        _small(QQQ, _at(15, 49), 1, 1000, price="11.18", conditions=(204,)),          # 204: excluded
        _small(QQQ, _at(15, 49, 30), 2, 1000, price="11.18", conditions=(201,)),      # cancel of the 204's key
        _small(other, _at(15, 40), 3, 7, conditions=(248,)),                          # 248: included
        _small(other, _at(15, 46), 4, 9, conditions=(248,)),
        _small(other, _at(15, 47), 5, 9, conditions=(201,)),                          # cancels the 15:46 248 print
    ], 16)
    off, _summary, _revision = _build(store, candidates, 16, "OFF")
    on, summary, revision = _build(store, candidates, 16, "ON")
    assert revision == rest.FEATURE_REVISION_NETTED
    assert _windows(off[0]) == _windows(on[0]) == {"5m": 0, "10m": 0, "30m": 0}         # nothing of QQQ counts
    assert off[0]["detail"]["not_aggregated"] == on[0]["detail"]["not_aggregated"] == {
        "conflicts": 0, "corrections": 0, "not_included": 3}
    assert on[0]["detail"]["cancel_netting"]["unmatched"] == 1                         # the 204 is no candidate
    assert _windows(off[1]) == {"5m": 0, "10m": 9, "30m": 16} and _windows(on[1]) == {"5m": 0, "10m": 0, "30m": 7}
    assert (summary["cancels"], summary["matched"], summary["unmatched"], summary["reversed_volume"]) == (2, 1, 1, 9)


# ---- OFF is today's aggregation --------------------------------------------------------------------------------------

MAIN_AGGREGATE_SQL_SHA256 = "5f7bd398cd3bd168c8af4d42664498a7d670758dfd7eff62fbee9966f2109492"
MAIN_POLICY_SHA256 = "a877c1dda97273120dc7d44b11c5bb35596f3b84167bfb837eb0d7370eeed689"
MAIN_DETAIL_KEYS = [
    "feature_revision", "dte", "dte_group", "rank", "suitable", "unsuitable_reason", "retained_windows_left",
    "selector", "change", "fetch", "coverage", "window_unknown", "provisional_tail", "not_aggregated",
    "quote_age_seconds", "open_interest_source", "day_volume_source", "side", "multiplier",
]


def _qqq_batch_16(store):
    store.add([_small(QQQ, _at(15, 38), 1, 30), _small(QQQ, _at(15, 45), 2, 7, conditions=(248,)),
               _small(QQQ, _at(15, 47), 3, 14), QQQ_ORIGINAL, QQQ_CANCEL, QQQ_LATE], 16)
    return [_candidate(QQQ, "QQQ")]


def test_off_runs_exactly_todays_statement_and_builds_todays_rows():
    assert hashlib.sha256(rest.AGGREGATE_SQL.encode()).hexdigest() == MAIN_AGGREGATE_SQL_SHA256
    assert rest.POLICY_SHA256 == MAIN_POLICY_SHA256 and rest.FEATURE_REVISION == "contract-activity-v2"
    store = _Store()
    candidates = _qqq_batch_16(store)
    rows, summary, revision = _build(store, candidates, 16, "OFF")
    assert summary is None and revision == rest.FEATURE_REVISION
    (sql, params), = store.statements
    assert sql == rest.AGGREGATE_SQL and not any(key.startswith("r_") for key in params)
    # The rows the recorder built before RB3c: aggregate_cursor + activity_row with their defaults.
    fetch_to = FETCH_TO[16]
    window_end = fetch_to - timedelta(seconds=60)
    aggregates = rest.aggregate_cursor(store.cursor(), session_date=DAY, tickers=[QQQ], batch_sequence=16,
                                       fetch_to=fetch_to, window_end=window_end)
    before = rest.activity_row(
        candidates[0], batch_id=UUID(int=16), batch_sequence=16, session_date=DAY, fetch_to=fetch_to,
        window_end=window_end, coverage_state=rest.COVERAGE_COMPLETE,
        coverage=rest.Coverage(fetch_to - timedelta(hours=2), fetch_to, window_end), aggregate=aggregates[QQQ],
        result=None)
    assert rows == [before] and list(rows[0]["detail"]) == MAIN_DETAIL_KEYS
    assert json.dumps(rows[0], sort_keys=True, default=str) == json.dumps(before, sort_keys=True, default=str)


def test_record_reports_the_matching_and_leaves_the_rows_exactly_as_off():
    store = _Store()
    candidates = _qqq_batch_16(store)
    off, _none, _revision = _build(store, candidates, 16, "OFF")
    record, summary, revision = _build(store, candidates, 16, "RECORD")
    assert record == off and revision == rest.FEATURE_REVISION
    assert (summary["mode"], summary["applied"], summary["status"]) == ("RECORD", False, "OK")
    assert (summary["cancels"], summary["matched"], summary["reversed_volume"]) == (1, 1, 24000)
    assert store.statements[-1][0] == rest.AGGREGATE_SQL                     # the rows' statement is today's


# ---- the real cases --------------------------------------------------------------------------------------------------

def test_same_batch_cancel_qqq_nov25_removes_both_prints_and_recomputes_the_newest_trade():
    store = _Store()
    candidates = _qqq_batch_16(store)
    (off,), _none, _revision = _build(store, candidates, 16, "OFF")
    (on,), summary, revision = _build(store, candidates, 16, "ON")
    # Today: the busted 24,000 lot is in every window and is the newest trade.
    assert _windows(off) == {"5m": 24000, "10m": 24014, "30m": 24051}
    assert off["latest_trade_at"] == datetime(2026, 11, 25, 15, 51, 7, 614918, tzinfo=UTC)
    # Netted: the original and its cancel are gone; the newest SURVIVING eligible print is 15:47.
    assert _windows(on) == {"5m": 0, "10m": 14, "30m": 51}
    assert on["latest_trade_at"] == _at(15, 47)
    assert on["window_30m_premium"] == Decimal("33000") + Decimal("7700") + Decimal("15400")   # 30, 7, 14 at 11.00
    assert on["unclassified_premium"] == on["window_30m_premium"]
    assert revision == rest.FEATURE_REVISION_NETTED and on["detail"]["feature_revision"] == "contract-activity-v3"
    assert on["detail"]["cancel_netting"] == {
        "cancels": 1, "matched": 1, "ambiguous": 0, "duplicate": 0, "unmatched": 0, "unusable": 0, "reversed": 1,
        "reversed_volume": 24000, "reversed_premium": "26832000", "reversed_tail_volume": 0, "outside_window": 0}
    # The 202 late print stays excluded; the cancel row was never aggregated.
    assert on["detail"]["not_aggregated"] == {"conflicts": 0, "corrections": 0, "not_included": 2}
    (example,) = summary["examples"]
    assert example == {
        "contract": QQQ, "outcome": "MATCHED", "exchange": 300, "price": "11.18", "size": 24000,
        "cancel_at": "2026-11-25T15:53:30.011611+00:00", "cancel_sequence": 1124709908, "cancel_batch": 16,
        "candidates": 1, "original_at": "2026-11-25T15:51:07.614918+00:00", "original_sequence": 1095662022,
        "original_batch": 16, "original_place": "WINDOW"}
    assert (summary["first_seen"], summary["contracts"], summary["applied"]) == (1, 1, True)


def _nvda_store():
    store = _Store()
    store.add([_small(NVDA, _at(16, 40), 1, 50, price="13.00"), NVDA_ORIGINAL], 27)
    return store


def test_cross_batch_cancel_nvda_nov25_corrects_only_the_later_revision():
    candidates = [_candidate(NVDA, "NVDA")]
    store = _nvda_store()
    (row_27,), summary_27, _revision = _build(store, candidates, 27, "ON")
    (row_28,), _summary, _revision = _build(store, candidates, 28, "ON")
    assert _windows(row_27) == {"5m": 20000, "10m": 20000, "30m": 20050} and summary_27["cancels"] == 0
    assert "cancel_netting" not in row_27["detail"]
    assert _windows(row_28) == {"5m": 0, "10m": 20000, "30m": 20050}
    # Batch 29 fetches the cancel (16:56:34.316, after batch 28's fetch end 16:56:34) and a later print.
    store.add([NVDA_CANCEL, _small(NVDA, _at(16, 59), 2, 15, price="13.10")], 29)
    (off_29,), _none, _revision = _build(store, candidates, 29, "OFF")
    (row_29,), summary_29, _revision = _build(store, candidates, 29, "ON")
    assert _windows(off_29)["30m"] == 20065 and _windows(row_29) == {"5m": 15, "10m": 15, "30m": 65}
    assert row_29["detail"]["cancel_netting"]["reversed_volume"] == 20000
    (example,) = summary_29["examples"]
    assert (example["original_batch"], example["cancel_batch"], example["original_place"]) == (27, 29, "WINDOW")
    # The earlier batches' rows are not rewritten: rebuilt from their sequence after the cancel arrived, they are the
    # same rows (only executions first seen at or before the batch take part).
    assert _build(store, candidates, 27, "ON")[0] == [row_27]
    assert _build(store, candidates, 28, "ON")[0] == [row_28]
    # A window that pinned batches 27 and 28 reads the newest of them (28) on every assembly and replay; a later
    # window that pinned 27 to 29 reads the corrected revision.
    stored = {27: row_27, 28: row_28, 29: row_29}

    def pinned(ids):  # rt.option_contract_activity DISTINCT ON (contract) ORDER BY batch_sequence DESC
        return stored[max(ids)]

    assert pinned([27, 28]) is row_28 and pinned([27, 28, 29]) is row_29


def test_a_cancel_of_a_print_outside_the_trade_window_is_matched_and_changes_no_window():
    """AMZN 261127 C250 on Nov 25: the original (19:23:53, batch 58) is 41 minutes older than its cancel (20:05:07,
    batch 66), before batch 66's 30-minute window. The cancel is matched (not unmatched) and no window changes."""
    candidates = [_candidate(AMZN, "AMZN")]
    store = _Store()
    store.add([AMZN_ORIGINAL], 58)
    (row_58,), _summary, _revision = _build(store, candidates, 58, "ON")
    store.add([AMZN_CANCEL, _small(AMZN, _at(20, 1), 1, 40, price="1.40", exchange=323)], 66)
    (off,), _none, _revision = _build(store, candidates, 66, "OFF")
    (on,), summary, _revision = _build(store, candidates, 66, "ON")
    assert _windows(row_58)["5m"] == 500                                   # its own batch counted it, and keeps it
    assert _windows(on) == _windows(off) == {"5m": 0, "10m": 40, "30m": 40}
    assert on["latest_trade_at"] == off["latest_trade_at"] == _at(20, 1)
    assert (summary["matched"], summary["unmatched"], summary["reversed"], summary["outside_window"]) == (1, 0, 0, 1)
    assert summary["examples"][0]["original_place"] == "BEFORE_WINDOW"
    assert summary["examples"][0]["original_batch"] == 58


# ---- heuristic outcomes ----------------------------------------------------------------------------------------------

def test_a_duplicate_cancel_reverses_nothing_more_and_is_reported():
    original, first, second = _nt(100, 1, "ORIGINAL"), _nt(200, 2, "CANCEL"), _nt(300, 3, "CANCEL")
    matches = rest.match_cancels([second, original, first])
    assert [(match.cancel.sequence_number, match.outcome, match.original) for match in matches] == [
        (2, "MATCHED", original), (3, "DUPLICATE", None)]
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    store.add([_small(QQQ, _at(15, 40), 1, 30), QQQ_ORIGINAL, QQQ_CANCEL,
               _trade(QQQ, QQQ_CANCEL.sip_timestamp_ns + 5 * SECOND, 1124709999, price="11.18", size=24000,
                      conditions=(203,))], 16)
    (row,), summary, _revision = _build(store, candidates, 16, "ON")
    assert _windows(row)["30m"] == 30                                      # removed once
    assert (summary["cancels"], summary["matched"], summary["duplicate"], summary["reversed"]) == (2, 1, 1, 1)
    assert summary["examples"][0]["outcome"] == "DUPLICATE"                # the exceptions are listed first


def test_an_unmatched_cancel_reverses_nothing_and_a_later_print_is_no_candidate():
    later = _nt(400, 4, "ORIGINAL")
    (match,) = rest.match_cancels([_nt(200, 2, "CANCEL"), later])
    assert (match.outcome, match.original, match.candidates) == ("UNMATCHED", None, 0)
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    store.add([QQQ_CANCEL, _small(QQQ, _at(15, 54), 1, 24000, price="11.18")], 16)  # same key, but after the cancel
    (off,), _none, _revision = _build(store, candidates, 16, "OFF")
    (on,), summary, _revision = _build(store, candidates, 16, "ON")
    assert _windows(on) == _windows(off) == {"5m": 24000, "10m": 24000, "30m": 24000}
    assert (summary["unmatched"], summary["reversed"]) == (1, 0) and summary["examples"][0]["outcome"] == "UNMATCHED"


def test_two_identical_earlier_prints_reverse_the_latest_deterministically_and_report_ambiguity():
    first, second, cancel = _nt(100, 1, "ORIGINAL"), _nt(150, 2, "ORIGINAL"), _nt(200, 3, "CANCEL")
    expected = rest.match_cancels([first, second, cancel])
    assert [(match.outcome, match.original, match.candidates) for match in expected] == [("AMBIGUOUS", second, 2)]
    for seed in range(5):                                                 # the order of the rows never matters
        shuffled = [first, second, cancel]
        random.Random(seed).shuffle(shuffled)
        assert rest.match_cancels(shuffled) == expected
    # Two cancels after two prints: the first takes the latest (ambiguous), the second the one left (one candidate).
    later = _nt(250, 4, "CANCEL")
    assert [(match.outcome, match.original.sequence_number) for match in
            rest.match_cancels([first, second, cancel, later])] == [("AMBIGUOUS", 2), ("MATCHED", 1)]
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    early = _trade(QQQ, _ns_at(_at(15, 49)), 1095000000, price="11.18", size=24000, conditions=(235,))
    store.add([early, QQQ_ORIGINAL, QQQ_CANCEL], 16)
    (row,), summary, _revision = _build(store, candidates, 16, "ON")
    assert _windows(row) == {"5m": 0, "10m": 24000, "30m": 24000}           # one of the two is reversed
    assert row["latest_trade_at"] == _at(15, 49)                           # the latest one (15:51:07) was taken
    assert (summary["ambiguous"], summary["matched"], summary["reversed"]) == (1, 0, 1)
    assert summary["examples"][0]["candidates"] == 2


def test_a_cancel_with_conflicting_bodies_is_unusable_and_reverses_nothing():
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    store.add([QQQ_ORIGINAL, QQQ_CANCEL, replace(QQQ_CANCEL, conditions=(201, 233))], 16)   # one identity, two bodies
    (row,), summary, _revision = _build(store, candidates, 16, "ON")
    assert _windows(row)["5m"] == 24000 and row["detail"]["not_aggregated"]["conflicts"] == 1
    assert (summary["cancels"], summary["unusable"], summary["reversed"]) == (1, 1, 0)


def test_the_knowledge_boundary_a_late_original_matches_only_in_the_batch_that_knows_it():
    candidates = [_candidate(QQQ, "QQQ")]
    store = _Store()
    store.add([QQQ_CANCEL, _small(QQQ, _at(15, 40), 1, 30)], 16)
    (row_16,), summary_16, _revision = _build(store, candidates, 16, "ON")
    # The original (earlier in time than the cancel) is first seen one batch later.
    store.add([QQQ_ORIGINAL], 17)
    (row_17,), summary_17, _revision = _build(store, candidates, 17, "ON", fetch_to=FETCH_TO[16] + timedelta(minutes=5))
    assert summary_16["unmatched"] == 1 and summary_17["matched"] == 1
    assert _windows(row_17)["30m"] == 30 and row_17["latest_trade_at"] == _at(15, 40)
    assert _build(store, candidates, 16, "ON")[0] == [row_16]               # batch 16 rebuilt: unchanged


def test_a_cancel_in_the_provisional_tail_nets_as_soon_as_the_batch_knows_it():
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    fetch_to = _at(15, 54)                                  # window end 15:53:00; the cancel (15:53:30) is in the tail
    store.add([_small(QQQ, _at(15, 40), 1, 30), QQQ_ORIGINAL, QQQ_CANCEL,
               _small(QQQ, _at(15, 53, 10), 2, 5, price="11.20"),
               _small(QQQ, _at(15, 53, 20), 3, 5, price="11.20", conditions=(201,))], 16)
    (off,), _none, _revision = _build(store, candidates, 16, "OFF", fetch_to=fetch_to)
    (on,), summary, _revision = _build(store, candidates, 16, "ON", fetch_to=fetch_to)
    assert _windows(off)["5m"] == 24000 and _windows(on)["5m"] == 0
    assert off["detail"]["provisional_tail"]["volume"] == 5 and on["detail"]["provisional_tail"] is None
    assert (summary["reversed_volume"], summary["reversed_tail_volume"], summary["reversed"]) == (24000, 5, 2)


def test_the_example_list_is_capped_and_the_counts_are_not():
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ")]
    store.add([_small(QQQ, _at(15, 40, index), 100 + index, 1 + index, price="11.18", conditions=(201,))
               for index in range(12)], 16)
    (_row,), summary, _revision = _build(store, candidates, 16, "ON")
    assert summary["cancels"] == summary["unmatched"] == 12 and len(summary["examples"]) == rest.CANCEL_EXAMPLES == 10
    assert [item["cancel_sequence"] for item in summary["examples"]] == list(range(100, 110))


def test_a_failed_matching_leaves_the_rows_un_netted_and_says_why():
    for mode in ("ON", "RECORD"):
        store = _Store()
        candidates = _qqq_batch_16(store)
        off, _none, _revision = _build(store, candidates, 16, "OFF")
        store.fail_on, store.statements = rest.CANCEL_SCOPE_SQL, []
        rows, summary, revision = _build(store, candidates, 16, mode)
        assert rows == off and revision == rest.FEATURE_REVISION                  # un-netted, revision v2
        assert (summary["status"], summary["applied"]) == ("FAILED:RuntimeError", False)
        assert "statement timeout" in summary["error"] and summary["cancels"] == 0
        assert [sql for sql, _params in store.statements if "SAVEPOINT" in sql] == [
            "SAVEPOINT rest_cancel_netting", "ROLLBACK TO SAVEPOINT rest_cancel_netting",
            "RELEASE SAVEPOINT rest_cancel_netting"]
        assert store.statements[-1][0] == rest.AGGREGATE_SQL


def test_a_batch_without_any_cancel_runs_only_the_cheap_scope_query():
    store = _Store()
    candidates = [_candidate(QQQ, "QQQ"), _candidate(NVDA, "NVDA")]
    store.add([_small(QQQ, _at(15, 40), 1, 30)], 16)
    rows, summary, revision = _build(store, candidates, 16, "ON")
    assert [sql for sql, _params in store.statements] == [
        "SAVEPOINT rest_cancel_netting", rest.CANCEL_SCOPE_SQL, "RELEASE SAVEPOINT rest_cancel_netting",
        rest.AGGREGATE_SQL]
    assert summary["cancels"] == 0 and revision == rest.FEATURE_REVISION_NETTED
    # With a cancel, the session-wide netting query reads only the contracts that have one.
    store.add([QQQ_ORIGINAL, QQQ_CANCEL], 16)
    store.statements = []
    _build(store, candidates, 16, "ON")
    (params,) = [params for sql, params in store.statements if sql == rest.NETTING_SQL]
    assert params["cancel_tickers"] == [QQQ] and params["g_sizes"] == [24000]
    assert [sql for sql, _params in store.statements][-1] == rest.AGGREGATE_NETTED_SQL


def test_the_netted_statement_differs_from_todays_only_in_the_eligible_rule():
    before, _sep, after = rest.AGGREGATE_NETTED_SQL.partition("), netted AS (")
    assert rest.AGGREGATE_SQL.startswith(before)
    assert rest.AGGREGATE_SQL.endswith(after.split(" AS eligible,", 1)[1])
    assert "NOT EXISTS (SELECT 1 FROM netted" in rest.AGGREGATE_NETTED_SQL
    for name in ("r_tickers", "r_sips", "r_sequences", "r_exchanges"):
        assert f"%({name})s" in rest.AGGREGATE_NETTED_SQL and f"%({name})s" not in rest.AGGREGATE_SQL
    # Both cancel statements read only executions the batch knows.
    assert "first_batch_sequence<=%(sequence)s" in rest.CANCEL_SCOPE_SQL
    assert rest.NETTING_SQL.count("first_batch_sequence<=%(sequence)s") == 2


# ---- the recorder end to end (fake transport, in-memory store) -------------------------------------------------------

class _Provider:
    def __init__(self, store):
        self.store = store

    def transaction(self, _role, read_only=False, **_kwargs):
        @contextmanager
        def unit():
            yield SimpleNamespace(cursor=self.store.cursor())
        return unit()


def _tape_transport(tape):
    class _Transport:
        def __init__(self, *_args, **_kwargs):
            self.http_status = None

        def get(self, url, params):
            ticker = url.rsplit("/", 1)[1]
            start, end = int(params["timestamp.gte"]), int(params["timestamp.lt"])
            results = [{"sip_timestamp": trade.sip_timestamp_ns, "sequence_number": trade.sequence_number,
                        "price": float(trade.price), "size": trade.size, "conditions": list(trade.conditions),
                        "exchange": trade.exchange}
                       for trade in sorted(tape, key=lambda item: item.sip_timestamp_ns)
                       if trade.contract_ticker == ticker and start <= trade.sip_timestamp_ns < end]
            self.http_status = 200
            return SimpleNamespace(status_code=200, body=json.dumps({"results": results}).encode())
    return _Transport


def _run_passes(monkeypatch, mode):
    store = _Store()
    monkeypatch.setattr(rest, "reserve_coordinated_provider_request_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(rest, "finish_provider_request_cursor", lambda *_a, **_k: None)
    monkeypatch.setattr(rest, "insert_trades_cursor",
                        lambda _cursor, trades, *, batch_sequence, **_k: store.add(trades, batch_sequence))
    monkeypatch.setattr(rest, "insert_batch_cursor", lambda _cursor, values: store.batches.append(values))
    monkeypatch.setattr(rest, "insert_activity_cursor", lambda _cursor, rows: store.activity.extend(rows))
    lines = []
    recorder = rest.RestTradesRecorder("ON", emit=lambda event, document: lines.append((event, document)),
                                       fault=lambda **_k: None, classify=_classifier(), cancel_netting=mode)
    recorder._session, recorder._sequence = DAY, 26                     # the session's batches 1-26 are behind us
    tape = [_small(NVDA, _at(16, 40), 1, 50, price="13.00"), NVDA_ORIGINAL, NVDA_CANCEL,
            _small(NVDA, _at(16, 59), 2, 15, price="13.10")]
    candidates = [_candidate(NVDA, "NVDA")]
    for sequence in (27, 28, 29):
        begun = FETCH_TO[sequence] + timedelta(microseconds=300)
        outcome = recorder.run_window(
            _Provider(store), session_date=DAY, equity_cutoff=FETCH_TO[sequence] - timedelta(minutes=2),
            window_id=f"w{sequence}", candidates=candidates, clock=lambda begun=begun: begun, api_key="k",
            transport_factory=_tape_transport(tape), cohort_id=UUID(int=5), authorization_reference="AUTH",
            authorized_until=FETCH_TO[sequence] + timedelta(hours=1))
        assert outcome["status"] == "RECORDED" and outcome["batch_sequence"] == sequence, outcome
    rows = {row["batch_sequence"]: row for row in store.activity}
    return store, rows, [document for event, document in lines if event == rest.REST_TRADES_RECORD_EVENT]


def test_the_recorder_on_nets_the_nvda_cancel_in_batch_29_only(monkeypatch):
    store, rows, lines = _run_passes(monkeypatch, "ON")
    assert {trade["sip_timestamp_ns"]: trade["first_batch_sequence"] for trade in store.trades} == {
        _ns_at(_at(16, 40)): 27, NVDA_ORIGINAL.sip_timestamp_ns: 27, NVDA_CANCEL.sip_timestamp_ns: 29,
        _ns_at(_at(16, 59)): 29}
    assert [row["coverage_state"] for row in rows.values()] == [rest.COVERAGE_COMPLETE] * 3
    assert _windows(rows[27]) == {"5m": 20000, "10m": 20000, "30m": 20050}
    assert _windows(rows[28]) == {"5m": 0, "10m": 20000, "30m": 20050}
    assert _windows(rows[29]) == {"5m": 15, "10m": 15, "30m": 65}
    assert [batch["feature_revision"] for batch in store.batches] == [rest.FEATURE_REVISION_NETTED] * 3
    assert [line["cancel_netting"]["cancels"] for line in lines] == [0, 0, 1]
    netted = lines[-1]["cancel_netting"]
    assert (netted["matched"], netted["first_seen"], netted["reversed_volume"]) == (1, 1, 20000) and netted["applied"]
    assert store.batches[-1]["detail"]["cancel_netting"] == netted          # the batch detail keeps the same record
    assert rows[29]["detail"]["cancel_netting"]["reversed"] == 1 and "cancel_netting" not in rows[27]["detail"]


def test_the_recorder_off_writes_todays_rows_lines_and_batches(monkeypatch):
    store, rows, lines = _run_passes(monkeypatch, "OFF")
    assert _windows(rows[29]) == {"5m": 15, "10m": 15, "30m": 20065}
    assert all("cancel_netting" not in line for line in lines)
    assert all("cancel_netting" not in batch["detail"] for batch in store.batches)
    assert [batch["feature_revision"] for batch in store.batches] == [rest.FEATURE_REVISION] * 3
    assert all(list(row["detail"]) == MAIN_DETAIL_KEYS for row in rows.values())
    statements = [sql for sql, _params in store.statements]
    assert not any("rest_cancel_netting" in sql for sql in statements)
    assert rest.CANCEL_SCOPE_SQL not in statements and rest.AGGREGATE_NETTED_SQL not in statements
