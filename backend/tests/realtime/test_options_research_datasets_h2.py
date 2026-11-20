"""G106 H2 (W1-B, Nov 19 night): the Options research datasets builder on a fixture journal built by the test.

The side of every print is checked against the flow role's own engine (OptionFlowEngine fed the same frames through the
platform's raw reader, gaps decided by the real consumer's continuity check), so the builder can only pass by
reproducing the platform's classification. No database: the chain reads use a fake with the same interface (the SQL
runs on a disposable Postgres in test_options_research_datasets_h2_v2_db.py)."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import sqlite3
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

import realtime.options_research_datasets as h2
from realtime.contracts import MarketFeed, RawMessageEnvelope
from realtime.journal import RawJournalReader, RawJournalWriter, _connect, journal_files_sha256
from realtime.option_breadth_daily import BREADTH_COLUMNS
from realtime.option_flow.consumer import OptionFlowConsumer, SliceReport, _is_control, decode_frame
from realtime.option_flow.engine import DEFAULT_SHARD_COUNT, EngineConfig
from realtime.option_flow.quote_cache import QuoteCacheConfig
from realtime.options_research_datasets import (
    BuildRequest,
    DifferentBuildExists,
    FrameContinuity,
    InputNotReady,
    PartitionedWriter,
    build_session,
    manifest_path,
    read_dataset_rows,
    validate_against_flow_events,
)

from option_flow_support import CALL, CROSS, MULTI_LEG, NON_VOLUME, OTHER, PUT, REGULAR, T0, engine, policy, semantics

UTC = timezone.utc
SESSION = date(2026, 10, 12)
AFTER_CLOSE = datetime(2026, 10, 12, 21, 30, tzinfo=UTC)
GENERATION = UUID("66666666-7777-8888-9999-000000000000")
S1 = UUID("aaaaaaaa-0000-0000-0000-000000000001")
S2 = UUID("aaaaaaaa-0000-0000-0000-000000000002")
VERSION = "massive_market_event_v6"
INSTRUMENTS = {CALL: 11, PUT: 12, OTHER: 13}


def _q(symbol, t, seq, bid, ask, bs=10, asz=12):
    return {"ev": "Q", "sym": symbol, "bx": 301, "ax": 302, "bp": bid, "ap": ask, "bs": bs, "as": asz, "t": T0 + t,
            "q": seq}


def _t(symbol, t, seq, price, size, code=REGULAR, exchange=302):
    return {"ev": "T", "sym": symbol, "x": exchange, "p": price, "s": size, "c": [code], "t": T0 + t, "q": seq}


STATUS = {"ev": "status", "status": "success", "message": "subscribed"}

# (stream session, message number, messages). Expected side per print in the comments.
FRAMES = [
    (S1, 0, [_q(CALL, -100, 1, 4.9, 5.0), _q(PUT, -50, 1, 2.0, 2.1), STATUS]),
    (S1, 1, [_t(CALL, 0, 1, 5.0, 100)]),                       # at the ask, 100 ms -> HIGH, BOUGHT
    (S1, 2, [_t(CALL, 500, 2, 4.9, 10)]),                      # at the bid -> SOLD
    (S1, 3, [_t(PUT, 10, 2, 2.05, 5)]),                        # inside the spread (0.5) -> UNCLEAR
    (S1, 4, [_t(CALL, 2_000, 3, 5.0, 1)]),                     # 2.1 s -> MEDIUM, BOUGHT
    (S1, 5, [_t(CALL, 6_000, 4, 5.0, 1)]),                     # 6.1 s -> QUOTE_STALE
    (S1, 6, [_q(CALL, 7_000, 2, 5.0, 5.2), _t(CALL, 7_000, 5, 5.2, 3)]),  # same millisecond -> LOW
    (S1, 7, [_t(OTHER, 7_100, 1, 1.0, 2)]),                    # never quoted -> NO_QUOTE
    (S1, 8, [_t(CALL, 7_500, 6, 5.1, 4, MULTI_LEG)]),          # multi-leg -> EXCLUDED_COMPLEX (NBBO still kept)
    (S1, 9, [_t(CALL, 7_600, 7, 5.2, 4, CROSS)]),              # cross -> LOW
    (S1, 10, [_t(CALL, 7_700, 8, 5.2, 4, NON_VOLUME)]),        # not volume -> NOT_CLASSIFIED (the engine keeps none)
    (S1, 11, [_q(PUT, 8_000, 2, 2.2, 2.1), _t(PUT, 8_100, 3, 2.15, 1)]),  # crossed quote
    (S1, 12, [_q(CALL, 6_500, 3, 4.0, 4.1), _t(CALL, 6_600, 9, 4.1, 1)]),  # late quote stamped earlier: found
    (S1, 13, [STATUS]),                                        # control frame only: no gap
    (S1, 14, [_t(CALL, 61_000, 10, 5.1, 2)]),                  # next minute, newest quote 54 s old -> STALE
    (S1, 16, [_t(CALL, 62_000, 11, 5.1, 1)]),                  # message hole: cache cleared -> NO_QUOTE
    (S1, 17, [_q(PUT, 62_500, 3, 2.0, 2.1)]),
    (S2, 0, [_t(PUT, 63_000, 4, 2.1, 1)]),                     # new gateway session: cleared -> NO_QUOTE
    (S2, 1, [_q(PUT, 63_100, 4, 2.0, 2.1), _t(PUT, 63_200, 5, 2.1, 7)]),  # at the ask -> BOUGHT
]
PRINTS = sum(1 for _s, _n, messages in FRAMES for m in messages if m["ev"] == "T")


def _received(index: int) -> datetime:
    return datetime.fromtimestamp((T0 + 20 + index * 10) / 1000, tz=UTC)


def write_journal(path: Path, frames=FRAMES, generation=GENERATION) -> None:
    """The live journal schema (RawJournalWriter) with raw frames and normalized events as the normalizer writes them."""
    with RawJournalWriter(path, generation=generation) as writer:
        writer.append_batch([
            RawMessageEnvelope(stream_session_id=session, message_number=number, feed=MarketFeed.OPTIONS,
                               received_at=_received(index), received_monotonic_ns=index,
                               payload=json.dumps(messages, separators=(",", ":")).encode())
            for index, (session, number, messages) in enumerate(frames)])
    connection = sqlite3.connect(path)
    offsets = [row[0] for row in connection.execute("SELECT raw_offset FROM raw_messages ORDER BY raw_offset")]
    rows = []
    for raw_offset, (_session, _number, messages) in zip(offsets, frames):
        for index, message in enumerate(messages):
            if message["ev"] not in ("T", "Q"):
                continue
            symbol = message["sym"]
            at = datetime.fromtimestamp(message["t"] / 1000, tz=UTC).isoformat().replace("+00:00", "Z")
            trade = message["ev"] == "T"
            rows.append((
                raw_offset, index, VERSION, INSTRUMENTS[symbol], symbol, symbol[2:5], "OPTION", 0, message["ev"],
                SESSION.isoformat(), message["q"], message["t"], "ms", at,
                str(message["p"]) if trade else None, str(message["s"]) if trade else None,
                None if trade else str(message["bp"]), None if trade else str(message["ap"]),
                None if trade else message["bs"], None if trade else message["as"],
                message["x"] if trade else None, json.dumps(message["c"] if trade else []),
                "UNCLASSIFIED" if trade else "GOOD", '["CONDITION_POLICY_PENDING"]' if trade else "[]", "{}",
                "0" * 64, at))
    connection.executemany(
        "INSERT INTO normalized_events (raw_offset,event_index,normalizer_version,instrument_id,provider_symbol,"
        "underlying,asset_class,shard_id,event_kind,source_session,source_sequence,source_timestamp,"
        "source_timestamp_unit,event_at,price_text,size_text,bid_text,ask_text,bid_size,ask_size,exchange,"
        "conditions_json,quality,reason_codes_json,details_json,payload_sha256,committed_at) VALUES "
        "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    maximum = connection.execute("SELECT MAX(event_offset) FROM normalized_events").fetchone()[0]
    connection.execute("INSERT INTO decoder_progress VALUES (?,?,?,?,?)",
                       (VERSION, str(generation), offsets[-1], maximum, "2026-10-12T21:00:00Z"))
    connection.commit()
    connection.close()


def engine_events(path: Path):
    """The flow role on the same journal: raw frames from the platform's reader, gaps by the real consumer's continuity
    check, every message into OptionFlowEngine (prints kept from $0.01)."""
    flow = engine(policy=policy(minimum_print_notional=Decimal("0.01")))
    consumer = object.__new__(OptionFlowConsumer)
    consumer._engine, consumer._markers, consumer._gaps_seen = flow, {}, 0
    consumer._session_id = consumer._next_message_number = consumer._last_event_ms = None
    consumer._fed_offset = 0
    events = []
    for record in RawJournalReader(path).read_after(0, limit=1000):
        messages = decode_frame(record.payload)
        market = [item for item in messages if not _is_control(item)]
        consumer._check_continuity(record, consumer._first_time(market), SliceReport())
        for message in market:
            flow.submit(message, record.raw_offset)
            times = message.get("t")
            consumer._last_event_ms = times if consumer._last_event_ms is None else max(consumer._last_event_ms, times)
        events.extend(flow.process().events)
        # As OptionFlowConsumer._process_batch after each record.
        consumer._session_id = record.stream_session_id
        consumer._next_message_number = record.message_number + 1
        consumer._fed_offset = record.raw_offset
    events.extend(flow.flush(final=True).events)
    return events


class FakeDb:
    def __init__(self, *, captures=(), current=(), daily=(), journals=(), flow=()):
        self._captures, self._current, self._daily = list(captures), list(current), list(daily)
        self._journals, self._flow = list(journals), list(flow)
        self.transactions_ended = 0

    def read_only_facts(self):
        return {"default_transaction_read_only": "on", "transaction_read_only": "on", "role": "fake"}

    def end_transaction(self):
        self.transactions_ended += 1

    def options_journals(self, session_date):
        return list(self._journals)

    def captures(self, session_date):
        return [row for row in self._captures if row["session_date"] == session_date]

    def current_rows(self, session_date, underlying, observed_at):
        return sorted((row for row in self._current if row["session_date"] == session_date
                       and row["underlying"] == underlying and row["observed_at"] == observed_at),
                      key=lambda row: row["contract_ticker"])

    def daily_rows(self, session_date):
        return iter(sorted((row for row in self._daily if row["session_date"] == session_date),
                           key=lambda row: (row["underlying"], row["contract_ticker"])))

    def flow_events(self, session_date, generations):
        return list(self._flow)


def _chain_row(underlying, kind, strike, observed, *, bid="1.00", ask="1.10", volume=5):
    expiry = date(2026, 10, 19)
    ticker = f"O:{underlying}{expiry:%y%m%d}{'C' if kind == 'call' else 'P'}{int(strike * 1000):08d}"
    return {
        "session_date": SESSION, "contract_ticker": ticker, "underlying": underlying, "contract_type": kind,
        "expiration_date": expiry, "strike_price": Decimal(f"{strike}.00000000"), "day_volume": volume,
        "open_interest": None if strike == 700 else 100, "last_trade_price": Decimal("1.05000000"),
        "last_trade_at": observed - timedelta(minutes=1), "bid": Decimal(bid), "ask": Decimal(ask),
        "quote_at": observed - timedelta(seconds=5), "implied_volatility": 0.2, "delta": 0.5, "gamma": 0.01,
        "theta": -0.1, "vega": 0.2, "underlying_price": Decimal("650.10000000"), "local_iv": 0.21,
        "local_delta": 0.49, "local_gamma": 0.011, "local_theta_per_day": -0.09, "local_vega_per_vol_point": 0.19,
        "local_rho_per_rate_point": 0.01, "spot": Decimal("650.05000000"), "risk_free_rate": 0.041,
        "dividend_yield": 0.0, "valuation_basis": "EXACT_EXPIRY", "greeks_reason": None,
        "equity_cutoff": observed.replace(second=0, microsecond=0) - timedelta(minutes=3), "observed_at": observed,
    }


def _csv_value(value):
    if value is None:
        return ""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def write_copy(directory: Path, hhmm: str, underlying: str, rows) -> Path:
    """A chain copy exactly as the QR4 side process writes it (rest_enrich_record.dump_chain)."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(BREADTH_COLUMNS)
    for row in rows:
        writer.writerow([_csv_value(row.get(column)) for column in BREADTH_COLUMNS])
    path = directory / hhmm / f"{underlying}.csv.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(buffer.getvalue().encode("utf-8"), compresslevel=6, mtime=0))
    return path


OBS_1 = datetime(2026, 10, 12, 14, 38, 30, 123456, tzinfo=UTC)
OBS_2 = datetime(2026, 10, 12, 14, 43, 31, 654321, tzinfo=UTC)


def _capture(capture_id, underlying, observed, contracts, state="COMPLETE"):
    return {"capture_id": capture_id, "session_date": SESSION, "underlying": underlying,
            "equity_cutoff": observed.replace(second=0, microsecond=0) - timedelta(minutes=3),
            "started_at": observed - timedelta(seconds=20), "observed_at": observed, "state": state, "pages": 1,
            "contracts": contracts, "skipped_rows": 0, "response_bytes": 1000, "reason": None}


@pytest.fixture
def chain_world(tmp_path):
    spy_1 = [_chain_row("SPY", "call", 650, OBS_1), _chain_row("SPY", "put", 600, OBS_1)]
    spy_2 = [_chain_row("SPY", "call", 650, OBS_2, bid="1.20", ask="1.30"), _chain_row("SPY", "put", 600, OBS_2),
             _chain_row("SPY", "call", 700, OBS_2)]
    qqq_1 = [_chain_row("QQQ", "call", 500, OBS_1)]
    copies = tmp_path / "chains"
    write_copy(copies, "1435", "SPY", spy_1)
    write_copy(copies, "1435", "QQQ", qqq_1)
    write_copy(copies, "1500", "IWM", [_chain_row("IWM", "call", 200, OBS_1)])  # no capture: an orphan copy
    captures = [_capture("c1", "SPY", OBS_1, 2), _capture("c2", "SPY", OBS_2, 3), _capture("c3", "QQQ", OBS_1, 1),
                _capture("c4", "QQQ", OBS_2, 0, state="FAILED")]
    # The current table: SPY's last capture (no copy) and QQQ's final capture (also copied).
    current = spy_2 + qqq_1
    daily = [{**row, "final_capture": True, "snapshot_at": OBS_2 + timedelta(hours=7),
              "snapshot_source": "CURRENT_TABLE", "source_reference": "rt.option_breadth_current"}
             for row in spy_2 + qqq_1]
    journal = tmp_path / "journal" / "options.sqlite"
    journal.parent.mkdir()
    write_journal(journal)
    return SimpleNamespace(copies=copies, captures=captures, current=current, daily=daily, journal=journal,
                           tmp=tmp_path)


def _request(world, root, **changes):
    values = dict(session_date=SESSION, output_root=root, journals=(world.journal,),
                  expected_generations=(str(GENERATION),), chain_copies=world.copies, fmt="parquet")
    values.update(changes)
    return BuildRequest(**values)


def _db(world, **changes):
    values = dict(captures=world.captures, current=world.current, daily=world.daily)
    values.update(changes)
    return FakeDb(**values)


def _trades(root, manifest, columns=("contract_ticker", "source_sequence", "side_class", "side_confidence",
                                     "aggressor_side", "nbbo_bid", "nbbo_ask", "spread_position",
                                     "nbbo_unavailable_reason", "treatment", "raw_offset")):
    return {(row["contract_ticker"], row["source_sequence"]): row
            for row in read_dataset_rows(root, manifest, "trades", columns)}


# --- pinned to the platform ------------------------------------------------------------------------------------------

def test_constants_follow_the_flow_engine():
    fields = EngineConfig.__dataclass_fields__
    assert fields["multiplier"].default == h2.MULTIPLIER
    assert DEFAULT_SHARD_COUNT == h2.FLOW_SHARD_COUNT
    assert fields["quote_cache"].default == QuoteCacheConfig()
    assert fields["aggression"].default == h2.AggressionPolicy()
    assert h2.parse_contract("O:SPY261120C00395000") == ("SPY", date(2026, 11, 20), "call", 395.0)
    assert h2.parse_contract("O:BRKB261120P00002500")[1:] == (date(2026, 11, 20), "put", 2.5)
    assert h2.parse_contract("SPY") == (None, None, None, None)


def test_per_print_aggressor_is_the_o1_counting_rule():
    assert h2.per_print_aggressor("AT_OR_ABOVE_ASK", "HIGH") == "BOUGHT"
    assert h2.per_print_aggressor("AT_OR_ABOVE_ASK", "MEDIUM") == "BOUGHT"
    assert h2.per_print_aggressor("AT_OR_BELOW_BID", "MEDIUM") == "SOLD"
    assert h2.per_print_aggressor("AT_OR_ABOVE_ASK", "LOW") == "UNCLEAR"
    assert h2.per_print_aggressor("INSIDE_SPREAD", "HIGH") == "UNCLEAR"
    assert h2.per_print_aggressor("QUOTE_STALE", "NONE") == "UNCLEAR"


def test_every_dataset_column_is_typed_once():
    for name, columns in h2.DATASET_COLUMNS.items():
        names = [column for column, _kind in columns]
        assert len(names) == len(set(names)), name
        assert names[:2] == ["session_date", "underlying"] or names[0] == "session_date"
    assert tuple(name for name, _ in h2.BREADTH_TYPED_COLUMNS) == BREADTH_COLUMNS


def test_frame_continuity_matches_the_flow_consumer():
    cases = [(1, S1, 0), (2, S1, 1), (4, S1, 2), (5, S1, 4), (6, S2, 0), (7, S2, 1), (8, S2, 1)]
    consumer = object.__new__(OptionFlowConsumer)
    markers = []
    consumer._engine = SimpleNamespace(submit_gap=markers.append)
    consumer._markers, consumer._gaps_seen = {}, 0
    consumer._session_id = consumer._next_message_number = consumer._last_event_ms = None
    consumer._fed_offset = 0
    ours = FrameContinuity()
    for offset, session, number in cases:
        record = SimpleNamespace(raw_offset=offset, stream_session_id=session, message_number=number,
                                 received_at=None)
        before = len(markers)
        regressed = False
        try:
            consumer._check_continuity(record, T0, SliceReport())
        except Exception as error:  # the consumer stops on a regression; the builder counts it as a gap
            regressed = "REGRESSED" in str(error)
        theirs = [marker.reason for marker in markers[before:]]
        reason = ours.observe(offset, str(session), number)
        if regressed:
            assert reason == h2.GAP_MESSAGE_REGRESSED
        else:
            assert (reason is None) == (not theirs) and (reason is None or reason == theirs[0]), (offset, theirs)
        consumer._session_id, consumer._next_message_number, consumer._fed_offset = session, number + 1, offset
    assert [marker.reason for marker in markers] == [
        "SOURCE_OFFSET_HOLE", "SOURCE_MESSAGE_HOLE", "GATEWAY_SESSION_CHANGED"]


def test_every_print_is_classified_as_the_flow_engine_classifies_it(tmp_path, chain_world):
    root = tmp_path / "out"
    result = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    assert result.status == "BUILT"
    rows = _trades(root, result.manifest)
    assert len(rows) == PRINTS
    events = engine_events(chain_world.journal)
    assert len(events) == PRINTS - 1  # the non-volume print is never an engine event
    for event in events:
        row = rows[(event.contract_ticker, event.source_seq)]
        assert (row["side_class"], row["side_confidence"]) == (event.side_class, event.side_confidence), event
        if event.quote_bid is None:
            assert event.side_class in ("NO_QUOTE", "EXCLUDED_COMPLEX", "NOT_CLASSIFIED")
        else:
            assert (Decimal(repr(row["nbbo_bid"])), Decimal(repr(row["nbbo_ask"]))) == (event.quote_bid,
                                                                                          event.quote_ask)
        assert (row["spread_position"] is None) == (event.spread_position is None)
        if event.spread_position is not None:
            assert Decimal(repr(row["spread_position"])) == event.spread_position
        assert row["raw_offset"] == event.source_offset
    side = {key[1] if key[0] == CALL else (key[0][-9:], key[1]): (row["side_class"], row["side_confidence"],
                                                                     row["aggressor_side"])
            for key, row in rows.items()}
    assert side[1] == ("AT_OR_ABOVE_ASK", "HIGH", "BOUGHT")
    assert side[2] == ("AT_OR_BELOW_BID", "HIGH", "SOLD")
    assert side[3] == ("AT_OR_ABOVE_ASK", "MEDIUM", "BOUGHT")
    assert side[4] == ("QUOTE_STALE", "NONE", "UNCLEAR")
    assert side[5] == ("AT_OR_ABOVE_ASK", "LOW", "UNCLEAR")
    assert side[6] == ("EXCLUDED_COMPLEX", "NONE", "UNCLEAR")
    assert side[7] == ("AT_OR_ABOVE_ASK", "LOW", "UNCLEAR")
    assert side[8] == ("NOT_CLASSIFIED", "NONE", "UNCLEAR")
    assert side[9] == ("AT_OR_ABOVE_ASK", "HIGH", "BOUGHT")       # the late quote stamped before the print
    assert side[10] == ("QUOTE_STALE", "NONE", "UNCLEAR")
    assert side[11] == ("NO_QUOTE", "NONE", "UNCLEAR")            # the message hole cleared the cache
    put = {key[1]: row for key, row in rows.items() if key[0] == PUT}
    assert (put[2]["side_class"], put[2]["spread_position"]) == ("INSIDE_SPREAD", 0.5)
    assert put[3]["side_class"] == "QUOTE_CROSSED_OR_LOCKED"
    assert put[4]["side_class"] == "NO_QUOTE" and put[4]["nbbo_unavailable_reason"] == "NO_QUOTE_CACHED"
    assert put[5]["aggressor_side"] == "BOUGHT"
    multi_leg = rows[(CALL, 6)]
    assert (multi_leg["nbbo_bid"], multi_leg["nbbo_ask"]) == (5.0, 5.2)  # the NBBO is kept for every print
    assert rows[(OTHER, 1)]["side_class"] == "NO_QUOTE"
    stats = result.manifest["datasets"]["trades"]["stats"]
    assert stats["gaps"] == {"GATEWAY_SESSION_CHANGED": 1, "SOURCE_MESSAGE_HOLE": 1}
    assert stats["counts"]["frames_without_events"] == 1
    assert stats["aggressor_side"]["BOUGHT"] == 4  # CALL 1, 3, 9 and PUT 5


def test_minute_bars(tmp_path, chain_world):
    root = tmp_path / "out"
    result = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    bars = {(row["contract_ticker"], int(row["minute"].timestamp() * 1000)): row
            for row in read_dataset_rows(root, result.manifest, "nbbo_1m",
                                         [name for name, _ in h2.NBBO_1M_COLUMNS])}
    minute = T0 // 60_000 * 60_000
    call = bars[(CALL, minute)]
    # Quotes stamped in the minute: 7000 (5.0/5.2) and the late 6500 (4.0/4.1); open/close by time, not arrival.
    assert (call["quote_count"], call["bid_open"], call["ask_open"], call["bid_close"], call["ask_close"]) == (
        2, 4.0, 4.1, 5.0, 5.2)
    assert (call["bid_high"], call["bid_low"], call["mid_open"], call["mid_close"]) == (5.0, 4.0, 4.05, 5.1)
    assert (call["spread_min"], call["spread_max"]) == pytest.approx((0.1, 0.2))
    # Prints in the minute: volume-eligible 100+10+1+1+3+4 (multi-leg)+4 (cross)+1 = 124; the non-volume print not.
    assert (call["print_count"], call["excluded_print_count"], call["volume"]) == (8, 1, 124)
    assert (call["bought_volume"], call["sold_volume"]) == (100 + 1 + 1, 10)
    assert call["vwap"] == pytest.approx(call["premium"] / (call["volume"] * 100))
    before = bars[(CALL, minute - 60_000)]
    assert (before["quote_count"], before["print_count"], before["bid_close"]) == (1, 0, 4.9)
    put = bars[(PUT, minute)]
    assert (put["quote_count"], put["crossed_or_locked_count"], put["mid_high"]) == (1, 1, None)  # crossed only
    later = bars[(PUT, minute + 60_000)]
    assert (later["quote_count"], later["mid_high"], later["bought_volume"]) == (2, pytest.approx(2.05), 7)
    other = bars[(OTHER, minute)]
    assert (other["quote_count"], other["bid_open"], other["print_count"]) == (0, None, 1)
    assert result.manifest["datasets"]["nbbo_1m"]["stats"]["contracts"] == 2


def test_chain_snapshots_and_daily_close(tmp_path, chain_world):
    root = tmp_path / "out"
    result = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    snapshots = result.manifest["datasets"]["chain_snapshots"]
    stats = snapshots["stats"]
    assert snapshots["rows"] == 2 + 3 + 1
    assert stats["coverage"] == {"CAPTURE_FAILED": 1, "COMPLETE": 3}
    assert stats["captures_by_source"] == {"CHAIN_COPY": 2, "CURRENT_TABLE": 1}
    assert stats["final_capture_copy_vs_current_table"] == {"captures": 1, "rows_equal": 1}
    assert stats["copies"]["orphans"] == 1 and stats["copies"]["used"] == 2
    rows = list(read_dataset_rows(root, result.manifest, "chain_snapshots",
                                  ["contract_ticker", "capture_id", "snapshot_source", "bid", "open_interest",
                                   "observed_at", "strike_price", "source_reference", "capture_contracts",
                                   "capture_rows", "delta"]))
    assert all(row["capture_rows"] == row["capture_contracts"] for row in rows) and rows[0]["delta"] == 0.5
    by_capture = {}
    for row in rows:
        by_capture.setdefault(row["capture_id"], []).append(row)
    assert sorted(by_capture) == ["c1", "c2", "c3"]
    assert {row["snapshot_source"] for row in by_capture["c1"]} == {"CHAIN_COPY"}
    assert by_capture["c1"][0]["source_reference"].startswith("1435/SPY.csv.gz sha256:")
    assert [row["bid"] for row in by_capture["c2"]] == [1.2, 1.0, 1.0]  # C650, C700, P600
    assert by_capture["c2"][0]["observed_at"] == OBS_2 and by_capture["c2"][1]["open_interest"] is None
    daily = result.manifest["datasets"]["chain_daily"]
    assert (daily["rows"], daily["stats"]["final_capture"]) == (4, {"true": 4, "false": 0})


def test_layout_reads_as_a_hive_dataset_and_the_manifest_hashes_every_file(tmp_path, chain_world):
    import pyarrow as pa
    import pyarrow.dataset as ds

    root = tmp_path / "out"
    result = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    manifest = json.loads(manifest_path(root, SESSION).read_text(encoding="utf-8"))
    assert manifest["build_identity"] == result.manifest["build_identity"] and manifest["format"] == "parquet"
    for name, item in manifest["datasets"].items():
        for entry in item["files"]:
            path = root / entry["path"]
            assert entry["path"].startswith(f"{name}/session_date=2026-10-12/underlying={entry['underlying']}/")
            assert hashlib.sha256(path.read_bytes()).hexdigest() == entry["sha256"]
            assert path.stat().st_size == entry["bytes"]
    partitioning = ds.partitioning(pa.schema([("session_date", pa.date32()), ("underlying", pa.string())]),
                                   flavor="hive")
    table = ds.dataset(root / "trades", format="parquet", partitioning=partitioning).to_table()
    assert table.num_rows == PRINTS
    assert table.schema.field("event_time").type == pa.timestamp("ms", tz="UTC")
    assert set(table.column("underlying").to_pylist()) == {"SPY", "QQQ"}
    assert not (root / h2.STAGING_DIR).exists()
    import pyarrow.parquet as pq

    snapshot = pq.ParquetFile(root / manifest["datasets"]["chain_snapshots"]["files"][0]["path"]).metadata
    encodings = {snapshot.schema.column(i).name: snapshot.row_group(0).column(i).encodings
                 for i in range(snapshot.num_columns)}
    assert "BYTE_STREAM_SPLIT" in encodings["delta"] and "BYTE_STREAM_SPLIT" not in encodings["bid"]


def test_rebuild_is_idempotent_and_a_different_build_is_refused(tmp_path, chain_world):
    root = tmp_path / "out"
    first = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    files = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    again = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    assert again.status == "ALREADY_BUILT"
    assert again.manifest["build_identity"] == first.manifest["build_identity"]
    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == files
    changed = [dict(row) for row in chain_world.daily]
    changed[0]["bid"] = Decimal("9.99")
    with pytest.raises(DifferentBuildExists):
        build_session(_request(chain_world, root), db=_db(chain_world, daily=changed), semantics=semantics(),
                      now=AFTER_CLOSE)
    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == files
    staging = root / h2.STAGING_DIR
    assert not staging.exists() or not any(staging.iterdir())


def test_an_interrupted_publish_is_completed_only_by_the_same_build(tmp_path, chain_world):
    import shutil

    root = tmp_path / "out"
    first = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    manifest_path(root, SESSION).unlink()
    shutil.rmtree(root / "chain_daily")
    again = build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    assert again.status == "BUILT" and again.manifest["build_identity"] == first.manifest["build_identity"]
    manifest_path(root, SESSION).unlink()
    tampered = next((root / "trades").rglob("*.parquet"))
    tampered.write_bytes(tampered.read_bytes() + b"x")
    with pytest.raises(DifferentBuildExists):
        build_session(_request(chain_world, root), db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)


def test_jsonl_carries_the_same_rows(tmp_path, chain_world):
    parquet_root, jsonl_root = tmp_path / "parquet", tmp_path / "jsonl"
    parquet = build_session(_request(chain_world, parquet_root), db=_db(chain_world), semantics=semantics(),
                            now=AFTER_CLOSE)
    jsonl = build_session(_request(chain_world, jsonl_root, fmt="jsonl"), db=_db(chain_world), semantics=semantics(),
                          now=AFTER_CLOSE)
    assert jsonl.manifest["format"] == "jsonl.gz"
    for name in h2.DATASETS:
        assert jsonl.manifest["datasets"][name]["rows"] == parquet.manifest["datasets"][name]["rows"]
        columns = [column for column, _ in h2.DATASET_COLUMNS[name]]
        kinds = dict(h2.DATASET_COLUMNS[name])
        left = list(read_dataset_rows(parquet_root, parquet.manifest, name, columns))
        right = list(read_dataset_rows(jsonl_root, jsonl.manifest, name, columns))
        for a, b in zip(left, right):
            for column in columns:
                value = a[column]
                if value is not None and kinds[column] in ("ts_ms", "ts_us"):
                    value = value.isoformat(timespec="milliseconds" if kinds[column] == "ts_ms"
                                            else "microseconds").replace("+00:00", "Z")
                elif value is not None and kinds[column] == "date":
                    value = value.isoformat()
                assert value == b[column], (name, column)
    path = jsonl_root / jsonl.manifest["datasets"]["trades"]["files"][0]["path"]
    assert gzip.open(path).read().count(b"\n") == jsonl.manifest["datasets"]["trades"]["files"][0]["rows"]
    assert path.read_bytes()[4:8] == b"\x00\x00\x00\x00"  # gzip mtime 0: the same rows give the same bytes


def test_the_journal_is_only_read(tmp_path, chain_world):
    before = journal_files_sha256(chain_world.journal)
    build_session(_request(chain_world, tmp_path / "out"), db=_db(chain_world), semantics=semantics(),
                  now=AFTER_CLOSE)
    assert journal_files_sha256(chain_world.journal) == before
    connection = _connect(chain_world.journal, timeout_seconds=1, read_only=True)
    try:
        assert connection.execute("PRAGMA query_only").fetchone()[0] == 1
        with pytest.raises(sqlite3.OperationalError):
            connection.execute("DELETE FROM normalized_events")
    finally:
        connection.close()


def test_not_ready_cases(tmp_path, chain_world):
    with pytest.raises(InputNotReady, match="still open"):
        build_session(_request(chain_world, tmp_path / "a"), db=_db(chain_world), semantics=semantics(),
                      now=datetime(2026, 10, 12, 20, 10, tzinfo=UTC))  # close 20:00 UTC (EDT) + 20 min
    with pytest.raises(InputNotReady, match="option_breadth_daily"):
        build_session(_request(chain_world, tmp_path / "b"), db=_db(chain_world, daily=()), semantics=semantics(),
                      now=AFTER_CLOSE)
    assert not manifest_path(tmp_path / "b", SESSION).exists()
    empty = build_session(_request(chain_world, tmp_path / "c", require_daily=False), db=_db(chain_world, daily=()),
                          semantics=semantics(), now=AFTER_CLOSE)
    assert empty.manifest["datasets"]["chain_daily"]["status"] == "EMPTY"
    with pytest.raises(InputNotReady, match="no Options stream session"):
        build_session(_request(chain_world, tmp_path / "d", journals=(), expected_generations=()),
                      db=_db(chain_world), semantics=semantics(), now=AFTER_CLOSE)
    with pytest.raises(h2.ResearchBuildError, match="generation"):
        build_session(_request(chain_world, tmp_path / "e", expected_generations=("other",)), db=_db(chain_world),
                      semantics=semantics(), now=AFTER_CLOSE)


def test_journals_are_found_from_the_stream_sessions(tmp_path, chain_world):
    journal_root = tmp_path / "acq"
    target = journal_root / str(GENERATION) / "options.sqlite"
    target.parent.mkdir(parents=True)
    write_journal(target)
    db = _db(chain_world, journals=[{"session_id": "s", "journal_generation": str(GENERATION),
                                     "started_at": datetime(2026, 10, 12, 14, 0, tzinfo=UTC)}])
    result = build_session(_request(chain_world, tmp_path / "out", journals=(), expected_generations=(),
                                    journal_root=journal_root), db=db, semantics=semantics(), now=AFTER_CLOSE)
    assert result.manifest["inputs"]["journals"][0]["journal_generation"] == str(GENERATION)
    assert result.manifest["datasets"]["trades"]["rows"] == PRINTS and db.transactions_ended == 1


def test_journal_only_build_without_a_database(tmp_path, chain_world):
    result = build_session(_request(chain_world, tmp_path / "out"), db=None, semantics=semantics(), now=AFTER_CLOSE)
    datasets = result.manifest["datasets"]
    assert datasets["chain_snapshots"]["status"] == datasets["chain_daily"]["status"] == "SKIPPED_NO_DATABASE"
    assert datasets["trades"]["rows"] == PRINTS


def test_validation_against_stored_flow_prints(tmp_path, chain_world):
    events = engine_events(chain_world.journal)
    flow = [{"contract_ticker": e.contract_ticker, "source_seq": e.source_seq, "source_offset": e.source_offset,
             "side_class": e.side_class, "side_confidence": e.side_confidence, "quote_bid": e.quote_bid,
             "quote_ask": e.quote_ask, "spread_position": e.spread_position, "journal_generation": str(GENERATION)}
            for e in events]
    root = tmp_path / "out"
    db = _db(chain_world, flow=flow)
    result = build_session(_request(chain_world, root), db=db, semantics=semantics(), now=AFTER_CLOSE)
    report = validate_against_flow_events(root, result.manifest, db)
    assert report["counts"]["rows_equal"] == len(events) == report["counts"]["matched"]
    assert report["counts"]["stored_prints_missing_from_build"] == 0
    flow[0] = {**flow[0], "side_class": "AT_OR_BELOW_BID"}
    report = validate_against_flow_events(root, result.manifest, _db(chain_world, flow=flow))
    assert report["counts"]["mismatch_side_class"] == 1 and report["examples"][0]["problems"] == ["side_class"]


def test_partitioned_writer_bounds_its_buffers(tmp_path):
    writer = PartitionedWriter(tmp_path, "trades", SESSION, "jsonl.gz", flush_rows=4, max_buffered_rows=6)
    template = tuple(None for _ in h2.TRADE_COLUMNS)
    for index in range(50):
        writer.add(("SPY", "QQQ", "IWM")[index % 3], template)
        assert writer._buffered <= 6
    files = writer.close()
    assert sum(item["rows"] for item in files) == 50 and [item["underlying"] for item in files] == ["IWM", "QQQ", "SPY"]
    with pytest.raises(h2.ResearchBuildError):
        PartitionedWriter(tmp_path, "trades", SESSION, "jsonl.gz").add("../x", template)


def test_cli_arguments():
    import scripts.build_options_research_datasets as cli

    with pytest.raises(SystemExit):
        cli.parse_args(["--session", "2026-11-19", "--output-root", "/tmp/x", "--no-db"])
    args = cli.parse_args(["--session", "2026-11-19", "--output-root", "/tmp/x", "--chain-copies", "/c"])
    assert (args.session, args.role, args.format, args.dsn_file) == (
        date(2026, 11, 19), "stocks_realtime_v2_app", "auto", "/run/secrets/realtime_v2_app_dsn")
