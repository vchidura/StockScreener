"""G106 O1 identity split (Nov 19): REALTIME_V3_O1_IDENTITY OFF / RECORD on the Options window. OFF is today's O1 byte for
byte (no read, no line); RECORD changes nothing and logs one O1_IDENTITY_RECORD line per window classifying every
detected O1 event into O1_ACTIVITY / O1_FLOW_DIRECTIONAL / O1_STOCK_CONFIRMED (docs/g106/
G106_DETECTOR_QUALITY_REVIEW_20261118.md section 2)."""
import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

import realtime.advanced_options_native_loader as loader
import realtime.advanced_options_o1_identity as identity
import realtime.equity_bar_repository as bar_repository
from realtime.advanced_options_cycle import AdvancedOptionsNativeEvaluation
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_gates import (
    AGGRESSOR_CONTRADICTION_POLICY,
    AGGRESSOR_SIDE_POLICY,
    O1_AGGRESSOR_COVERAGE_POLICY_SHA256,
    O1AggressorPrint,
    O1AggressorPrints,
    O1AggressorTally,
    o1_aggressor_side_policy,
)
from realtime.advanced_options_o1_identity import (
    BEARISH,
    BULLISH,
    CONFLICT,
    LINE_BYTE_LIMIT,
    NEUTRAL,
    O1_ACTIVITY,
    O1_FLOW_DIRECTIONAL,
    O1_IDENTITY_POLICY_DOCUMENT,
    O1_IDENTITY_POLICY_SHA256,
    O1_IDENTITY_SETTING,
    O1_STOCK_CONFIRMED,
    UNAVAILABLE,
    UNKNOWN,
    O1IdentityBar,
    O1IdentityInputs,
    O1IdentityMode,
    StockThesis,
    activity_identity,
    attach_o1_identity_inputs,
    flow_identity,
    load_o1_identity_inputs_guarded,
    o1_identity_document,
    o1_identity_mode,
    record_o1_identity,
    stock_identity,
    stock_thesis,
)
from realtime.advanced_options_o1_liquidity_floor import o1_liquidity_floor_policy
from realtime.advanced_options_o1_gates import o1_min_dte_policy
from test_o1_debit_vertical import CUTOFF, SECURITY, SESSION, _plan
from test_o1_gates import CALL_EARLY, CALL_LATE, PUT, ROWS, SETTINGS as GATE_SETTINGS, ZDTE_C, ZDTE_P, GateCursor
from test_o1_gates import _load as _gate_load
from test_o1_liquidity_floor import _context

UTC = timezone.utc
# Pinned Nov 19: the built-in identity policy (its seeds) and so the hash every RECORD line names.
POLICY_SHA256 = "4ed15fe01e90574d1fcaa2584307ecd6be70af467c61c7f8185a3a2429ddf4a1"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    """Every test starts as a fresh window process: switches unset, policies not read yet."""
    for key in (*GATE_SETTINGS, O1_IDENTITY_SETTING):
        monkeypatch.delenv(key, raising=False)
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()
    yield
    for cached in (o1_min_dte_policy, o1_aggressor_side_policy, o1_liquidity_floor_policy):
        cached.cache_clear()


def _lines(text, event="O1_IDENTITY_RECORD"):
    return [json.loads(line.split(" ", 1)[1]) for line in text.strip().splitlines() if line.split(" ", 1)[0] == event]


# --- 5m bars ---------------------------------------------------------------------------------------------------------------

OPEN = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)
PRIOR = date(2026, 11, 12)


def _bars(closes, *, session=SESSION, start=OPEN, volume="1000", vwap=True, prior_close=None):
    """5m bars from `start` with these closes (each bar's vwap = its close unless `vwap` is False); `prior_close` adds
    the prior session's last RTH bar."""
    out = []
    if prior_close is not None:
        end = datetime(2026, 11, 12, 21, 0, tzinfo=UTC)
        price = Decimal(str(prior_close))
        out.append(O1IdentityBar(PRIOR, end, price, price, price, price, Decimal(volume), price))
    for index, close in enumerate(closes):
        price = Decimal(str(close))
        out.append(O1IdentityBar(session, start + timedelta(minutes=5 * (index + 1)), price, price + 1, price - 1,
                                 price, Decimal(volume), price if vwap else None))
    return tuple(out)


AT = OPEN + timedelta(minutes=125)  # 16:35 = CUTOFF; 25 bars, the latest ending 16:35
FALLING = [350 - i for i in range(25)]  # 350 -> 326, VWAP ~338: bearish, below the prior close 345
RISING = [330 + i for i in range(25)]   # 330 -> 354


def test_cutoff_and_bars_line_up():
    assert AT == CUTOFF and _bars(FALLING)[-1].bar_end == CUTOFF


# --- switch and policy ---------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert o1_identity_mode({}) is O1IdentityMode.OFF
    assert o1_identity_mode({O1_IDENTITY_SETTING: "  "}) is O1IdentityMode.OFF
    assert o1_identity_mode({O1_IDENTITY_SETTING: "off"}) is O1IdentityMode.OFF
    assert o1_identity_mode({O1_IDENTITY_SETTING: " Record "}) is O1IdentityMode.RECORD
    for bad in ("ON", "YES", "1", "RECORDED", "TRUE"):  # ON (labelling the alert) is not built: refused
        with pytest.raises(ValueError, match=O1_IDENTITY_SETTING):
            o1_identity_mode({O1_IDENTITY_SETTING: bad})


def test_window_service_start_checks_the_switch(monkeypatch):
    source = (Path(loader.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source.index("kind = AdvancedOptionsProcessKind(")
    block = source[start:source.index("provider = None", start)]
    window = block[block.index("if kind is AdvancedOptionsProcessKind.WINDOW:"):]
    assert "from realtime.advanced_options_o1_identity import o1_identity_mode" in window
    assert "o1_identity_mode()" in window
    monkeypatch.setenv(O1_IDENTITY_SETTING, "ON")
    with pytest.raises(ValueError, match=O1_IDENTITY_SETTING):
        o1_identity_mode()


def test_policy_names_its_seeds_and_its_hash_is_pinned():
    document = O1_IDENTITY_POLICY_DOCUMENT
    assert (document["version"], document["applied"], document["thresholds"]) == (
        "o1_identity_split_v1", False, "UNCALIBRATED_SEEDS")
    seeds = {key: value for key, value in document["stock_thesis"].items() if key.startswith("seed_")}
    assert seeds == {"seed_vwap_margin_bp": 10, "seed_momentum_min_bp": 15, "seed_momentum_window_seconds": 1800,
                     "seed_max_bar_age_seconds": 900}
    assert document["flow"]["seed_coverage_min_classified_share_pct"] == 30
    assert document["flow"]["recent_window_seconds"] == 1800
    assert O1_IDENTITY_POLICY_SHA256 == POLICY_SHA256


# --- O1_FLOW_DIRECTIONAL (pure) ---------------------------------------------------------------------------------------------

def _print(minute, side, premium, confidence="HIGH", n=0, contract="O:C"):
    return O1AggressorPrint(contract, CUTOFF - timedelta(minutes=minute), f"p{minute}:{n}", Decimal(premium), side,
                            confidence)


ASK, BID, INSIDE, COMPLEX = "AT_OR_ABOVE_ASK", "AT_OR_BELOW_BID", "INSIDE_SPREAD", "EXCLUDED_COMPLEX"


def _tally(*prints, at_minute=0):
    return O1AggressorPrints(prints).tally("O:C", CUTOFF - timedelta(minutes=at_minute), AGGRESSOR_SIDE_POLICY)


def _flow(tally, contract_type="CALL", policy=AGGRESSOR_SIDE_POLICY):
    return flow_identity(tally, contract_type, policy)


@pytest.mark.parametrize("contract_type,side,expected", [
    ("CALL", ASK, BULLISH), ("CALL", BID, BEARISH), ("PUT", ASK, BEARISH), ("PUT", BID, BULLISH),
])
def test_flow_recent_bought_is_the_type_sold_the_opposite(contract_type, side, expected):
    flow = _flow(_tally(_print(10, side, "60000")), contract_type)
    assert (flow["state"], flow["reasons"]) == (expected, [])
    assert flow["direction"] == (1 if expected == BULLISH else -1)
    assert flow["recent"]["verdict"] == ("BOUGHT" if side == ASK else "SOLD")


def test_morning_sold_recent_bought_reversal_is_conflict():
    """The review's case: the session tally is dominated by the morning's sold prints, the last 30 minutes bought."""
    tally = _tally(_print(240, BID, "200000"), _print(180, BID, "100000"), _print(20, ASK, "60000"),
                   _print(5, ASK, "40000"))
    flow = _flow(tally)
    assert (flow["session"]["verdict"], flow["recent"]["verdict"]) == ("SOLD", "BOUGHT")
    assert (flow["state"], flow["direction"], flow["reasons"]) == (CONFLICT, None, ["O1ID_FLOW_RECENT_VS_SESSION"])
    assert activity_identity(flow)["state"] == UNKNOWN  # a conflict never gives the activity a direction


def test_recent_directional_and_session_unclear_or_same_side_is_directional():
    unclear_session = _tally(_print(200, ASK, "50000"), _print(190, BID, "60000"), _print(15, ASK, "30000"))
    flow = _flow(unclear_session)
    assert flow["session"]["verdict"] == "UNCLEAR" and flow["recent"]["verdict"] == "BOUGHT"
    assert flow["state"] == BULLISH
    same = _flow(_tally(_print(200, BID, "50000"), _print(15, BID, "30000")))
    assert (same["session"]["verdict"], same["recent"]["verdict"], same["state"]) == ("SOLD", "SOLD", BEARISH)


def test_low_coverage_is_unknown_even_when_the_class_says_bought():
    """The review's 1%: $25,000 at the ask, $0 at the bid, $2,475,000 inside the spread -> BOUGHT by AL7, but only 1%
    classified: UNCLEAR_LOW_COVERAGE, so no direction."""
    flow = _flow(_tally(_print(10, ASK, "25000"), _print(9, INSIDE, "2475000", "MEDIUM")))
    assert (flow["recent"]["class"], flow["recent"]["verdict"]) == ("BOUGHT", "UNCLEAR_LOW_COVERAGE")
    assert flow["recent"]["classified_share"] == "0.0100"
    assert (flow["state"], flow["reasons"]) == (UNKNOWN, ["O1ID_FLOW_RECENT_LOW_COVERAGE"])
    assert activity_identity(flow) == {"state": UNKNOWN, "direction": None, "supported_by": None,
                                       "reasons": ["O1ID_ACTIVITY_DIRECTION_UNSUPPORTED",
                                                   "O1ID_FLOW_RECENT_LOW_COVERAGE"]}


def test_coverage_seed_edge_and_complex_prints_are_never_evidence():
    # 30% exactly meets the seed: $30k ask of $100k total (the rest complex and inside).
    edge = _flow(_tally(_print(10, ASK, "30000"), _print(9, COMPLEX, "50000", "NONE"), _print(8, INSIDE, "20000")))
    assert (edge["recent"]["classified_share"], edge["recent"]["complex_share"]) == ("0.3000", "0.5000")
    assert edge["state"] == BULLISH
    below = _flow(_tally(_print(10, ASK, "30000"), _print(9, COMPLEX, "50001", "NONE"), _print(8, INSIDE, "20000")))
    assert (below["recent"]["verdict"], below["state"]) == ("UNCLEAR_LOW_COVERAGE", UNKNOWN)
    only_complex = _flow(_tally(_print(10, COMPLEX, "900000", "NONE")))
    assert (only_complex["state"], only_complex["reasons"]) == (
        UNKNOWN, ["O1ID_FLOW_RECENT_UNCLEAR", "O1AG_NO_CLASSIFIED_PREMIUM"])


def test_session_directional_but_nothing_recent_is_unknown():
    flow = _flow(_tally(_print(120, ASK, "90000")))
    assert flow["session"]["verdict"] == "BOUGHT" and flow["recent"]["prints"] == 0
    assert (flow["state"], flow["reasons"]) == (UNKNOWN, ["O1ID_FLOW_RECENT_UNCLEAR", "O1AG_NO_STORED_PRINTS"])


def test_flow_inputs_missing_or_unavailable_are_unknown():
    assert _flow(None)["reasons"] == ["O1ID_FLOW_NOT_LOADED"]
    unavailable = _flow(O1AggressorTally(inputs_reason="OperationalError"))
    assert (unavailable["state"], unavailable["reasons"]) == (UNKNOWN, ["O1ID_FLOW_INPUTS_UNAVAILABLE"])
    no_recent = _flow(replace(_tally(_print(10, ASK, "90000")), recent=None))
    assert (no_recent["state"], no_recent["reasons"]) == (UNKNOWN, ["O1ID_FLOW_RECENT_NOT_LOADED"])


def test_flow_uses_the_process_thresholds():
    tally = _tally(_print(10, ASK, "30000"))
    assert _flow(tally)["state"] == BULLISH
    strict = AGGRESSOR_SIDE_POLICY.model_copy(update={"minimum_side_premium": 50_000})
    assert _flow(tally, policy=strict)["reasons"] == ["O1ID_FLOW_RECENT_UNCLEAR", "O1AG_SIDE_PREMIUM_BELOW_POLICY"]


# --- the stock thesis (pure) -----------------------------------------------------------------------------------------------

def test_bearish_continuation_below_vwap_falling_below_prior_close():
    thesis = stock_thesis(_bars(FALLING, prior_close=345), session_date=SESSION, at=AT)
    assert (thesis.state, thesis.direction, thesis.kind, thesis.reasons) == (BEARISH, -1, "CONTINUATION", ())
    assert thesis.features["last"] == "326" and thesis.features["prior_close"] == "345"
    assert thesis.features["momentum_bp"] < -15 and thesis.features["vwap_gap_bp"] < -10
    assert thesis.features["momentum_from"] == (CUTOFF - timedelta(minutes=30)).isoformat()


def test_bullish_reversal_when_still_below_the_prior_close():
    thesis = stock_thesis(_bars(RISING, prior_close=360), session_date=SESSION, at=AT)
    assert (thesis.state, thesis.direction, thesis.kind) == (BULLISH, 1, "REVERSAL")
    no_prior = stock_thesis(_bars(RISING), session_date=SESSION, at=AT)
    assert (no_prior.state, no_prior.kind, no_prior.features["prior_close"]) == (BULLISH, None, None)


def test_neutral_cases_name_why():
    flat = stock_thesis(_bars([340] * 25), session_date=SESSION, at=AT)
    assert (flat.state, flat.reasons) == (NEUTRAL, ("O1ID_STOCK_AT_VWAP", "O1ID_STOCK_FLAT"))
    # Far above VWAP (a morning rally) but the last 30 minutes fell: VWAP side and momentum disagree.
    faded = stock_thesis(_bars([300] * 10 + [360] * 9 + [359, 358, 357, 356, 355, 354]), session_date=SESSION, at=AT)
    assert (faded.state, faded.reasons) == (NEUTRAL, ("O1ID_STOCK_VWAP_VS_MOMENTUM",))
    # Rising 30 minutes (+17.7 bp from the 16:05 bar) but still at VWAP (+8.8 bp, within 10 bp).
    at_vwap = stock_thesis(_bars([340] * 18 + [339.7, 339.8, 339.9, 340, 340.1, 340.2, 340.3]), session_date=SESSION,
                           at=AT)
    assert (at_vwap.state, at_vwap.reasons) == (NEUTRAL, ("O1ID_STOCK_AT_VWAP",))


def test_unavailable_cases():
    assert stock_thesis((), session_date=SESSION, at=AT).reasons == ("O1ID_STOCK_NO_BARS",)
    only_prior = _bars([], prior_close=345)
    assert stock_thesis(only_prior, session_date=SESSION, at=AT).reasons == ("O1ID_STOCK_NO_BARS",)
    stale = stock_thesis(_bars(FALLING[:20]), session_date=SESSION, at=AT)  # latest ends 16:10, 25 min old
    assert (stale.state, stale.reasons) == (UNAVAILABLE, ("O1ID_STOCK_BARS_STALE",))
    early = stock_thesis(_bars(FALLING[:5]), session_date=SESSION, at=OPEN + timedelta(minutes=25))
    assert early.reasons == ("O1ID_STOCK_TOO_EARLY",)
    quiet = stock_thesis(_bars(FALLING, volume="0"), session_date=SESSION, at=AT)
    assert quiet.reasons == ("O1ID_STOCK_NO_VOLUME",)


def test_no_look_ahead_and_typical_price_without_vwap():
    later = _bars(FALLING + [400, 400, 400])  # bars after the cutoff are never used
    assert stock_thesis(later, session_date=SESSION, at=AT) == stock_thesis(_bars(FALLING), session_date=SESSION,
                                                                            at=AT)
    typical = stock_thesis(_bars(FALLING, vwap=False), session_date=SESSION, at=AT)  # (h + l + c) / 3 = c here
    assert typical.features["vwap"] == stock_thesis(_bars(FALLING), session_date=SESSION, at=AT).features["vwap"]


# --- O1_STOCK_CONFIRMED and O1_ACTIVITY (pure) -------------------------------------------------------------------------------

BEAR = StockThesis(BEARISH, -1, "CONTINUATION")
BULL = StockThesis(BULLISH, 1, "CONTINUATION")
UNKNOWN_FLOW = {"state": UNKNOWN, "direction": None, "reasons": ["O1ID_FLOW_RECENT_LOW_COVERAGE"]}
SOLD_CALL_FLOW = {"state": BEARISH, "direction": -1, "reasons": []}


def test_nov18_case_bullish_call_into_a_bearish_stock_is_conflict():
    stock = stock_identity(BEAR, UNKNOWN_FLOW, "CALL")
    assert (stock["state"], stock["basis"], stock["reasons"], stock["with_package"]) == (
        CONFLICT, "CONTRACT_TYPE", ["O1ID_STOCK_AGAINST_CONTRACT_TYPE"], False)


def test_sold_calls_in_a_bearish_stock_confirm_bearish_but_not_the_package():
    stock = stock_identity(BEAR, SOLD_CALL_FLOW, "CALL")
    assert (stock["state"], stock["direction"], stock["basis"], stock["with_package"]) == (BEARISH, -1, "FLOW", False)
    against = stock_identity(BULL, SOLD_CALL_FLOW, "CALL")
    assert (against["state"], against["reasons"]) == (CONFLICT, ["O1ID_STOCK_AGAINST_FLOW"])


def test_stock_confirms_the_package_without_flow_and_puts_are_bearish():
    assert stock_identity(BULL, UNKNOWN_FLOW, "CALL")["state"] == BULLISH
    put = stock_identity(BEAR, UNKNOWN_FLOW, "PUT")
    assert (put["state"], put["direction"], put["with_package"]) == (BEARISH, -1, True)


def test_stock_unknown_when_neutral_or_unavailable():
    neutral = stock_identity(StockThesis(NEUTRAL, reasons=("O1ID_STOCK_FLAT",)), UNKNOWN_FLOW, "CALL")
    assert (neutral["state"], neutral["reasons"], neutral["with_package"]) == (
        UNKNOWN, ["O1ID_STOCK_NO_THESIS", "O1ID_STOCK_FLAT"], None)
    missing = stock_identity(StockThesis(UNAVAILABLE, reasons=("O1ID_STOCK_BARS_STALE",)), SOLD_CALL_FLOW, "CALL")
    assert (missing["state"], missing["reasons"]) == (UNKNOWN, ["O1ID_STOCK_UNAVAILABLE", "O1ID_STOCK_BARS_STALE"])


def test_activity_direction_only_from_flow_never_the_type():
    assert activity_identity(SOLD_CALL_FLOW) == {"state": BEARISH, "direction": -1, "supported_by": "FLOW",
                                                 "reasons": []}
    assert activity_identity(UNKNOWN_FLOW)["state"] == UNKNOWN


# --- through the loader and the executor -------------------------------------------------------------------------------------

def _bar_rows(bars):
    return [{"session_date": bar.session_date, "bar_end": bar.bar_end, "open_price": bar.open,
             "high_price": bar.high, "low_price": bar.low, "close_price": bar.close, "volume": bar.volume,
             "vwap": bar.vwap, "is_final": True, "observed_at": bar.bar_end + timedelta(seconds=20)} for bar in bars]


class IdentityCursor:
    """The identity read's cursor: the savepoint, the instruments statement; `fail` raises on the instruments read."""

    def __init__(self, fail=False):
        self.statements, self.params, self.result, self.fail = [], [], [], fail

    def execute(self, sql, params=None):
        self.statements.append(sql)
        self.params.append(params)
        if sql.startswith(("SAVEPOINT", "RELEASE SAVEPOINT", "ROLLBACK TO SAVEPOINT")):
            self.result = []
        elif sql == identity._INSTRUMENTS_SQL:
            if self.fail:
                raise RuntimeError("read failed")
            self.result = [{"instrument_id": 70, "security_id": str(SECURITY)}]
        else:
            raise AssertionError(f"unexpected statement: {sql}")

    def fetchall(self):
        return self.result


def _bar_read(monkeypatch, bars):
    calls = []

    def fake(cursor, **kwargs):
        calls.append(kwargs)
        return {70: _bar_rows(bars)}

    monkeypatch.setattr(bar_repository, "load_known_bar_revisions_cursor", fake)
    return calls


def _lane(monkeypatch, *, aggressor="RECORD", floor="ON", zero_dte="ON"):
    """Switch batch 2: the AL7 gate is retired (its key is ignored); its prints read runs when a record that uses the
    tallies is on, so `aggressor` (not None) loads the lane with this record on, as the live window does; the record's
    own switch is then put back as the test had it."""
    import os

    previous = os.environ.get(O1_IDENTITY_SETTING)
    lane, _identity, _cursor = _gate_load(monkeypatch, floor=floor, zero_dte=zero_dte, aggressor=aggressor,
                                          identity=None if aggressor is None else "RECORD")
    if previous is None:
        monkeypatch.delenv(O1_IDENTITY_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_IDENTITY_SETTING, previous)
    return lane


def _execute(monkeypatch, lane, mode=None, capsys=None):
    if mode is None:
        monkeypatch.delenv(O1_IDENTITY_SETTING, raising=False)
    else:
        monkeypatch.setenv(O1_IDENTITY_SETTING, mode)
    return build_advanced_o1_executor(lane)(_context())


def test_off_reads_nothing_attaches_nothing_and_logs_nothing(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    calls = _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    cursor = IdentityCursor()
    for value in (None, "OFF", " off "):
        if value is None:
            monkeypatch.delenv(O1_IDENTITY_SETTING, raising=False)
        else:
            monkeypatch.setenv(O1_IDENTITY_SETTING, value)
        assert attach_o1_identity_inputs(cursor, _plan(), lane) is lane
    assert cursor.statements == [] and calls == []
    capsys.readouterr()
    record_o1_identity(CUTOFF, [], lane)
    assert capsys.readouterr().err == ""


def test_record_changes_no_evaluation_and_no_other_line(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    off = _execute(monkeypatch, lane)
    off_err = capsys.readouterr().err
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    attached = attach_o1_identity_inputs(IdentityCursor(), _plan(), lane)
    assert attached is not lane and attached == lane  # never compared (and never in an identity)
    assert attached.invocations is lane.invocations and attached.o1_identity is not None
    record = _execute(monkeypatch, attached, "RECORD")
    record_err = capsys.readouterr().err
    assert record == off
    others = [line for line in record_err.splitlines() if not line.startswith("O1_IDENTITY_RECORD ")]
    assert others == off_err.splitlines()
    assert len(_lines(record_err)) == 1 and _lines(off_err) == []


def test_record_line_classifies_every_detected_event_after_the_floor_and_0dte_gate(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    calls = _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    cursor = IdentityCursor()
    attached = attach_o1_identity_inputs(cursor, _plan(), lane)
    assert cursor.statements[0] == "SAVEPOINT o1_identity_inputs" and cursor.statements[-1].startswith("RELEASE")
    assert cursor.params[1] == ([str(SECURITY)],)
    assert len(calls) == 1 and calls[0]["interval"] == "5m" and calls[0]["known_by"] == CUTOFF
    assert calls[0]["end"] == CUTOFF and calls[0]["scopes"] == ("RTH",) and calls[0]["latest"] == 160
    capsys.readouterr()
    result = _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert (line["contract"], line["mode"], line["applied"], line["status"]) == (
        "o1-identity-record-v1", "RECORD", False, "OK")
    assert line["policy_sha256"] == O1_IDENTITY_POLICY_SHA256
    assert line["aggressor_policy_sha256"] == AGGRESSOR_SIDE_POLICY.sha256
    assert line["coverage_policy_sha256"] == O1_AGGRESSOR_COVERAGE_POLICY_SHA256
    # Floor ON drops the thin 0DTE put, the 0DTE gate drops the 0DTE call: three events are classified.
    statuses = {row.event_id: row.selection_status for row in result.evaluations}
    assert statuses[ZDTE_C] == statuses[ZDTE_P] == "NOT_SELECTED"
    events = {e["event_id"]: e for e in line["events"]}
    assert set(events) == {str(CALL_EARLY), str(PUT), str(CALL_LATE)}
    assert (line["o1_events"], line["detected"], line["events_listed"]) == (5, 3, 3)
    # call-early: sold at the bid in the last 30 minutes (and the session) -> flow BEARISH; the stock is bearish too.
    early = events[str(CALL_EARLY)]
    assert (early["flow"]["state"], early["activity"]["state"], early["stock"]["state"]) == (BEARISH, BEARISH, BEARISH)
    assert (early["stock"]["basis"], early["stock"]["with_package"], early["package_direction"]) == ("FLOW", False, 1)
    # call-late: bought (ask $90k vs bid $40k in both windows) -> BULLISH flow, against the bearish stock: CONFLICT.
    late = events[str(CALL_LATE)]
    assert (late["flow"]["state"], late["stock"]["state"], late["stock"]["reasons"]) == (
        BULLISH, CONFLICT, ["O1ID_STOCK_AGAINST_FLOW"])
    # put: bought at the ask -> BEARISH, the stock agrees and so does the package (a long put).
    put = events[str(PUT)]
    assert (put["flow"]["state"], put["stock"]["state"], put["stock"]["with_package"]) == (BEARISH, BEARISH, True)
    assert line["summary"] == {
        O1_ACTIVITY: {BULLISH: 1, BEARISH: 2, UNKNOWN: 0},
        O1_FLOW_DIRECTIONAL: {BULLISH: 1, BEARISH: 2, CONFLICT: 0, UNKNOWN: 0},
        O1_STOCK_CONFIRMED: {BULLISH: 0, BEARISH: 2, CONFLICT: 1, UNKNOWN: 0},
    }
    for summary in (line["summary"], line["selected_summary"]):
        assert len({sum(counts.values()) for counts in summary.values()}) == 1
    assert sum(line["selected_summary"][O1_ACTIVITY].values()) == line["selected"]
    assert line["with_package"] == {"stock_thesis_agrees": 1, "stock_thesis_opposes": 2, "flow_opposes": 1}
    assert line["stock"]["AAPL"]["state"] == BEARISH and line["stock"]["AAPL"]["kind"] == "CONTINUATION"
    assert line["reasons"][O1_STOCK_CONFIRMED] == {"O1ID_STOCK_AGAINST_FLOW": 1}


def test_record_with_floor_and_0dte_record_classifies_what_today_detects(monkeypatch, capsys):
    # The floor and the 0DTE gate are permanent since r189: their old RECORD values no longer turn them off, so the
    # line classifies the 3 events they keep (5 while RECORD gates dropped nothing).
    lane = _lane(monkeypatch, floor="RECORD", zero_dte="RECORD")
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    _bar_read(monkeypatch, _bars(FALLING, prior_close=345))
    attached = attach_o1_identity_inputs(IdentityCursor(), _plan(), lane)
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["detected"] == 3  # what the permanent floor and 0DTE gate leave: every one is classified


def test_without_the_prints_read_flow_is_unknown_not_loaded(monkeypatch, capsys):
    lane = _lane(monkeypatch, aggressor=None)
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    _bar_read(monkeypatch, _bars(RISING, prior_close=320))
    attached = attach_o1_identity_inputs(IdentityCursor(), _plan(), lane)
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["summary"][O1_FLOW_DIRECTIONAL][UNKNOWN] == line["detected"] == 3
    assert line["reasons"][O1_FLOW_DIRECTIONAL] == {"O1ID_FLOW_NOT_LOADED": 3}
    assert line["aggressor_policy_sha256"] is None
    # No flow: the stock thesis is judged against the contract type (2 calls agree with a bullish stock, 1 put not).
    assert line["summary"][O1_STOCK_CONFIRMED] == {BULLISH: 2, BEARISH: 0, CONFLICT: 1, UNKNOWN: 0}


def test_a_failed_bar_read_is_the_lines_status_and_flow_is_still_classified(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    calls = _bar_read(monkeypatch, _bars(FALLING))
    cursor = IdentityCursor(fail=True)
    attached = attach_o1_identity_inputs(cursor, _plan(), lane)
    assert cursor.statements[-1] == "ROLLBACK TO SAVEPOINT o1_identity_inputs" and calls == []
    assert attached.o1_identity.inputs_reason.startswith("RuntimeError")
    capsys.readouterr()
    _execute(monkeypatch, attached, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["status"].startswith("STOCK_INPUTS_UNAVAILABLE:RuntimeError")
    assert line["summary"][O1_STOCK_CONFIRMED][UNKNOWN] == 3
    assert line["summary"][O1_FLOW_DIRECTIONAL][BEARISH] == 2


def test_no_event_at_the_ratio_reads_nothing(monkeypatch):
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    calls = _bar_read(monkeypatch, ())
    cursor = IdentityCursor()
    quiet = [replace(invocation, source=invocation.source.model_copy(update={"day_volume": 10}))
             for invocation in _lane(monkeypatch).invocations]
    inputs = load_o1_identity_inputs_guarded(cursor, _plan(), quiet)
    assert cursor.statements == [] and calls == [] and inputs.underlyings == () and inputs.inputs_reason is None


def test_the_read_is_capped_and_names_over_the_cap_say_so(monkeypatch):
    monkeypatch.setattr(identity, "STOCK_READ_MAX_UNDERLYINGS", 1)
    invocations = list(_lane(monkeypatch).invocations)
    other = replace(invocations[0], event_id=uuid5(NAMESPACE_URL, "msft"),
                    source=invocations[0].source.model_copy(update={"underlyer": "MSFT"}))
    _bar_read(monkeypatch, _bars(FALLING))
    inputs = load_o1_identity_inputs_guarded(IdentityCursor(), _plan(), [*invocations, other])
    assert (inputs.underlyings, inputs.not_read) == (("AAPL",), ("MSFT",))
    evaluation = AdvancedOptionsNativeEvaluation(other.event_id, "MSFT", "OBSERVATION", CUTOFF, {})
    document = o1_identity_document(cutoff=CUTOFF, evaluations=[evaluation], invocations=[other], inputs=inputs,
                                    aggressor_policy=AGGRESSOR_SIDE_POLICY)
    assert document["stock"]["MSFT"]["reasons"] == ["O1ID_STOCK_NOT_READ_CAP"]


def test_a_heavy_window_stays_under_15_kb_with_whole_counts(monkeypatch):
    base = _lane(monkeypatch).invocations[0]
    invocations, evaluations = [], []
    for n in range(300):
        event_id = uuid5(NAMESPACE_URL, f"heavy:{n}")
        invocations.append(replace(base, event_id=event_id))
        evaluations.append(AdvancedOptionsNativeEvaluation(
            event_id, "AAPL", "SELECTED" if n % 3 == 0 else "OBSERVATION", CUTOFF - timedelta(seconds=n), {},
            base.package if n % 3 == 0 else None))
    inputs = O1IdentityInputs(SESSION, CUTOFF, {"AAPL": _bars(FALLING, prior_close=345)}, ("AAPL",))
    document = o1_identity_document(cutoff=CUTOFF, evaluations=evaluations, invocations=invocations, inputs=inputs,
                                    aggressor_policy=AGGRESSOR_CONTRADICTION_POLICY)
    text = json.dumps(document, sort_keys=True, default=str)
    assert len(text) < LINE_BYTE_LIMIT and document["truncated"] is True
    assert document["detected"] == 300 and document["selected"] == 100
    assert sum(document["summary"][O1_FLOW_DIRECTIONAL].values()) == 300
    assert 0 < document["events_listed"] == len(document["events"]) < 300
    assert all(e["selection"] == "SELECTED" for e in document["events"])  # alerts are listed first


def test_never_raises(monkeypatch, capsys):
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    broken = SimpleNamespace(invocations=None, o1_identity=None)  # tuple(None) raises inside the record
    record_o1_identity(CUTOFF, [], broken)
    (failed,) = _lines(capsys.readouterr().err, "O1_IDENTITY_RECORD_FAILED")
    assert failed["status"] == "RECORD_FAILED" and failed["reason"].startswith("TypeError")
    lane = _lane(monkeypatch)
    monkeypatch.setenv(O1_IDENTITY_SETTING, "MAYBE")  # cannot happen after the start check; still never raises
    assert attach_o1_identity_inputs(IdentityCursor(), _plan(), lane) is lane
    record_o1_identity(CUTOFF, [], lane)
    (failed,) = _lines(capsys.readouterr().err, "O1_IDENTITY_RECORD_FAILED")
    assert O1_IDENTITY_SETTING in failed["reason"]
    # An error inside the executor's record leaves the window's result as it is.
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")
    monkeypatch.setattr(identity, "o1_identity_document", lambda **_kwargs: 1 / 0)
    off = build_advanced_o1_executor(lane)(_context())
    assert _lines(capsys.readouterr().err, "O1_IDENTITY_RECORD_FAILED")[0]["reason"].startswith("ZeroDivisionError")
    monkeypatch.setenv(O1_IDENTITY_SETTING, "OFF")
    assert build_advanced_o1_executor(lane)(_context()) == off
    # A cursor that cannot even take the savepoint.
    monkeypatch.setenv(O1_IDENTITY_SETTING, "RECORD")

    class NoSavepoint(IdentityCursor):
        def execute(self, sql, params=None):
            raise RuntimeError("connection lost")

    inputs = load_o1_identity_inputs_guarded(NoSavepoint(), _plan(), lane.invocations)
    assert inputs.inputs_reason == "RuntimeError"


def test_record_without_attached_inputs_says_not_loaded(monkeypatch, capsys):
    lane = _lane(monkeypatch)
    capsys.readouterr()
    _execute(monkeypatch, lane, "RECORD")
    (line,) = _lines(capsys.readouterr().err)
    assert line["status"] == "STOCK_INPUTS_NOT_LOADED" and line["stock_at"] is None
    assert line["reasons"][O1_STOCK_CONFIRMED] == {"O1ID_STOCK_NOT_LOADED": 3, "O1ID_STOCK_UNAVAILABLE": 3}
