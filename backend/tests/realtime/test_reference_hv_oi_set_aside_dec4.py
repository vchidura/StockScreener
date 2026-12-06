"""r207 iso2 (Dec 4 2026): one name's HV / metrics, or one contract's dated OI, no longer blocks every Options name.

The r205 survey (OPS rollout/r205/iso.md section 4) left these per-item reference failures blocking (or crashing) every
name in both roles: O2 (one underlying without HV20 / HV30 or a metric kind fails the whole state: the lifecycle waits,
the window defers), O4 (a per-ticker HV / metric step raising: a crash / session retry), O3 + DATED_OI_MISSING (one
contract's dated OI raising or missing: the window ends the role / defers). These tests run the REAL readers
(`_load_bars_and_metrics` with a fake history read, `_load_open_interest` with fake baseline rows, the real valuation
loop, the real state build) through the window's assembly and the activation's opening loader, and check:
- ON (unset): the name (HV / metrics) or the contract (OI) is set aside for the pass, READY, with its kept row, the
  OPTIONS_REFERENCE_SET_ASIDE line (hv_names / oi_items) and the MEMBER_SET_ASIDE fault; the next pass takes it again
  (RECOVERED);
- OFF: exactly r206 (the same BLOCKED evidence, or the same raise);
- a clean pass is byte-identical ON and OFF;
- the valve is shared: names losing any input (valuation, HV, OI) in one pass count together against max(1, n // 5).
"""
from __future__ import annotations

import json
from datetime import date, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from advanced_options_reference_support import KNOWN, SESSION, VALID_UNTIL
from options.calendar import OptionExchangeCalendar
from options.model_inputs import RiskFreeRateObservation
from realtime import advanced_options_reference_producer as producer
from realtime import advanced_options_reference_set_aside as set_aside
from realtime.advanced_options_reference_state import ReferenceAvailability, build_advanced_options_reference_state
from realtime.dividend_reference import DividendReferenceWindow
from realtime.equity_history import equity_history_coordinates

UTC = timezone.utc
NEAR = date(2026, 10, 23)
FAR = date(2026, 11, 20)
SETTING = set_aside.REFERENCE_SET_ASIDE_SETTING
ISO2 = "REALTIME_V2_TICKER_SET_ASIDE"
TEN = ("AAPL", "BAC", "GOOGL", "IWM", "META", "MSFT", "NVDA", "QQQ", "SPY", "TSLA")
PRIOR = OptionExchangeCalendar("XNYS").previous_session_date(SESSION)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(SETTING, raising=False)
    # r209 review fix: the HV / OI set-asides need the iso2 switch ON; the tests below describe ON unless they say so.
    monkeypatch.setenv(ISO2, "ON")
    for store in (set_aside._LAST_SET_ASIDE, set_aside._PASS_SET_ASIDE, set_aside._WINDOWS_REPORTED):
        store.clear()
    yield
    for store in (set_aside._LAST_SET_ASIDE, set_aside._PASS_SET_ASIDE, set_aside._WINDOWS_REPORTED):
        store.clear()


def _security(ticker):
    return uuid5(NAMESPACE_URL, f"r207-iso2:{ticker}")


def _curve():
    received = KNOWN - timedelta(minutes=20)
    return tuple(
        RiskFreeRateObservation(
            rate_observation_id=uuid5(NAMESPACE_URL, f"r207-iso2:rate:{tenor}"), rate_date=PRIOR, tenor_days=tenor,
            annual_rate=rate, source="us_treasury_par_yield_v1", source_key=f"{PRIOR.isoformat()}:{tenor}d",
            source_observed_at=received - timedelta(minutes=2), first_observed_at=received,
            availability_mode="LIVE_OBSERVED", replay_available_at=None, payload_sha256=f"{tenor:064x}")
        for tenor, rate in ((30, 0.04), (60, 0.041))
    ), PRIOR


def _dividend_window(_cursor, *, security_id, ticker, window_start, window_end, known_by):
    return DividendReferenceWindow(
        security_id=security_id, ticker=ticker, window_start=window_start, window_end=window_end, known_by=known_by,
        status="KNOWN_NO_ANNOUNCED_DIVIDEND", coverage_id=uuid5(NAMESPACE_URL, f"r207-iso2:coverage:{ticker}"),
        coverage_observed_at=KNOWN - timedelta(minutes=21), coverage_payload_sha256="5" * 64,
        response_sha256="6" * 64, checked_at=KNOWN - timedelta(minutes=20), future_coverage_complete=True)


def _history_rows(ticker, *, sessions=31, gap_at=None):
    calendar = OptionExchangeCalendar()
    wanted = calendar.trailing_sessions_before(SESSION, 31)[31 - sessions:]
    rows = []
    for index, session in enumerate(wanted):
        if gap_at is not None and index == gap_at:
            session = session - timedelta(days=20)  # a bar on the wrong session (the coordinates check refuses it)
        start, end = equity_history_coordinates(calendar, "1d", session)[0]
        rows.append({
            "session_date": session, "stale_adjustment_lineage": False, "bar_start": start, "bar_end": end,
            "bar_revision_id": uuid5(NAMESPACE_URL, f"r207-iso2:bar:{ticker}:{session}"),
            "close_price": Decimal("100") + Decimal(index) / 4, "observed_at": end + timedelta(minutes=30),
            "source_kind": "NATIVE_REST", "adjustment_basis": "SPLIT_AND_DIVIDEND", "source_revision_ids": [index],
            "supersedes_revision_id": None, "is_final": True, "updated_at": end + timedelta(minutes=30),
            "payload_sha256": f"{index + 1:064x}", "volume": 1_000_000 + index,
        })
    return rows


class _Inputs:
    """The stored inputs one test changes: history rows per name, raising names, OI baseline rows."""

    def __init__(self, names):
        self.names = tuple(names)
        self.history = {name: _history_rows(name) for name in names}
        self.history_raises: dict[str, Exception] = {}
        self.bad_expiry: set[tuple[str, date]] = set()
        self.oi = {}
        for index, contract in enumerate(self.contracts()):
            self.oi[contract.contract_id] = [self._baseline(contract.contract_id, 100 + index)]

    def contracts(self):
        return tuple(
            SimpleNamespace(contract_id=1000 + index, contract_ticker=f"O:{name}{expiry:%y%m%d}C00100000",
                            underlyer=name, expiration_date=expiry)
            for index, (name, expiry) in enumerate((name, expiry) for name in self.names for expiry in (NEAR, FAR))
        )

    @staticmethod
    def _baseline(contract_id, value, **changes):
        row = {
            "baseline_id": str(uuid5(NAMESPACE_URL, f"r207-iso2:oi:{contract_id}:{value}")),
            "contract_id": contract_id, "settlement_session": PRIOR, "open_interest": value, "source": "massive",
            "date_basis": "PROVIDER_CHAIN_SNAPSHOT_PRIOR_SESSION", "observed_session": SESSION,
            "observed_at": KNOWN - timedelta(minutes=10), "received_at": KNOWN - timedelta(minutes=5),
            "payload_sha256": "1" * 64, "supersedes_baseline_id": None,
        }
        row.update(changes)
        return row


class _Cursor:
    """The reference readers' SQL, answered from `_Inputs` (no database)."""

    def __init__(self, inputs):
        self.inputs = inputs
        self._rows = []

    def execute(self, sql, params=()):
        if "ref.oi_baselines" in sql:
            ids = set(params[0])
            self._rows = [row for contract_id, rows in sorted(self.inputs.oi.items()) if contract_id in ids
                          for row in rows]
        else:  # ref.security_revisions / ref.fundamental_reports (accepted UNAVAILABLE), the generation read
            self._rows = []

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return None


@pytest.fixture
def inputs(monkeypatch):
    holder = {}

    def history(_cursor, *, cohort_id, security_id, ticker, interval, adjusted, sessions, checked_at):
        data = holder["inputs"]
        if ticker in data.history_raises:
            raise data.history_raises[ticker]
        return SimpleNamespace(rows=tuple(data.history[ticker]), binding_sha256="b" * 64)

    real_candidate = producer.prepare_expiration_valuation_candidate

    def candidate(**kwargs):
        ticker = kwargs["dividend_source_key"].split(":", 1)[0]
        if (ticker, kwargs["expiration_date"]) in holder["inputs"].bad_expiry:
            raise ValueError(f"injected: {ticker} {kwargs['expiration_date'].isoformat()} cannot be valued")
        return real_candidate(**kwargs)

    monkeypatch.setattr(producer, "load_equity_history_cursor", history)
    monkeypatch.setattr(producer, "load_dividend_reference_cursor", _dividend_window)
    monkeypatch.setattr(producer, "prepare_expiration_valuation_candidate", candidate)

    def make(names=("SPY", "QQQ")):
        holder["inputs"] = _Inputs(names)
        return holder["inputs"]

    return make


def _plan(data):
    contracts = data.contracts()
    return SimpleNamespace(
        plan_id=UUID("12345678-1234-5678-1234-567812345678"), plan_sha256="1" * 64, reference_generation=7,
        data_membership_sha256="1" * 64, contract_scope=SimpleNamespace(sha256="0" * 64),
        reference_policy_sha256="f" * 64, source_clocks_sha256="e" * 64,
        control_plane=SimpleNamespace(
            session_date=SESSION, universe=SimpleNamespace(option_underlyings=data.names),
            pins=SimpleNamespace(model_bundle_sha256="9" * 64, valuation_policy_sha256="a" * 64)),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=contracts),
                                   equity_plan=SimpleNamespace(cohort_id=UUID(int=5))),
        known_at=KNOWN, valid_until=VALID_UNTIL, prior_oi_session=PRIOR, history_source_cohort_id=UUID(int=6),
        treasury_freshness_policy=producer._TREASURY_FRESHNESS_POLICY, dividend_maximum_age_seconds=86_400,
        model_version="black-scholes-merton-v1",
    )


def _assemble(data, monkeypatch):
    """The P8 window's reference assembly: real OI, HV / metric and valuation readers; real state build."""
    plan = _plan(data)
    curve = _curve()
    monkeypatch.setattr(producer, "_validate_plan", lambda _plan: None)
    monkeypatch.setattr(producer, "_load_active_scope", lambda *_args: tuple(
        {"contract_id": row.contract_id, "contract_ticker": row.contract_ticker} for row in data.contracts()))
    monkeypatch.setattr(producer, "_load_treasury_curve", lambda *_args: curve)
    monkeypatch.setattr(producer, "_load_discovery_spots", lambda *_args: {
        name: (Decimal("100"), _security(name)) for name in data.names})
    return producer.assemble_advanced_options_reference_state_cursor(_Cursor(data), plan)


def _opening(data, monkeypatch):
    """The lifecycle's SESSION_ACTIVATION opening loader (real HV / metric and valuation readers)."""
    curve = _curve()
    monkeypatch.setattr(producer, "_load_treasury_curve", lambda *_args: curve)
    return producer.load_opening_reference_inputs_cursor(
        _Cursor(data), session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL, underlyings=data.names,
        contracts=data.contracts(), spots={name: (Decimal("100"), _security(name)) for name in data.names},
        history_cohort_id=UUID(int=6), model_bundle_sha256="9" * 64, valuation_policy_sha256="a" * 64)


def _lines(text, prefix="OPTIONS_REFERENCE_SET_ASIDE"):
    return [json.loads(line[len(prefix) + 1:]) for line in text.splitlines() if line.startswith(prefix + " ")]


def _faults(text):
    return [json.loads(line[len("FAULT "):]) for line in text.splitlines() if line.startswith("FAULT ")]


def _rows(result, kind):
    return {row.member_key: row for row in result.evidence if row.member_kind == kind}


# ------------------------------------------------------------------------------------------------ clean parity
def test_clean_window_and_activation_are_identical_on_and_off(inputs, monkeypatch, capsys):
    data = inputs()
    on = _assemble(data, monkeypatch)
    opening_on = _opening(data, monkeypatch)
    monkeypatch.setenv(SETTING, "OFF")
    off = _assemble(data, monkeypatch)
    opening_off = _opening(data, monkeypatch)
    assert on.status is producer.ReferenceProducerStatus.READY
    assert on == off and on.preflight_sha256 == off.preflight_sha256 and on.state.state_sha256 == off.state.state_sha256
    assert opening_on == opening_off and opening_on[3] == ()
    assert {row.ticker for row in on.state.historical_volatility} == {"QQQ", "SPY"} and len(on.state.open_interest) == 4
    assert set_aside.REFERENCE_SET_ASIDE_EVENT not in capsys.readouterr().out


# ---------------------------------------------------------------------------------------------- HV / metrics
def test_window_name_without_bar_coverage_is_set_aside_and_comes_back(inputs, monkeypatch, capsys):
    data = inputs()
    clean = _assemble(data, monkeypatch)
    data.history["QQQ"] = _history_rows("QQQ", sessions=30)  # one final daily bar missing
    aside = _assemble(data, monkeypatch)
    # r206: BLOCKED with FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING (every name's window defers).
    assert aside.status is producer.ReferenceProducerStatus.READY and aside.reason_codes == ()
    state = aside.state
    assert state.underlyings == ("QQQ", "SPY")
    assert {row.ticker for row in state.historical_volatility} == {"SPY"}
    assert {row.ticker for row in state.equity_metrics} == {"SPY"}
    assert {row.ticker for row in state.valuation_inputs} == {"QQQ", "SPY"}  # the name keeps its valuation inputs
    row = _rows(aside, "HISTORICAL_VOLATILITY")["QQQ:HV20/HV30"]
    assert row.availability is ReferenceAvailability.UNAVAILABLE
    assert row.reason_codes == ("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING", "HV_INPUT_SET_ASIDE")
    assert set_aside.package_set_aside_codes("QQQ", ()) == ("HV_INPUT_SET_ASIDE",)
    assert set_aside.package_set_aside_codes("SPY", ()) == ()
    data.history["QQQ"] = _history_rows("QQQ")
    again = _assemble(data, monkeypatch)
    assert again == clean
    out = capsys.readouterr()
    lines = _lines(out.out)
    assert [line["action"] for line in lines] == ["SET_ASIDE", "RECOVERED"]
    assert lines[0]["hv_names"] == [{"ticker": "QQQ", "expiration": "HV", "reason_code": "HV_INPUT_SET_ASIDE",
                                     "cause": "FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING", "error_type": "",
                                     "error": ""}]
    assert lines[0]["names"] == ["QQQ"] and lines[0]["items"] == [] and "oi_items" not in lines[0]
    assert lines[1]["items"] == [{"ticker": "QQQ", "expiration": "HV"}]
    faults = _faults(out.err)
    assert [(row["kind"], row["action"]) for row in faults] == [
        ("MEMBER_SET_ASIDE", "HV_SET_ASIDE_FOR_PASS"), ("MEMBER_RECOVERED", "VALUED_AGAIN")]
    assert faults[0]["service"] == "options-window" and faults[0]["severity"] == "DEGRADED"


def test_window_name_without_bar_coverage_blocks_exactly_as_before_when_off(inputs, monkeypatch, capsys):
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=30)
    monkeypatch.setenv(SETTING, "OFF")
    off = _assemble(data, monkeypatch)
    assert off.status is producer.ReferenceProducerStatus.BLOCKED and off.state is None
    assert off.reason_codes == ("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",)
    assert _rows(off, "HISTORICAL_VOLATILITY")["QQQ:HV20/HV30"].reason_codes == (
        "FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",)
    assert set_aside.REFERENCE_SET_ASIDE_EVENT not in capsys.readouterr().out


@pytest.mark.parametrize("error", [ValueError("historical volatility bars contain a session gap"),
                                   TypeError("conversion from NoneType to Decimal is not supported"),
                                   ZeroDivisionError("division by zero")])
def test_window_hv_step_that_raises_is_set_aside_and_off_raises(inputs, monkeypatch, capsys, error):
    data = inputs()
    data.history_raises["SPY"] = error
    aside = _assemble(data, monkeypatch)
    assert aside.status is producer.ReferenceProducerStatus.READY
    assert {row.ticker for row in aside.state.historical_volatility} == {"QQQ"}
    row = _rows(aside, "HISTORICAL_VOLATILITY")["SPY:HV20/HV30"]
    assert row.reason_codes == ("HV_INPUT_INVALID", "HV_INPUT_SET_ASIDE")
    (line,) = _lines(capsys.readouterr().out)
    assert line["hv_names"][0]["cause"] == "HV_INPUT_INVALID"
    assert line["hv_names"][0]["error_type"] == type(error).__name__ and line["hv_names"][0]["error"] == str(error)
    monkeypatch.setenv(SETTING, "OFF")
    with pytest.raises(type(error), match=str(error)):
        _assemble(data, monkeypatch)


def test_a_real_session_gap_in_the_bars_is_set_aside(inputs, monkeypatch):
    data = inputs()
    data.history["SPY"] = _history_rows("SPY", gap_at=5)
    aside = _assemble(data, monkeypatch)
    assert aside.status is producer.ReferenceProducerStatus.READY
    assert _rows(aside, "HISTORICAL_VOLATILITY")["SPY:HV20/HV30"].reason_codes == (
        "FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING", "HV_INPUT_SET_ASIDE")


def test_activation_name_without_bar_coverage_no_longer_holds_the_session(inputs, monkeypatch, capsys):
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=29)
    volatility, valuations, metrics, missing = _opening(data, monkeypatch)
    assert missing == ()
    assert {row.ticker for row in volatility} == {"SPY"} and {row.ticker for row in metrics} == {"SPY"}
    assert {row.ticker for row in valuations} == {"QQQ", "SPY"}
    state = build_advanced_options_reference_state(
        reference_generation=3, session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL,
        reference_policy_sha256="f" * 64, data_membership_sha256=None, contract_scope_sha256="0" * 64,
        underlyings=data.names, open_interest=_assemble(inputs(), monkeypatch).state.open_interest,
        historical_volatility=volatility, valuation_inputs=valuations, equity_metrics=metrics)
    assert state.underlyings == ("QQQ", "SPY")
    (line,) = [line for line in _lines(capsys.readouterr().out) if line["stage"] == "SESSION_ACTIVATION"]
    assert line["hv_names"][0]["ticker"] == "QQQ"
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=29)
    monkeypatch.setenv(SETTING, "OFF")  # r206: every name waits (Retryable "opening reference inputs unavailable")
    assert _opening(data, monkeypatch) == ((), (), (), ("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",))


# ---------------------------------------------------------------------------------------------------- dated OI
def test_window_contract_without_dated_oi_is_set_aside(inputs, monkeypatch, capsys):
    data = inputs()
    clean = _assemble(data, monkeypatch)
    missing_id = data.contracts()[0].contract_id
    data.oi[missing_id] = []
    aside = _assemble(data, monkeypatch)
    assert aside.status is producer.ReferenceProducerStatus.READY
    assert missing_id not in {row.contract_id for row in aside.state.open_interest}
    assert len(aside.state.open_interest) == len(clean.state.open_interest) - 1
    assert _rows(aside, "DATED_OPEN_INTEREST")[str(missing_id)].reason_codes == ("DATED_OI_MISSING",
                                                                                 "OI_INPUT_SET_ASIDE")
    leg = SimpleNamespace(contract_id=missing_id, expiration_date=NEAR)
    assert set_aside.package_set_aside_codes("SPY", (leg,)) == ("OI_INPUT_SET_ASIDE",)
    (line,) = _lines(capsys.readouterr().out)
    assert line["oi_items"] == [{"ticker": "SPY", "expiration": f"OI:{missing_id}", "contract_id": str(missing_id),
                                 "reason_code": "OI_INPUT_SET_ASIDE", "cause": "DATED_OI_MISSING", "error_type": "",
                                 "error": ""}]
    monkeypatch.setenv(SETTING, "OFF")
    off = _assemble(data, monkeypatch)
    assert off.status is producer.ReferenceProducerStatus.BLOCKED and off.reason_codes == ("DATED_OI_MISSING",)


def test_window_contract_with_mismatched_oi_row_is_set_aside_and_off_raises(inputs, monkeypatch, capsys):
    data = inputs()
    contract_id = data.contracts()[2].contract_id  # QQQ near
    data.oi[contract_id] = [_Inputs._baseline(contract_id, 7, settlement_session=PRIOR - timedelta(days=1))]
    aside = _assemble(data, monkeypatch)
    assert aside.status is producer.ReferenceProducerStatus.READY
    assert contract_id not in {row.contract_id for row in aside.state.open_interest}
    assert _rows(aside, "DATED_OPEN_INTEREST")[str(contract_id)].reason_codes == (
        "DATED_OI_SCOPE_MISMATCH", "OI_INPUT_SET_ASIDE")
    out = capsys.readouterr()
    (line,) = _lines(out.out)
    assert line["oi_items"][0]["error"] == "dated OI scope, supersession, or clocks changed"
    assert [row["action"] for row in _faults(out.err)] == ["OI_SET_ASIDE_FOR_PASS"]
    monkeypatch.setenv(SETTING, "OFF")  # r206: the ValueError ends the role
    with pytest.raises(ValueError, match="^dated OI scope, supersession, or clocks changed$"):
        _assemble(data, monkeypatch)


def test_every_contract_without_oi_is_systemic(inputs, monkeypatch, capsys):
    data = inputs(("SPY",))
    for contract_id in data.oi:
        data.oi[contract_id] = []
    blocked = _assemble(data, monkeypatch)
    assert blocked.status is producer.ReferenceProducerStatus.BLOCKED
    assert blocked.reason_codes == ("DATED_OI_MISSING",)
    monkeypatch.setenv(SETTING, "OFF")
    assert _assemble(data, monkeypatch) == blocked
    assert [line["action"] for line in _lines(capsys.readouterr().out)] == ["SYSTEMIC_REFUSED"]


# -------------------------------------------------------------------------------------------- the shared valve
def test_mixed_causes_do_not_manufacture_a_raise(inputs, monkeypatch, capsys):
    data = inputs(TEN)  # limit max(1, 10 // 5) = 2
    data.history["AAPL"] = _history_rows("AAPL", sessions=30)   # HV
    data.oi[data.contracts()[2].contract_id] = []               # BAC OI
    within = _assemble(data, monkeypatch)
    assert within.status is producer.ReferenceProducerStatus.READY
    data.bad_expiry.add(("GOOGL", NEAR))                         # valuation, still a separate cause
    mixed = _assemble(data, monkeypatch)
    assert mixed.status is producer.ReferenceProducerStatus.READY
    lines = _lines(capsys.readouterr().out)
    assert [line["action"] for line in lines] == ["SET_ASIDE", "SET_ASIDE"]
    assert lines[1]["names"] == ["AAPL", "BAC", "GOOGL"] and lines[1]["systemic_limit"] == 2


def test_systemic_without_an_error_blocks_exactly_as_off(inputs, monkeypatch, capsys):
    data = inputs(TEN)
    for name in ("AAPL", "BAC", "GOOGL"):
        data.history[name] = _history_rows(name, sessions=30)
    on = _assemble(data, monkeypatch)
    monkeypatch.setenv(SETTING, "OFF")
    off = _assemble(data, monkeypatch)
    assert on == off and on.status is producer.ReferenceProducerStatus.BLOCKED
    assert [line["action"] for line in _lines(capsys.readouterr().out)] == ["SYSTEMIC_REFUSED"]


def test_every_name_without_hv_is_systemic_even_for_one_name(inputs, monkeypatch):
    data = inputs(("SPY",))
    data.history["SPY"] = _history_rows("SPY", sessions=30)
    assert _assemble(data, monkeypatch).status is producer.ReferenceProducerStatus.BLOCKED


# --------------------------------------------------------------------------------------- the changed state check
def test_state_accepts_a_name_without_hv_and_metrics_but_not_a_partial_set(inputs, monkeypatch):
    data = inputs()
    full = _assemble(data, monkeypatch).state
    common = dict(reference_generation=8, session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL,
                  reference_policy_sha256="f" * 64, data_membership_sha256="1" * 64, contract_scope_sha256="0" * 64,
                  underlyings=full.underlyings, open_interest=full.open_interest,
                  valuation_inputs=full.valuation_inputs)
    spy_hv = tuple(row for row in full.historical_volatility if row.ticker == "SPY")
    spy_metrics = tuple(row for row in full.equity_metrics if row.ticker == "SPY")
    state = build_advanced_options_reference_state(historical_volatility=spy_hv, equity_metrics=spy_metrics, **common)
    assert state.underlyings == ("QQQ", "SPY")
    with pytest.raises(ValueError, match="HV20/HV30 reference membership is incomplete"):
        build_advanced_options_reference_state(historical_volatility=spy_hv, equity_metrics=full.equity_metrics,
                                               **common)
    with pytest.raises(ValueError, match="causal equity metric membership is incomplete"):
        build_advanced_options_reference_state(historical_volatility=full.historical_volatility,
                                               equity_metrics=spy_metrics, **common)
    with pytest.raises(ValueError, match="HV20/HV30 reference membership is incomplete"):
        build_advanced_options_reference_state(historical_volatility=spy_hv[:1], equity_metrics=spy_metrics, **common)
    with pytest.raises(ValueError, match="reference state is incomplete"):
        build_advanced_options_reference_state(historical_volatility=(), equity_metrics=(), **common)


def test_a_direct_reader_call_keeps_r206_behaviour(inputs, monkeypatch):
    """Without an assembly's shared pass (a reader called on its own), HV / OI failures are as in r206."""
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=30)
    evidence = []
    volatility, metrics, missing = producer._load_bars_and_metrics(
        _Cursor(data), _plan(data), {name: (Decimal("100"), _security(name)) for name in data.names}, evidence)
    assert missing is True and {row.ticker for row in volatility} == {"SPY"}
    assert [row.reason_codes for row in evidence if row.member_kind == "HISTORICAL_VOLATILITY"
            and row.availability is ReferenceAvailability.UNAVAILABLE] == [("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",)]


# ------------------------------------------------------------- r209 review fix: the iso2 switch gates every new path
def _iso2(monkeypatch, value):
    """REALTIME_V3_REFERENCE_SET_ASIDE stays unset (= ON, as live); only the iso2 switch changes."""
    monkeypatch.delenv(SETTING, raising=False)
    if value is None:
        monkeypatch.delenv(ISO2, raising=False)
    else:
        monkeypatch.setenv(ISO2, value)


def _r208(data, monkeypatch, run=None):
    """r208's outcome for an HV / OI failure: the readers' r206 path (REFERENCE_SET_ASIDE=OFF gives it in r209 too,
    and only the valuation set-aside differs between the two, which these inputs never reach)."""
    monkeypatch.setenv(SETTING, "OFF")
    try:
        return (run or _assemble)(data, monkeypatch)
    finally:
        monkeypatch.delenv(SETTING, raising=False)


NOT_ON = [None, "OFF", "RECORD", "bogus"]


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_hv_coverage_short_blocks_as_r208(inputs, monkeypatch, capsys, iso2):
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=30)
    expected = _r208(data, monkeypatch)
    _iso2(monkeypatch, iso2)
    result = _assemble(data, monkeypatch)
    assert result == expected and result.preflight_sha256 == expected.preflight_sha256
    assert result.status is producer.ReferenceProducerStatus.BLOCKED and result.state is None
    assert result.reason_codes == ("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",)
    assert set_aside.pass_set_aside("WINDOW") == frozenset()
    lines = _lines(capsys.readouterr().out)
    if iso2 == "RECORD":
        (line,) = lines
        assert line["action"] == "WOULD_SET_ASIDE" and line["mode"] == "RECORD"
        assert [row["ticker"] for row in line["hv_names"]] == ["QQQ"]
    else:
        assert lines == []


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_hv_step_error_raises_as_r208(inputs, monkeypatch, capsys, iso2):
    data = inputs()
    data.history_raises["SPY"] = ZeroDivisionError("division by zero")
    _iso2(monkeypatch, iso2)
    with pytest.raises(ZeroDivisionError, match="^division by zero$"):
        _assemble(data, monkeypatch)
    lines = _lines(capsys.readouterr().out)
    if iso2 == "RECORD":  # the preview is written even though the assembly raised
        (line,) = lines
        assert line["hv_names"][0]["error_type"] == "ZeroDivisionError"
    else:
        assert lines == []


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_missing_oi_blocks_and_mismatched_oi_raises_as_r208(inputs, monkeypatch, iso2):
    data = inputs()
    missing_id = data.contracts()[0].contract_id
    data.oi[missing_id] = []
    expected = _r208(data, monkeypatch)
    _iso2(monkeypatch, iso2)
    result = _assemble(data, monkeypatch)
    assert result == expected and result.reason_codes == ("DATED_OI_MISSING",)
    assert result.status is producer.ReferenceProducerStatus.BLOCKED
    data = inputs()
    contract_id = data.contracts()[2].contract_id
    data.oi[contract_id] = [_Inputs._baseline(contract_id, 7, settlement_session=PRIOR - timedelta(days=1))]
    with pytest.raises(ValueError, match="^dated OI scope, supersession, or clocks changed$"):
        _assemble(data, monkeypatch)


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_activation_waits_as_r208(inputs, monkeypatch, iso2):
    data = inputs()
    data.history["QQQ"] = _history_rows("QQQ", sessions=29)
    _iso2(monkeypatch, iso2)
    assert _opening(data, monkeypatch) == ((), (), (), ("FINAL_ADJUSTED_DAILY_BAR_COVERAGE_MISSING",))


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_state_refuses_a_name_without_hv_as_r208(inputs, monkeypatch, iso2):
    data = inputs()
    full = _assemble(data, monkeypatch).state  # built with iso2 ON (autouse); clean, so identical either way
    _iso2(monkeypatch, iso2)
    with pytest.raises(ValueError, match="HV20/HV30 reference membership is incomplete"):
        build_advanced_options_reference_state(
            reference_generation=8, session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL,
            reference_policy_sha256="f" * 64, data_membership_sha256="1" * 64, contract_scope_sha256="0" * 64,
            underlyings=full.underlyings, open_interest=full.open_interest, valuation_inputs=full.valuation_inputs,
            historical_volatility=tuple(row for row in full.historical_volatility if row.ticker == "SPY"),
            equity_metrics=tuple(row for row in full.equity_metrics if row.ticker == "SPY"))


@pytest.mark.parametrize("iso2", NOT_ON)
def test_iso2_not_on_keeps_r208_valuation_set_aside(inputs, monkeypatch, capsys, iso2):
    """r205's valuation set-aside (REFERENCE_SET_ASIDE unset = ON in r208) is unchanged without the iso2 switch."""
    data = inputs(TEN)
    data.bad_expiry.add(("GOOGL", NEAR))
    _iso2(monkeypatch, iso2)
    result = _assemble(data, monkeypatch)
    assert result.status is producer.ReferenceProducerStatus.READY
    assert ("GOOGL", NEAR.isoformat()) in set_aside.pass_set_aside("WINDOW")
    lines = [line for line in _lines(capsys.readouterr().out) if line["action"] == "SET_ASIDE"]
    assert len(lines) == 1 and lines[0]["names"] == ["GOOGL"] and "hv_names" not in lines[0]
