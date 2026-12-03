"""r205 iso (Dec 3 2026): one ticker's bad reference value sets that expiry aside instead of stopping every name.

Dec 2 live: BAC's Dec 4 expiry could not be valued (dividend yield above one); the ValueError left the shared valuation
loop (`advanced_options_reference_producer._load_valuations`): the lifecycle retried the whole session activation and
the P8 window role crash-looped (36 restarts). These tests inject a ValueError for one (ticker, expiry) through the
real loop (real Treasury candidate preparation, real dividend coverage and valuation references) and check:
- the lifecycle activation (`load_opening_reference_inputs_cursor`, `_opening_reference_inputs`) and the P8 window
  (`assemble_advanced_options_reference_state_cursor`) continue without that expiry, READY, with the evidence row,
  the OPTIONS_REFERENCE_SET_ASIDE line and the MEMBER_SET_ASIDE fault;
- the next pass values it again (RECOVERED line, MEMBER_RECOVERED fault);
- the systemic valve (more than n // 5 names) raises the first error as before;
- REALTIME_V3_REFERENCE_SET_ASIDE=OFF raises exactly as before;
- a clean pass is identical with the switch ON or OFF (no line, same evidence, same state hash).
"""
from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest

from advanced_options_reference_support import (
    KNOWN,
    SESSION,
    VALID_UNTIL,
    equity_metrics,
    open_interest,
    valuation as fixture_valuation,
    volatility,
)
from options.model_inputs import RiskFreeRateObservation
from realtime import advanced_options_reference_producer as producer
from realtime import advanced_options_reference_set_aside as set_aside
from realtime.advanced_options_reference_state import ReferenceAvailability
from realtime.dividend_reference import DividendReferenceWindow

UTC = timezone.utc
NEAR = date(2026, 10, 23)
FAR = date(2026, 11, 20)  # the support fixtures' EXPIRATION
DEC2_NAMES = ("AAPL", "AMD", "AMZN", "APP", "AVGO", "BAC", "COIN", "CRM", "DELL", "GOOGL", "IWM", "LLY", "META", "MSFT",
              "MSTR", "MU", "NFLX", "NOW", "NVDA", "PLTR", "QQQ", "SNOW", "SPY", "TSLA", "WMT")
SETTING = set_aside.REFERENCE_SET_ASIDE_SETTING


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(SETTING, raising=False)
    set_aside._LAST_SET_ASIDE.clear()
    set_aside._PASS_SET_ASIDE.clear()
    set_aside._WINDOWS_REPORTED.clear()
    yield
    set_aside._LAST_SET_ASIDE.clear()
    set_aside._PASS_SET_ASIDE.clear()
    set_aside._WINDOWS_REPORTED.clear()


def _security(ticker):
    return uuid5(NAMESPACE_URL, f"r205-iso:{ticker}")


def _curve():
    rates = fixture_valuation()[0].rate_observations
    return tuple(
        RiskFreeRateObservation(
            rate_observation_id=row.observation_id, rate_date=row.rate_date, tenor_days=row.tenor_days,
            annual_rate=float(row.annual_rate), source=row.source, source_key=row.source_key,
            source_observed_at=row.observed_at, first_observed_at=row.received_at, availability_mode="LIVE_OBSERVED",
            replay_available_at=None, payload_sha256=row.payload_sha256)
        for row in rates
    ), rates[0].rate_date


def _dividend_window(_cursor, *, security_id, ticker, window_start, window_end, known_by):
    """`load_dividend_reference_cursor`: a checked window with no announced dividend (the real coverage adapter)."""
    return DividendReferenceWindow(
        security_id=security_id, ticker=ticker, window_start=window_start, window_end=window_end, known_by=known_by,
        status="KNOWN_NO_ANNOUNCED_DIVIDEND", coverage_id=uuid5(NAMESPACE_URL, f"r205-iso:coverage:{ticker}"),
        coverage_observed_at=KNOWN - timedelta(minutes=21), coverage_payload_sha256="5" * 64,
        response_sha256="6" * 64, checked_at=KNOWN - timedelta(minutes=20), future_coverage_complete=True)


def _scope(names, expiries=(NEAR, FAR)):
    contracts = tuple(
        SimpleNamespace(contract_ticker=f"O:{name}{expiry:%y%m%d}C00100000", underlyer=name, expiration_date=expiry)
        for name in names for expiry in expiries
    )
    plan = SimpleNamespace(
        control_plane=SimpleNamespace(
            session_date=SESSION,
            universe=SimpleNamespace(option_underlyings=tuple(names)),
            pins=SimpleNamespace(model_bundle_sha256="9" * 64, valuation_policy_sha256="a" * 64),
        ),
        enrollment=SimpleNamespace(activity_selection=SimpleNamespace(contracts=contracts)),
        known_at=KNOWN,
        valid_until=VALID_UNTIL,
        treasury_freshness_policy=producer._TREASURY_FRESHNESS_POLICY,
        dividend_maximum_age_seconds=86_400,
        model_version="black-scholes-merton-v1",
    )
    spots = {name: (Decimal("500"), _security(name)) for name in names}
    return plan, contracts, spots


@pytest.fixture
def inject(monkeypatch):
    """Real loop with a fake dividend reader; `bad` = {(ticker, expiry)} whose candidate raises ValueError."""
    bad: set[tuple[str, date]] = set()
    real = producer.prepare_expiration_valuation_candidate

    def candidate(**kwargs):
        ticker = kwargs["dividend_source_key"].split(":", 1)[0]
        if (ticker, kwargs["expiration_date"]) in bad:
            raise ValueError(f"injected: {ticker} {kwargs['expiration_date'].isoformat()} cannot be valued")
        return real(**kwargs)

    monkeypatch.setattr(producer, "load_dividend_reference_cursor", _dividend_window)
    monkeypatch.setattr(producer, "prepare_expiration_valuation_candidate", candidate)
    return bad


def _valuations(names, expiries=(NEAR, FAR)):
    plan, contracts, spots = _scope(names, expiries)
    curve, rate_date = _curve()
    evidence = []
    valuations, missing = producer._load_valuations(
        None, plan, tuple({"contract_ticker": row.contract_ticker} for row in contracts), spots, curve, rate_date,
        evidence)
    return valuations, missing, evidence, plan


def _lines(text, prefix):
    return [json.loads(line[len(prefix) + 1:]) for line in text.splitlines() if line.startswith(prefix + " ")]


def _faults(text):
    return [json.loads(line[len("FAULT "):]) for line in text.splitlines() if line.startswith("FAULT ")]


# ------------------------------------------------------------------------------------------------ the shared loop
def test_a_clean_pass_is_identical_on_and_off(inject, monkeypatch, capsys):
    on = _valuations(("BAC", "SPY"))
    monkeypatch.setenv(SETTING, "OFF")
    off = _valuations(("BAC", "SPY"))
    assert on[0] == off[0] and on[1] is off[1] is False and on[2] == off[2]
    assert [(row.member_kind, row.member_key, row.availability) for row in on[2]].count(
        ("VALUATION_MODEL_INPUT", "BAC:2026-10-23", ReferenceAvailability.AVAILABLE)) == 1
    assert len(on[0]) == 4
    out = capsys.readouterr()
    assert set_aside.REFERENCE_SET_ASIDE_EVENT not in out.out and "FAULT" not in out.err
    assert producer._result(SimpleNamespace(plan_sha256="1" * 64, plan_id=uuid4()), on[2], SimpleNamespace(
        state_id=uuid4(), state_sha256="2" * 64)).status is producer.ReferenceProducerStatus.READY


def test_one_bad_expiry_is_set_aside_and_every_other_item_continues(inject, capsys):
    inject.add(("BAC", NEAR))
    valuations, missing, evidence, plan = _valuations(("BAC", "SPY"))
    assert missing is False
    assert sorted((row.ticker, row.expiration_date) for row in valuations) == [
        ("BAC", FAR), ("SPY", NEAR), ("SPY", FAR)]
    (row,) = [row for row in evidence if row.availability is ReferenceAvailability.UNAVAILABLE]
    assert (row.member_kind, row.member_key, row.reason_codes) == (
        "VALUATION_MODEL_INPUT", "BAC:2026-10-23", ("VALUATION_INPUT_SET_ASIDE",))
    assert producer._accepted_unavailable_metric(row)
    result = producer._result(SimpleNamespace(plan_sha256="1" * 64, plan_id=uuid4()), evidence,
                              SimpleNamespace(state_id=uuid4(), state_sha256="2" * 64))
    assert result.status is producer.ReferenceProducerStatus.READY and result.reason_codes == ()
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "SET_ASIDE" and line["stage"] == "WINDOW" and line["names"] == ["BAC"]
    assert line["items"] == [{"ticker": "BAC", "expiration": "2026-10-23", "reason_code": "VALUATION_INPUT_SET_ASIDE",
                              "error_type": "ValueError", "error": "injected: BAC 2026-10-23 cannot be valued"}]
    assert line["whole_names"] == [] and line["underlyings"] == 2 and line["systemic_limit"] == 1
    (fault,) = _faults(out.err)
    assert fault["kind"] == "MEMBER_SET_ASIDE" and fault["service"] == "options-window"
    assert fault["context"]["ticker"] == "BAC" and fault["context"]["expiration"] == "2026-10-23"
    assert set_aside.pass_set_aside() == frozenset({("BAC", "2026-10-23")})


def test_the_next_pass_values_it_again(inject, capsys):
    inject.add(("BAC", NEAR))
    _valuations(("BAC", "SPY"))
    capsys.readouterr()
    inject.clear()  # the next window: the input is valid again
    valuations, missing, evidence, _plan = _valuations(("BAC", "SPY"))
    assert missing is False and len(valuations) == 4
    assert all(row.availability is ReferenceAvailability.AVAILABLE for row in evidence)
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "RECOVERED" and line["items"] == [{"ticker": "BAC", "expiration": "2026-10-23"}]
    (fault,) = _faults(out.err)
    assert fault["kind"] == "MEMBER_RECOVERED" and fault["severity"] == "RECOVERED"
    assert set_aside.pass_set_aside() == frozenset()
    _valuations(("BAC", "SPY"))  # and only once
    assert _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE") == []


def test_the_kill_switch_raises_exactly_as_before(inject, monkeypatch, capsys):
    inject.add(("BAC", NEAR))
    monkeypatch.setenv(SETTING, "off")
    with pytest.raises(ValueError, match=r"^injected: BAC 2026-10-23 cannot be valued$"):
        _valuations(("BAC", "SPY"))
    out = capsys.readouterr()
    assert set_aside.REFERENCE_SET_ASIDE_EVENT not in out.out and "FAULT" not in out.err


def test_the_switch_is_on_when_unset_blank_or_unknown(capsys):
    assert set_aside.reference_set_aside_mode({}) == "ON"
    assert set_aside.reference_set_aside_mode({SETTING: " "}) == "ON"
    assert set_aside.reference_set_aside_mode({SETTING: "on"}) == "ON"
    assert set_aside.reference_set_aside_mode({SETTING: " Off "}) == "OFF"
    assert set_aside.reference_set_aside_mode({SETTING: "RECORD"}) == "ON"  # a typo never stops a role
    (line,) = _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE_SETTING")
    assert line == {"mode": "ON", "refused": "RECORD", "setting": SETTING}


def test_the_systemic_valve(inject, capsys):
    assert [set_aside.systemic_limit(n) for n in (1, 4, 5, 9, 10, 24, 25, 50)] == [1, 1, 1, 1, 2, 4, 5, 10]
    inject.update((name, NEAR) for name in DEC2_NAMES[:5])  # 5 of 25: set aside
    valuations, missing, _evidence, _plan = _valuations(DEC2_NAMES)
    assert missing is False and len(valuations) == 45
    assert _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE")[0]["names"] == list(DEC2_NAMES[:5])
    inject.add((DEC2_NAMES[5], FAR))  # 6 of 25: systemic, the first error raises as OFF would
    with pytest.raises(ValueError, match=r"^injected: AAPL 2026-10-23 cannot be valued$"):
        _valuations(DEC2_NAMES)
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "SYSTEMIC_REFUSED" and len(line["names"]) == 6 and line["systemic_limit"] == 5
    assert [fault["kind"] for fault in _faults(out.err)] == ["REFERENCE_SET_ASIDE_SYSTEMIC"]
    assert set_aside.pass_set_aside() == frozenset()


def _unavailable_window(names):
    def window(cursor, **kwargs):
        if kwargs["ticker"] in names:
            return DividendReferenceWindow(
                security_id=kwargs["security_id"], ticker=kwargs["ticker"], window_start=kwargs["window_start"],
                window_end=kwargs["window_end"], known_by=kwargs["known_by"], status="UNAVAILABLE",
                reason_codes=("EXACT_DIVIDEND_COVERAGE_UNAVAILABLE",))
        return _dividend_window(cursor, **kwargs)
    return window


def _ready(evidence):
    return producer._result(SimpleNamespace(plan_sha256="1" * 64, plan_id=uuid4()), evidence,
                            SimpleNamespace(state_id=uuid4(), state_sha256="2" * 64))


def test_a_name_with_no_valid_expiry_is_set_aside_whole(inject, capsys):
    """Every expiry of BAC fails: BAC has no valuation input this pass (accepted `BAC:ALL` row); SPY continues."""
    inject.update({("BAC", NEAR), ("BAC", FAR)})
    valuations, missing, evidence, plan = _valuations(("BAC", "SPY"))
    assert missing is False and {row.ticker for row in valuations} == {"SPY"}
    unavailable = sorted((row.member_key, row.reason_codes) for row in evidence
                         if row.availability is ReferenceAvailability.UNAVAILABLE)
    assert unavailable == [("BAC:2026-10-23", ("VALUATION_INPUT_SET_ASIDE",)),
                           ("BAC:2026-11-20", ("VALUATION_INPUT_SET_ASIDE",)),
                           ("BAC:ALL", ("VALUATION_INPUT_SET_ASIDE",))]
    result = _ready(evidence)
    assert result.status is producer.ReferenceProducerStatus.READY and result.reason_codes == ()
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "SET_ASIDE" and line["names"] == ["BAC"]
    assert line["whole_names"][0]["ticker"] == "BAC" and line["whole_names"][0]["cause"] == "EVERY_EXPIRY"
    assert [fault["action"] for fault in _faults(out.err)] == [
        "SET_ASIDE_FOR_PASS", "SET_ASIDE_FOR_PASS", "NAME_SET_ASIDE_FOR_PASS"]
    legs = (SimpleNamespace(expiration_date=FAR),)
    assert set_aside.package_set_aside_codes("BAC", legs) == ("VALUATION_INPUT_SET_ASIDE",)
    inject.clear()
    _valuations(("BAC", "SPY"))
    recovered = _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert [line["action"] for line in recovered] == ["RECOVERED"]
    assert {(item["ticker"], item["expiration"]) for item in recovered[0]["items"]} == {
        ("BAC", "2026-10-23"), ("BAC", "2026-11-20"), ("BAC", "ALL")}


def test_a_dividend_window_that_raises_sets_its_name_aside(inject, monkeypatch, capsys):
    def window(cursor, **kwargs):
        if kwargs["ticker"] == "BAC":
            raise ValueError("Dividend reference window identity or dates are invalid")
        return _dividend_window(cursor, **kwargs)

    monkeypatch.setattr(producer, "load_dividend_reference_cursor", window)
    valuations, missing, evidence, _plan = _valuations(("BAC", "SPY"))
    assert missing is False and {row.ticker for row in valuations} == {"SPY"}
    assert [(row.member_key, row.reason_codes) for row in evidence
            if row.availability is ReferenceAvailability.UNAVAILABLE] == [("BAC:ALL", ("VALUATION_INPUT_SET_ASIDE",))]
    assert _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE")[0]["whole_names"][0]["cause"] == (
        "DIVIDEND_WINDOW")
    monkeypatch.setenv(SETTING, "OFF")
    with pytest.raises(ValueError, match="Dividend reference window identity"):
        _valuations(("BAC", "SPY"))


def test_dividend_coverage_unavailable_for_one_name_no_longer_blocks_every_name(inject, monkeypatch, capsys):
    monkeypatch.setattr(producer, "load_dividend_reference_cursor", _unavailable_window({"BAC"}))
    valuations, missing, evidence, _plan = _valuations(("BAC", "SPY"))
    assert missing is False and {row.ticker for row in valuations} == {"SPY"}
    (row,) = [row for row in evidence if row.availability is ReferenceAvailability.UNAVAILABLE]
    assert (row.member_kind, row.member_key) == ("DIVIDEND_COVERAGE", "BAC")
    assert row.reason_codes == ("EXACT_DIVIDEND_COVERAGE_UNAVAILABLE", "VALUATION_INPUT_SET_ASIDE")
    assert _ready(evidence).status is producer.ReferenceProducerStatus.READY
    line = _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE")[0]
    assert line["whole_names"] == [{"ticker": "BAC", "expiration": "ALL", "reason_code": "VALUATION_INPUT_SET_ASIDE",
                                    "cause": "DIVIDEND_COVERAGE_UNAVAILABLE", "error_type": "",
                                    "error": "EXACT_DIVIDEND_COVERAGE_UNAVAILABLE"}]
    # OFF: the name is missing and every name waits, exactly as before (the row as before, no line)
    monkeypatch.setenv(SETTING, "OFF")
    valuations_off, missing_off, evidence_off, _plan = _valuations(("BAC", "SPY"))
    assert missing_off is True and valuations_off == valuations
    (row_off,) = [row for row in evidence_off if row.availability is ReferenceAvailability.UNAVAILABLE]
    assert row_off.reason_codes == ("EXACT_DIVIDEND_COVERAGE_UNAVAILABLE",)
    assert _ready(evidence_off).reason_codes == ("EXACT_DIVIDEND_COVERAGE_UNAVAILABLE",)
    assert "OPTIONS_REFERENCE_SET_ASIDE" not in capsys.readouterr().out


def test_systemic_without_an_error_blocks_exactly_as_before(inject, monkeypatch, capsys):
    """Coverage unavailable for 6 of 25 names (a refresh that did not run): nothing set aside, the rows and `missing`
    are today's, one SYSTEMIC_REFUSED line."""
    monkeypatch.setattr(producer, "load_dividend_reference_cursor", _unavailable_window(set(DEC2_NAMES[:6])))
    on = _valuations(DEC2_NAMES)
    out = capsys.readouterr()
    monkeypatch.setenv(SETTING, "OFF")
    off = _valuations(DEC2_NAMES)
    assert on[1] is off[1] is True and on[0] == off[0] and sorted(on[2], key=repr) == sorted(off[2], key=repr)
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "SYSTEMIC_REFUSED" and len(line["names"]) == 6
    assert [(fault["kind"], fault["action"]) for fault in _faults(out.err)] == [
        ("REFERENCE_SET_ASIDE_SYSTEMIC", "BLOCKED_AS_BEFORE")]


def test_every_name_failing_is_systemic(inject):
    inject.update({("BAC", NEAR), ("BAC", FAR), ("SPY", FAR)})  # 2 of 2 names (> max(1, 2 // 5))
    with pytest.raises(ValueError, match=r"^injected: BAC 2026-10-23 cannot be valued$"):
        _valuations(("BAC", "SPY"))
    inject.clear()
    inject.update({("SPY", NEAR), ("SPY", FAR)})  # the only name without any valuation input
    with pytest.raises(ValueError, match=r"^injected: SPY 2026-10-23 cannot be valued$"):
        _valuations(("SPY",))
    inject.discard(("SPY", FAR))  # one expiry of the only name: set aside, the name keeps its other expiry
    valuations, missing, _evidence, _plan = _valuations(("SPY",))
    assert missing is False and [(row.ticker, row.expiration_date) for row in valuations] == [("SPY", FAR)]


def test_the_state_accepts_a_name_without_valuation_inputs_but_not_none_at_all():
    from realtime.advanced_options_reference_state import build_advanced_options_reference_state

    hv, metrics = _second_name("QQQ")
    common = dict(reference_generation=7, session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL,
                  reference_policy_sha256="f" * 64, data_membership_sha256="1" * 64, contract_scope_sha256="0" * 64,
                  underlyings=("SPY", "QQQ"), open_interest=open_interest(),
                  historical_volatility=volatility() + hv, equity_metrics=equity_metrics() + metrics)
    state = build_advanced_options_reference_state(valuation_inputs=fixture_valuation(), **common)
    assert state.underlyings == ("QQQ", "SPY") and {row.ticker for row in state.valuation_inputs} == {"SPY"}
    with pytest.raises(ValueError, match="reference state is incomplete"):
        build_advanced_options_reference_state(valuation_inputs=(), **common)
    with pytest.raises(ValueError, match="HV20/HV30 reference membership is incomplete"):
        build_advanced_options_reference_state(**{**common, "historical_volatility": volatility()},
                                               valuation_inputs=fixture_valuation())


def _second_name(ticker):
    """HV20 / HV30 and the metrics of a second name (the support fixtures' SPY rows under another ticker)."""
    from realtime.advanced_options_reference_state import build_historical_volatility_fact
    from advanced_options_reference_support import SECURITY, adjusted_bars

    bars = tuple(replace(row, ticker=ticker) for row in adjusted_bars())
    cutoff = bars[-1].market_close_at
    hv = tuple(build_historical_volatility_fact(security_id=SECURITY, ticker=ticker, window_sessions=window,
                                                market_cutoff=cutoff, known_at=KNOWN, bars=bars[-(window + 1):])
               for window in (20, 30))
    return hv, tuple(replace(row, ticker=ticker) for row in equity_metrics())


# ------------------------------------------------------------------------------------------ lifecycle activation
def _opening(names, monkeypatch):
    curve, rate_date = _curve()
    monkeypatch.setattr(producer, "_load_treasury_curve", lambda *_args: (curve, rate_date))
    monkeypatch.setattr(producer, "_load_bars_and_metrics", lambda *_args: (("hv",), ("metric",), False))
    plan, contracts, spots = _scope(names)
    return producer.load_opening_reference_inputs_cursor(
        None, session_date=SESSION, known_at=KNOWN, valid_until=VALID_UNTIL, underlyings=tuple(names),
        contracts=contracts, spots=spots, history_cohort_id=uuid4(), model_bundle_sha256="9" * 64,
        valuation_policy_sha256="a" * 64)


def test_lifecycle_activation_continues_without_the_bad_expiry(inject, monkeypatch, capsys):
    inject.add(("BAC", NEAR))
    volatility_rows, valuations, metrics, missing = _opening(("BAC", "SPY"), monkeypatch)
    assert missing == () and volatility_rows == ("hv",) and metrics == ("metric",)
    assert sorted((row.ticker, row.expiration_date) for row in valuations) == [("BAC", FAR), ("SPY", NEAR), ("SPY", FAR)]
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["stage"] == "SESSION_ACTIVATION" and line["names"] == ["BAC"]
    assert _faults(out.err)[0]["service"] == "options-lifecycle"


def test_lifecycle_whole_name_failure_no_longer_retries_the_session(inject, monkeypatch):
    inject.update({("BAC", NEAR), ("BAC", FAR)})
    volatility_rows, valuations, metrics, missing = _opening(("BAC", "SPY"), monkeypatch)
    assert missing == () and {row.ticker for row in valuations} == {"SPY"}
    monkeypatch.setenv(SETTING, "OFF")
    with pytest.raises(ValueError, match=r"^injected: BAC 2026-10-23 cannot be valued$"):
        _opening(("BAC", "SPY"), monkeypatch)


class _OpeningCursor:
    def __init__(self, names):
        self.names = names
        self.connection = self

    def execute(self, *_args):
        pass

    def fetchall(self):
        return [(name, str(_security(name))) for name in self.names]

    def cursor(self, **_kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


def _activation(names, monkeypatch):
    from realtime.advanced_options_automatic_preparation import PostgresAutomaticOptionsPreparationExecutor

    curve, rate_date = _curve()
    monkeypatch.setattr(producer, "_load_treasury_curve", lambda *_args: (curve, rate_date))
    monkeypatch.setattr(producer, "_load_bars_and_metrics", lambda *_args: (("hv",), ("metric",), False))
    _plan, contracts, _spots = _scope(names)
    admission = SimpleNamespace(contracts=tuple(
        SimpleNamespace(contract_ticker=row.contract_ticker, underlyer=row.underlyer,
                        expiration_date=row.expiration_date, spot=Decimal("500"))
        for row in contracts))
    claim = SimpleNamespace(revision_id=uuid4(), option_underlyings=tuple(names), session_date=SESSION)
    return PostgresAutomaticOptionsPreparationExecutor._opening_reference_inputs(
        None, _OpeningCursor(names), claim, admission=admission, known_at=KNOWN, hard_stop=VALID_UNTIL,
        history_source_cohort_id=uuid4())


def test_session_activation_step_is_not_retried_for_one_expiry(inject, monkeypatch, capsys):
    from realtime.advanced_options_lifecycle import AdvancedOptionsPreparationRetryable

    inject.add(("BAC", NEAR))
    _volatility, valuations, _metrics = _activation(("BAC", "SPY"), monkeypatch)
    assert ("BAC", NEAR) not in {(row.ticker, row.expiration_date) for row in valuations} and len(valuations) == 3
    monkeypatch.setenv(SETTING, "OFF")  # today: the whole session retries
    with pytest.raises(AdvancedOptionsPreparationRetryable,
                       match="^opening reference inputs rejected: injected: BAC 2026-10-23 cannot be valued$"):
        _activation(("BAC", "SPY"), monkeypatch)


# --------------------------------------------------------------------------------------------------- P8 window
def _window_plan(names):
    plan, contracts, spots = _scope(names)
    return replace_namespace(
        plan, plan_id=UUID("12345678-1234-5678-1234-567812345678"), plan_sha256="1" * 64, reference_generation=7, data_membership_sha256="1" * 64,
        contract_scope=SimpleNamespace(sha256="0" * 64), reference_policy_sha256="f" * 64,
        source_clocks_sha256="e" * 64), contracts, spots


def replace_namespace(namespace, **fields):
    return SimpleNamespace(**{**vars(namespace), **fields})


class _GenerationCursor:
    def execute(self, *_args):
        pass

    def fetchone(self):
        return None


def _assemble(monkeypatch, *, expiries=(NEAR, FAR), names=("SPY",)):
    """The window's reference assembly (the support fixtures' HV / OI / metrics; QQQ = SPY's rows renamed), real
    state build."""
    plan, contracts, spots = _window_plan(names)
    plan.enrollment.activity_selection.contracts = tuple(
        SimpleNamespace(contract_ticker=f"O:{name}{expiry:%y%m%d}C00100000", underlyer=name, expiration_date=expiry)
        for name in names for expiry in expiries)
    curve, rate_date = _curve()
    security = fixture_valuation()[0].security_id
    hv, metrics = volatility(), equity_metrics()
    for name in names:
        if name != "SPY":
            more_hv, more_metrics = _second_name(name)
            hv, metrics = hv + more_hv, metrics + more_metrics
    monkeypatch.setattr(producer, "_validate_plan", lambda _plan: None)
    monkeypatch.setattr(producer, "_load_active_scope", lambda *_args: tuple(
        {"contract_ticker": row.contract_ticker} for row in plan.enrollment.activity_selection.contracts))
    monkeypatch.setattr(producer, "_load_open_interest", lambda *_args: (open_interest(), False))
    monkeypatch.setattr(producer, "_load_treasury_curve", lambda *_args: (curve, rate_date))
    monkeypatch.setattr(producer, "_load_discovery_spots", lambda *_args: {
        name: (Decimal("500"), security) for name in names})
    monkeypatch.setattr(producer, "_load_bars_and_metrics", lambda *_args: (hv, metrics, False))
    return producer.assemble_advanced_options_reference_state_cursor(_GenerationCursor(), plan)


def test_p8_window_reference_is_ready_without_the_bad_expiry_and_comes_back(inject, monkeypatch, capsys):
    clean = _assemble(monkeypatch)
    assert clean.status is producer.ReferenceProducerStatus.READY
    assert [row.expiration_date for row in clean.state.valuation_inputs] == [NEAR, FAR]
    inject.add(("SPY", NEAR))
    aside = _assemble(monkeypatch)
    # The role used to end here (P8_ROLE_FAILED); now the window's state is READY with the other expiry.
    assert aside.status is producer.ReferenceProducerStatus.READY and aside.reason_codes == ()
    assert [row.expiration_date for row in aside.state.valuation_inputs] == [FAR]
    assert aside.state.state_sha256 != clean.state.state_sha256
    assert producer.PostgresAdvancedOptionsReferenceProducer._ready(None, aside) is aside
    assert ("VALUATION_MODEL_INPUT", "SPY:2026-10-23", ReferenceAvailability.UNAVAILABLE) in {
        (row.member_kind, row.member_key, row.availability) for row in aside.evidence}
    inject.clear()
    again = _assemble(monkeypatch)
    assert again.state.state_sha256 == clean.state.state_sha256 and again.evidence == clean.evidence
    lines = _lines(capsys.readouterr().out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert [line["action"] for line in lines] == ["SET_ASIDE", "RECOVERED"]


def test_p8_window_clean_reference_is_identical_on_and_off(inject, monkeypatch, capsys):
    on = _assemble(monkeypatch)
    monkeypatch.setenv(SETTING, "OFF")
    off = _assemble(monkeypatch)
    assert on == off and on.preflight_sha256 == off.preflight_sha256
    assert on.state.state_sha256 == off.state.state_sha256
    assert set_aside.REFERENCE_SET_ASIDE_EVENT not in capsys.readouterr().out


def test_p8_window_name_with_no_valid_expiry_is_set_aside_and_the_window_continues(inject, monkeypatch, capsys):
    clean = _assemble(monkeypatch, names=("SPY", "QQQ"))
    assert clean.status is producer.ReferenceProducerStatus.READY
    inject.update({("QQQ", NEAR), ("QQQ", FAR)})
    aside = _assemble(monkeypatch, names=("SPY", "QQQ"))
    assert aside.status is producer.ReferenceProducerStatus.READY and aside.reason_codes == ()
    assert aside.state.underlyings == ("QQQ", "SPY")
    assert {(row.ticker, row.expiration_date) for row in aside.state.valuation_inputs} == {("SPY", NEAR), ("SPY", FAR)}
    inject.clear()
    assert _assemble(monkeypatch, names=("SPY", "QQQ")).state.state_sha256 == clean.state.state_sha256


def test_p8_window_blocked_reference_defers_instead_of_ending_the_role(inject, monkeypatch, capsys):
    """Every name's dividend coverage unavailable (systemic, nothing raised): BLOCKED as before; the window loop now
    defers the attempt (line + fault once per window) instead of ending the role; OFF raises as before."""
    monkeypatch.setattr(producer, "load_dividend_reference_cursor", _unavailable_window({"SPY"}))
    blocked = _assemble(monkeypatch)
    assert blocked.status is producer.ReferenceProducerStatus.BLOCKED and blocked.state is None
    assert blocked.reason_codes == ("EXACT_DIVIDEND_COVERAGE_UNAVAILABLE",)
    error = producer.AdvancedOptionsReferencePreflightBlocked(blocked)
    capsys.readouterr()
    deferred = set_aside.window_reference_blocked("window-1", error)
    assert deferred == {"status": "DEFERRED", "reason_codes": ["EXACT_DIVIDEND_COVERAGE_UNAVAILABLE"]}
    assert set_aside.window_reference_blocked("window-1", error) == deferred  # reported once per window
    out = capsys.readouterr()
    (line,) = _lines(out.out, "OPTIONS_REFERENCE_SET_ASIDE")
    assert line["action"] == "WINDOW_DEFERRED" and line["window_id"] == "window-1"
    assert line["unavailable"] == ["DIVIDEND_COVERAGE:SPY:EXACT_DIVIDEND_COVERAGE_UNAVAILABLE"]
    assert [fault["kind"] for fault in _faults(out.err)] == ["REFERENCE_BLOCKED"]
    monkeypatch.setenv(SETTING, "OFF")
    assert set_aside.window_reference_blocked("window-2", error) is None  # the loop raises as before


def test_the_window_loop_defers_a_blocked_reference_before_any_valueerror_handler():
    source = (Path(producer.__file__).parent / "advanced_options_p8_roles.py").read_text(encoding="utf-8")
    hook = source.index("except AdvancedOptionsReferencePreflightBlocked as error:")
    assert source.index("deferred = window_reference_blocked(window_key, error)", hook) < source.index(
        "except AdvancedOptionsWindowRetryDiverged as error:", hook) < source.index("except ValueError as error:", hook)
    block = source[hook:source.index("except AdvancedOptionsWindowRetryDiverged as error:", hook)]
    assert "if deferred is None:\n                        raise" in block and "blocked = True" in block


def test_package_lane_code_only_for_a_set_aside_leg(inject, capsys):
    legs = (SimpleNamespace(expiration_date=NEAR), SimpleNamespace(expiration_date=FAR))
    assert set_aside.package_set_aside_codes("BAC", legs) == ()
    inject.add(("BAC", NEAR))
    _valuations(("BAC", "SPY"))
    assert set_aside.package_set_aside_codes("BAC", legs) == ("VALUATION_INPUT_SET_ASIDE",)
    assert set_aside.package_set_aside_codes("BAC", legs[1:]) == ()
    assert set_aside.package_set_aside_codes("SPY", legs) == ()
    inject.clear()
    _valuations(("BAC", "SPY"))
    assert set_aside.package_set_aside_codes("BAC", legs) == ()
