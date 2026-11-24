"""G106 item 5 (Nov 23): `REALTIME_V3_ALERT_LEG_MARKET_DATA`, the day volume and open interest of each alert leg from the
window's contract facts (`realtime/advanced_options_alert_leg_market_data.py`)."""
from __future__ import annotations

import inspect
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

import realtime.advanced_options_alert_leg_market_data as legdata
from realtime.advanced_options_alert_leg_market_data import (
    ALERT_LEG_MARKET_DATA_FAILED_EVENT,
    ALERT_LEG_MARKET_DATA_RECORD_EVENT,
    ALERT_LEG_MARKET_DATA_SETTING,
    AlertLegMarketDataMode,
    apply_alert_leg_market_data,
    alert_leg_market_data_mode,
    leg_market_data_updates,
    prepare_alert_leg_market_data,
)
from realtime.contracts import canonical_json, canonical_sha256


def _f0dte_evaluation():
    import test_f0dte

    return test_f0dte._on_evaluation()


def _fact(contract_id, ticker, *, volume=20000, baseline="SESSION_COMPLETE", interest=1500):
    return {"contract_id": contract_id, "contract_ticker": ticker, "underlyer": "SPY", "day_volume": volume,
            "baseline_kind": baseline, "open_interest": interest, "spot": "680", "mark": "1.02", "bid": "1.00",
            "ask": "1.04"}


class _Cycle:
    """The test cycle with this test's evaluations (the page builder reads only what it names)."""

    def __init__(self, base, evaluations):
        self._base, self.evaluations = base, evaluations

    def __getattr__(self, name):
        return getattr(self._base, name)


def _pages(monkeypatch, value, *, facts=None, evaluation=None):
    from test_advanced_options_projection import _cycle

    from realtime.advanced_options_projection import AdvancedOptionsPageSource, _build_advanced_options_page_payloads

    control, cycle = _cycle()
    evaluation = evaluation or _f0dte_evaluation()
    row = SimpleNamespace(**vars(evaluation), payload_sha256="0" * 64)
    leg = evaluation.package.legs[0]
    facts = (_fact(leg.contract_id, leg.contract_ticker),) if facts is None else facts
    if value is None:
        monkeypatch.delenv(ALERT_LEG_MARKET_DATA_SETTING, raising=False)
    else:
        monkeypatch.setenv(ALERT_LEG_MARKET_DATA_SETTING, value)
    return _build_advanced_options_page_payloads(
        control_plane=control, cycle=_Cycle(cycle, (row,)), generated_at=cycle.receipt.cutoff,
        page_source=AdvancedOptionsPageSource(contract_facts=facts))


# --- the switch ---------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    for value in (None, "", "  ", "off", "OFF"):
        environ = {} if value is None else {ALERT_LEG_MARKET_DATA_SETTING: value}
        assert alert_leg_market_data_mode(environ) is AlertLegMarketDataMode.OFF
    assert alert_leg_market_data_mode({ALERT_LEG_MARKET_DATA_SETTING: " on "}) is AlertLegMarketDataMode.ON
    for value in ("RECORD", "YES", "1"):
        with pytest.raises(ValueError, match=ALERT_LEG_MARKET_DATA_SETTING):
            alert_leg_market_data_mode({ALERT_LEG_MARKET_DATA_SETTING: value})
    assert prepare_alert_leg_market_data({}) is AlertLegMarketDataMode.OFF
    with pytest.raises(ValueError, match=ALERT_LEG_MARKET_DATA_SETTING):
        prepare_alert_leg_market_data({ALERT_LEG_MARKET_DATA_SETTING: "RECORD"})


def test_window_service_refuses_to_start_with_an_invalid_value(monkeypatch):
    from realtime.advanced_options_service import AdvancedOptionsProcessKind
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    kind = AdvancedOptionsProcessKind.WINDOW.value
    monkeypatch.setenv(ALERT_LEG_MARKET_DATA_SETTING, "RECORD")
    with pytest.raises(ValueError, match=ALERT_LEG_MARKET_DATA_SETTING):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])
    monkeypatch.setenv(ALERT_LEG_MARKET_DATA_SETTING, "ON")
    with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
        cli._docker_service_main(["--docker-service-kind", kind, "--continuous"])


def test_the_page_builder_runs_the_step_on_its_run_rows_before_the_alerts_page():
    from realtime import advanced_options_projection as projection

    source = inspect.getsource(projection._build_advanced_options_page_payloads)
    assert "apply_alert_leg_market_data(run_rows, facts_by_contract, cutoff=generated_at)" in source
    assert source.index("run_rows = _one_alert_per_contract(") < source.index("apply_alert_leg_market_data(")
    assert source.index("apply_alert_leg_market_data(") < source.index('"alert_rows": run_rows')


# --- OFF: byte for byte -------------------------------------------------------------------------------------------------

def test_off_leaves_every_page_byte_identical_and_logs_nothing(monkeypatch, capsys):
    capsys.readouterr()
    monkeypatch.setattr(legdata, "apply_alert_leg_market_data", lambda *args, **kwargs: None)
    without_step = [canonical_json(page) for page in _pages(monkeypatch, None)]
    monkeypatch.undo()
    capsys.readouterr()
    for value in (None, "", "OFF", "off"):
        assert [canonical_json(page) for page in _pages(monkeypatch, value)] == without_step
        assert ALERT_LEG_MARKET_DATA_RECORD_EVENT not in capsys.readouterr().err
    legs = json.loads(without_step[2])["alert_rows"][0]["original_package"]["legs"]
    assert all("day_volume" not in leg and "open_interest" not in leg for leg in legs)


def test_off_changes_nothing_and_never_reads_the_facts():
    class Untouchable(dict):
        def get(self, *args, **kwargs):
            raise AssertionError("FACTS_READ")

    rows = [{"original_package": {"legs": [{"contract_id": 1}]}}]
    before = deepcopy(rows)
    for environ in ({}, {ALERT_LEG_MARKET_DATA_SETTING: "OFF"}):
        assert apply_alert_leg_market_data(rows, Untouchable(), cutoff=None, environ=environ,
                                           emit=lambda *_: pytest.fail("logged")) is None
    assert rows == before


# --- ON -----------------------------------------------------------------------------------------------------------------

def test_on_adds_volume_and_open_interest_to_the_alert_legs_only(monkeypatch, capsys):
    evaluation = _f0dte_evaluation()
    package_before = canonical_sha256(evaluation.package)
    payload_before = canonical_json(evaluation.payload)
    off = _pages(monkeypatch, "OFF", evaluation=evaluation)
    capsys.readouterr()
    on = _pages(monkeypatch, "ON", evaluation=evaluation)
    line = capsys.readouterr().err
    flow_off, screener_off, alerts_off = off
    flow_on, screener_on, alerts_on = on
    # The Flow and Screener pages, the evaluation rows, the candidate details and the page scope are unchanged.
    assert canonical_json(flow_on) == canonical_json(flow_off)
    assert canonical_json(screener_on) == canonical_json(screener_off)
    for key in ("evaluation_rows", "candidate_details", "scope_sha256", "run", "lanes"):
        assert canonical_json(alerts_on[key]) == canonical_json(alerts_off[key]), key
    # Only the legs of the alert rows differ, by the four added keys.
    (row_on,), (row_off,) = alerts_on["alert_rows"], alerts_off["alert_rows"]
    (leg_on,), (leg_off,) = row_on["original_package"]["legs"], row_off["original_package"]["legs"]
    assert {key: value for key, value in leg_on.items() if key not in leg_off} == {
        "day_volume": 20000, "open_interest": 1500, "volume_baseline": "SESSION_COMPLETE",
        "leg_market_data_basis": "WINDOW_CUTOFF_CONTRACT_FACTS",
    }
    assert {key: value for key, value in leg_on.items() if key in leg_off} == leg_off
    # The page reads a non-negative integer (optionsAlertPresentation.ts optionLegMarketValues).
    assert type(leg_on["day_volume"]) is int and type(leg_on["open_interest"]) is int
    row_on["original_package"]["legs"] = row_off["original_package"]["legs"]
    assert canonical_json(row_on) == canonical_json(row_off)
    # The package (its candidate id and hash) and the evaluation payload are not touched.
    assert canonical_sha256(evaluation.package) == package_before
    assert canonical_json(evaluation.payload) == payload_before
    assert not hasattr(evaluation.package.legs[0], "day_volume")
    record = json.loads(line.split(f"{ALERT_LEG_MARKET_DATA_RECORD_EVENT} ", 1)[1].splitlines()[0])
    assert record["counts"] == {"day_volume": 1, "legs": 1, "open_interest": 1, "rows": 1}
    assert record["missing"] == [] and record["applied"] is True


def test_the_session_alert_keeps_the_values_of_the_detection_window(monkeypatch):
    from test_f0dte import COHORT, SESSION
    from test_options_session_alerts import AlertTable

    from realtime.advanced_options_projection import persist_options_session_alerts_cursor

    evaluation = _f0dte_evaluation()
    alerts = _pages(monkeypatch, "ON", evaluation=evaluation)[2]
    table = AlertTable()
    assert persist_options_session_alerts_cursor(table, cohort_id=COHORT, session_date=str(SESSION),
                                                 alert_rows=alerts["alert_rows"], evaluations=[evaluation]) == 1
    (stored,) = table.rows.values()
    (leg,) = json.loads(stored["projection"])["original_package"]["legs"]
    assert (leg["day_volume"], leg["open_interest"]) == (20000, 1500)
    # A rerun of the window writes nothing.
    assert persist_options_session_alerts_cursor(table, cohort_id=COHORT, session_date=str(SESSION),
                                                 alert_rows=alerts["alert_rows"], evaluations=[evaluation]) == 0


def test_missing_facts_stay_absent_and_are_counted():
    rows = [
        {"detector_id": "O3", "original_package": {"legs": [
            {"contract_id": 1, "contract_ticker": "A"},  # no fact this window
            {"contract_id": 2, "contract_ticker": "B"},  # warming volume baseline, open interest known
            {"contract_id": 3, "contract_ticker": "C"},  # complete volume, no open interest
            {"contract_id": 4, "contract_ticker": "D", "day_volume": 7, "open_interest": 9},  # kept as carried
            {"contract_id": None, "contract_ticker": "E"},
        ]}},
        {"detector_id": "O1", "original_package": {"status": "UNAVAILABLE"}},
    ]
    facts = {
        2: _fact(2, "B", volume=55, baseline="WARMING", interest=10),
        3: _fact(3, "C", volume=66, interest=None),
        4: _fact(4, "D", volume=77, interest=88),
    }
    counts = apply_alert_leg_market_data(rows, facts, cutoff=None, environ={ALERT_LEG_MARKET_DATA_SETTING: "ON"},
                                         emit=lambda *_: None)
    a, b, c, d, e = rows[0]["original_package"]["legs"]
    assert a == {"contract_id": 1, "contract_ticker": "A"} and e == {"contract_id": None, "contract_ticker": "E"}
    assert "day_volume" not in b and b["open_interest"] == 10 and b["volume_baseline"] == "WARMING"
    assert c["day_volume"] == 66 and "open_interest" not in c
    assert (d["day_volume"], d["open_interest"]) == (7, 9), "a value the leg carries is never replaced"
    assert counts == {"NO_CONTRACT_FACTS": 2, "OPEN_INTEREST_UNAVAILABLE": 1, "VOLUME_BASELINE_INCOMPLETE": 1,
                      "day_volume": 1, "legs": 5, "legs_with_a_missing_value": 4, "open_interest": 1, "rows": 1}


def test_a_debit_verticals_leg_outside_the_window_facts_is_counted():
    import test_o1_debit_vertical as vertical

    from realtime.advanced_options_projection import _alert_run_row

    row = _alert_run_row(vertical._evaluation(vertical._package()), vertical.CUTOFF, {})
    long_leg, short_leg = sorted(row["original_package"]["legs"], key=lambda leg: leg["side"])
    facts = {int(long_leg["contract_id"]): _fact(long_leg["contract_id"], long_leg["contract_ticker"])}
    _updates, summary = leg_market_data_updates([row], facts)
    assert summary["counts"]["NO_CONTRACT_FACTS"] == 1
    assert summary["missing"] == [{"contract": short_leg["contract_ticker"], "detector": row["detector_id"],
                                   "reasons": ["NO_CONTRACT_FACTS"]}]


def test_rows_without_legs_log_nothing():
    lines = []
    counts = apply_alert_leg_market_data([], {}, cutoff=None, environ={ALERT_LEG_MARKET_DATA_SETTING: "ON"},
                                         emit=lambda *line: lines.append(line))
    assert counts == {} and lines == []


def test_an_error_leaves_the_rows_as_they_were_and_never_raises():
    class Broken(dict):
        def get(self, *args, **kwargs):
            raise RuntimeError("boom")

    rows = [{"original_package": {"legs": [{"contract_id": 1}, {"contract_id": 2}]}}]
    before = deepcopy(rows)
    lines = []
    assert apply_alert_leg_market_data(rows, Broken(), cutoff=None, environ={ALERT_LEG_MARKET_DATA_SETTING: "ON"},
                                       emit=lambda *line: lines.append(line)) is None
    assert rows == before
    assert [event for event, _document in lines] == [ALERT_LEG_MARKET_DATA_FAILED_EVENT]


def test_the_listed_missing_legs_are_bounded():
    rows = [{"detector_id": "O1", "original_package": {"legs": [
        {"contract_id": index, "contract_ticker": f"T{index}"} for index in range(50)]}}]
    lines = []
    apply_alert_leg_market_data(rows, {}, cutoff=SimpleNamespace(isoformat=lambda: "c"),
                                environ={ALERT_LEG_MARKET_DATA_SETTING: "ON"}, emit=lambda *line: lines.append(line))
    ((event, document),) = lines
    assert event == ALERT_LEG_MARKET_DATA_RECORD_EVENT
    assert len(document["missing"]) == 20 and document["missing_truncated"] is True
    assert document["counts"]["NO_CONTRACT_FACTS"] == 50
