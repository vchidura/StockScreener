"""G106 D11 V-TERM (Nov 18 night; input fixed Nov 19 night, W1-A): term-structure inversion (7d / 30d ATM IV > 1.3)
as a RECORD observation lane on the Options window, behind REALTIME_V3_VTERM (OFF / RECORD). Input = the newest
COMPLETE chain capture of each name (vterm-record-v2), ATM IV as the A2 IV summary computes it. OFF reads nothing and
logs nothing; RECORD logs one VTERM_RECORD line per window, bounded by 2 s, and never raises (VTERM_RECORD_FAILED)."""
import inspect
import json
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import realtime.advanced_options_p8_window as window_module
from realtime.advanced_options_vterm import (
    VTERM_INVERSION_RATIO,
    VTERM_RECORD_EVENT,
    VTERM_RECORD_FAILED_EVENT,
    VTERM_SETTING,
    VTermMode,
    prepare_vterm,
    read_term_cursor,
    record_vterm,
    render_vterm_line,
    term_from_rows,
    term_status,
    vterm_document,
    vterm_mode,
)
from realtime.options_iv_summary_read import compute_iv_summary

UTC = timezone.utc
SESSION = date(2026, 11, 16)
CUTOFF = datetime(2026, 11, 16, 18, 0, tzinfo=UTC)
OBSERVED = CUTOFF - timedelta(minutes=3)


def _tenor(iv, method="TOTAL_VARIANCE_INTERPOLATION", reasons=()):
    return {"iv": iv, "method": "UNAVAILABLE" if iv is None else method, "bracket": [], "reasons": list(reasons)}


def _term(front=0.948, back=0.640, *, front_method="TOTAL_VARIANCE_INTERPOLATION"):
    return {"status": "OK", "priced_contracts": 400, "tenor_7": _tenor(front, front_method),
            "tenor_30": _tenor(back, reasons=["ATM:X"])}


def _entry(name, front=0.948, back=0.640, *, age=180.0, status=None):
    if status is not None:
        return {"underlyer": name, "status": status, "inverted": False}
    return {"underlyer": name, "observed_at": (CUTOFF - timedelta(seconds=age)).isoformat(), "age_s": age,
            "after_cutoff": age < 0, "contracts": 400, "rows": 400, **term_status(_term(front, back))}


class _Cursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=None):
        self.statements.append(sql)


class _Provider:
    def __init__(self):
        self.transactions = []
        self.cursor = _Cursor()

    @contextmanager
    def transaction(self, role, *, read_only=False, isolation_level=None, **kwargs):
        self.transactions.append((read_only, isolation_level))
        yield SimpleNamespace(cursor=self.cursor)


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(VTERM_SETTING, raising=False)


# --- switch ----------------------------------------------------------------------------------------------------------

def test_switch_values_and_loud_failure():
    assert vterm_mode({}) is VTermMode.OFF
    assert vterm_mode({VTERM_SETTING: " "}) is VTermMode.OFF
    assert vterm_mode({VTERM_SETTING: "record"}) is VTermMode.RECORD
    assert prepare_vterm({VTERM_SETTING: " Record "}) is VTermMode.RECORD
    for bad in ("ON", "YES", "1", "RECORDED"):
        with pytest.raises(ValueError, match=VTERM_SETTING):
            vterm_mode({VTERM_SETTING: bad})


def test_window_service_start_checks_the_switch():
    source = (Path(window_module.__file__).parents[1] / "scripts"
              / "run_advanced_options_v3_production.py").read_text(encoding="utf-8")
    start = source.index("if kind is AdvancedOptionsProcessKind.WINDOW:")
    assert "prepare_vterm()" in source[start:source.index("provider = None", start)]


def test_window_records_after_its_run_with_the_universe():
    source = inspect.getsource(window_module.build_and_run_p8_serial_window)
    run = source.index("report = orchestrator.run_window(binding.window_id)")
    call = source.index("record_vterm(")
    assert run < call < source.index("if started.enabled != frozenset(runners):")
    assert "underlyings=tuple(control.universe.option_underlyings)" in source[call:call + 300]


# --- the per-name entry ----------------------------------------------------------------------------------------------

def test_ratio_and_inversion_at_the_threshold():
    nvda = term_status(_term(0.948, 0.640))
    assert nvda["status"] == "OK" and nvda["ratio"] == round(0.948 / 0.640, 4) and nvda["inverted"] is True
    assert nvda["method_7d"] == "TOTAL_VARIANCE_INTERPOLATION" and nvda["atm_iv_7d"] == 0.948
    assert nvda["quality_30d"] == ["ATM:X"]
    spy = term_status(_term(0.222, 0.2))
    assert spy["ratio"] == 1.11 and spy["inverted"] is False
    edge = term_status(_term(1.3, 1.0))
    assert edge["ratio"] == VTERM_INVERSION_RATIO and edge["inverted"] is False  # strictly above 1.3


def test_unavailable_names_say_why():
    assert term_status({"status": "SPOT_UNAVAILABLE"}) == {"status": "SPOT_UNAVAILABLE", "inverted": False}
    front_missing = term_status(_term(front=None))
    assert front_missing["status"] == "TENOR_UNAVAILABLE:7" and front_missing["ratio"] is None
    assert front_missing["atm_iv_7d"] is None and front_missing["atm_iv_30d"] == 0.64
    both = term_status(_term(front=None, back=None))
    assert both["status"] == "TENOR_UNAVAILABLE:7|30"
    # W1-A (review: exclude extrapolated evidence): a flat-extrapolated tenor is never a ratio, and its IV is not shown.
    flat = term_status(_term(front_method="FLAT_EXTRAPOLATION"))
    assert flat["status"] == "TENOR_EXTRAPOLATED:7" and flat["ratio"] is None and flat["inverted"] is False
    assert flat["atm_iv_7d"] is None and flat["method_7d"] == "FLAT_EXTRAPOLATION"


def _synthetic_chain(levels):
    rows = []
    for expiry, iv in levels:
        for strike in (95, 100, 105):
            for kind, delta in (("call", 0.5 - (strike - 100) / 20), ("put", -0.5 - (strike - 100) / 20)):
                rows.append({"contract_type": kind, "expiration_date": expiry, "strike_price": strike,
                             "day_volume": 10, "open_interest": 100, "bid": 1.0, "ask": 1.1,
                             "implied_volatility": iv, "delta": delta, "local_iv": iv, "local_delta": delta,
                             "spot": 100, "underlying_price": 100, "risk_free_rate": 0.04, "dividend_yield": 0.0,
                             "observed_at": OBSERVED})
    return rows


def test_entry_from_a_real_a2_computation():
    # A synthetic chain where the near expiry is priced at a higher IV than the far one (an inverted term).
    rows = _synthetic_chain(((date(2026, 11, 20), 1.2), (date(2026, 12, 18), 0.6), (date(2027, 1, 15), 0.55)))
    summary = compute_iv_summary(rows, underlyer="TEST", session_date=SESSION, observed_at=OBSERVED,
                                 source="CURRENT_LATEST_CAPTURE")
    term = term_from_rows(rows, observed_at=OBSERVED)
    for days in (7, 30):
        a2 = next(tenor for tenor in summary["tenors"] if tenor["days"] == days)
        assert round(term[f"tenor_{days}"]["iv"], 6) == a2["atm_iv"]
        assert term[f"tenor_{days}"]["method"] == a2["atm_method"] == "TOTAL_VARIANCE_INTERPOLATION"
    entry = term_status(term)
    assert entry["status"] == "OK" and entry["atm_iv_7d"] > entry["atm_iv_30d"] and entry["inverted"] is True


# --- the read --------------------------------------------------------------------------------------------------------

class _ScriptedCursor:
    """CAPTURES_SQL answers `captures`; ROWS_SQL answers the rows of (name, observed_at), or raises for `broken`."""

    def __init__(self, captures, rows, broken=()):
        self.captures, self.rows, self.broken = captures, rows, set(broken)
        self.statements, self._result = [], []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        if "FROM rt.option_breadth_captures" in sql:
            self._result = [row for row in self.captures if row[0] in params[1]]
        elif "FROM rt.option_breadth_current" in sql:
            if params[1] in self.broken:
                raise RuntimeError("boom")
            self._result = list(self.rows.get((params[1], params[2]), ()))
        else:
            self._result = []

    def fetchall(self):
        return self._result


def _rows_tuple(rows):
    from realtime.advanced_options_vterm import ROW_NAMES

    return [tuple(row.get(name) for name in ROW_NAMES) for row in rows]


def test_read_is_per_name_sorted_with_savepoints_and_one_failure_is_that_names():
    chain = _synthetic_chain(((date(2026, 11, 20), 1.2), (date(2026, 12, 18), 0.6), (date(2027, 1, 15), 0.55)))
    captures = [(name, "COMPLETE", OBSERVED - timedelta(minutes=2), OBSERVED, len(chain))
                for name in ("BAD", "NVDA", "SPY")]
    cursor = _ScriptedCursor(captures, {(name, OBSERVED): _rows_tuple(chain) for name in ("NVDA", "SPY")},
                             broken=("BAD",))
    result = read_term_cursor(cursor, session_date=SESSION, cutoff=CUTOFF,
                              underlyings=("spy", "BAD", "NVDA", "SPY", ""))
    assert list(result) == ["BAD", "NVDA", "SPY"]
    assert result["BAD"]["status"] == "READ:RuntimeError" and result["NVDA"]["status"] == "OK"
    assert result["SPY"]["age_s"] == 180.0 and result["SPY"]["after_cutoff"] is False
    assert cursor.statements.count("SAVEPOINT vterm_name") == 3
    assert "ROLLBACK TO SAVEPOINT vterm_name" in cursor.statements
    assert cursor.statements.count("RELEASE SAVEPOINT vterm_name") == 2
    assert sum(statement.startswith("SET LOCAL statement_timeout = '") for statement in cursor.statements) == 4


def test_read_stops_at_the_time_budget():
    chain = _synthetic_chain(((date(2026, 11, 20), 1.2), (date(2026, 12, 18), 0.6)))
    captures = [(name, "COMPLETE", OBSERVED, OBSERVED, len(chain)) for name in "ABCD"]
    cursor = _ScriptedCursor(captures, {(name, OBSERVED): _rows_tuple(chain) for name in "ABCD"})
    # started 0.0, captures statement 0.0, A 0.0, B 1.5 (0.5 s left), C 2.1 and D 2.2 past the budget.
    ticks = iter([0.0, 0.0, 0.0, 1.5, 2.1, 2.2])
    result = read_term_cursor(cursor, session_date=SESSION, cutoff=CUTOFF, underlyings=("A", "B", "C", "D"),
                              clock=lambda: next(ticks))
    assert result["A"]["status"] == "OK" and result["B"]["status"] == "OK"
    assert result["C"]["status"] == result["D"]["status"] == "TIME_BUDGET"
    assert result["C"]["observed_at"] == OBSERVED.isoformat()  # the capture it would have read is still named
    # B's statements may use only what is left of the budget (0.5 s).
    assert "SET LOCAL statement_timeout = '500ms'" in cursor.statements


# --- the record ------------------------------------------------------------------------------------------------------

def test_off_reads_nothing_and_logs_nothing(monkeypatch):
    provider, lines = _Provider(), []
    for value in (None, "OFF", " "):
        if value is None:
            monkeypatch.delenv(VTERM_SETTING, raising=False)
        else:
            monkeypatch.setenv(VTERM_SETTING, value)
        assert record_vterm(provider, session_date=SESSION, cutoff=CUTOFF, underlyings=("NVDA",),
                            emit=lambda *args: lines.append(args)) is None
    assert provider.transactions == [] and lines == []


def test_record_logs_one_line_per_window_in_a_snapshot_read(monkeypatch):
    monkeypatch.setenv(VTERM_SETTING, "RECORD")
    provider, lines = _Provider(), []
    entries = {"NVDA": _entry("NVDA", 0.948, 0.640), "SPY": _entry("SPY", 0.222, 0.2, age=-90.0),
               "TSLA": _entry("TSLA", status="NO_CHAIN_CAPTURE")}
    calls = []

    def read(cursor, *, session_date, cutoff, underlyings, clock):
        calls.append((session_date, cutoff, tuple(underlyings)))
        return entries

    result = record_vterm(provider, session_date=SESSION, cutoff=CUTOFF, underlyings=("SPY", "NVDA", "TSLA"),
                          window_id="w1", emit=lambda event, document: lines.append((event, document)), read=read,
                          wall_clock=lambda: CUTOFF + timedelta(minutes=2))
    assert provider.transactions == [(True, "REPEATABLE READ")]
    assert calls == [(SESSION, CUTOFF, ("SPY", "NVDA", "TSLA"))]
    ((event, document),) = lines
    assert event == VTERM_RECORD_EVENT
    assert document["mode"] == "RECORD" and document["applied"] is False and document["execution_permission"] is False
    assert document["inverted"] == ["NVDA"] and document["available"] == 2 and document["underlyings"] == 3
    assert document["available_after_cutoff"] == 1 and document["contract"] == "vterm-record-v2"
    assert document["unavailable"] == {"NO_CHAIN_CAPTURE": 1} and document["budget_exhausted"] is False
    assert [row["underlyer"] for row in document["names"]] == ["NVDA", "SPY", "TSLA"]
    assert document["threshold"] == 1.3 and document["window_id"] == "w1" and document["cutoff"] == CUTOFF.isoformat()
    assert document["read_at"] == (CUTOFF + timedelta(minutes=2)).isoformat()
    assert document["max_capture_age_s"] == 600.0 and document["max_after_cutoff_s"] == 300.0
    assert result == {"status": "RECORDED", "available": 2, "inverted": ["NVDA"]}


def test_a_failure_is_one_failed_line_and_never_raises(monkeypatch):
    monkeypatch.setenv(VTERM_SETTING, "RECORD")

    class _Broken:
        @contextmanager
        def transaction(self, *args, **kwargs):
            raise RuntimeError("database gone")
            yield

    lines = []
    result = record_vterm(_Broken(), session_date=SESSION, cutoff=CUTOFF, underlyings=("NVDA",),
                          emit=lambda event, document: lines.append((event, document)))
    assert result == {"status": "RECORD_FAILED"}
    ((event, document),) = lines
    assert event == VTERM_RECORD_FAILED_EVENT and document["status"] == "RECORD_FAILED"
    assert "database gone" in document["reason"]

    def broken_emit(event, document):
        raise OSError("stderr closed")

    assert record_vterm(_Provider(), session_date=SESSION, cutoff=CUTOFF, underlyings=("NVDA",), emit=broken_emit,
                        read=lambda *_a, **_k: {"NVDA": _entry("NVDA")}) == {"status": "RECORD_FAILED"}


def test_an_invalid_value_inside_a_window_records_nothing(monkeypatch):
    monkeypatch.setenv(VTERM_SETTING, "BOGUS")
    provider = _Provider()
    assert record_vterm(provider, session_date=SESSION, cutoff=CUTOFF, underlyings=("NVDA",)) is None
    assert provider.transactions == []


def test_line_stays_under_the_limit(capsys):
    entries = {f"N{index:03d}": _entry(f"N{index:03d}") for index in range(400)}
    document = vterm_document(entries, session_date=SESSION, cutoff=CUTOFF, window_id="w", read_at=CUTOFF,
                              read_seconds=0.1, seconds=0.2)
    line = render_vterm_line(VTERM_RECORD_EVENT, document)
    assert len(line.encode("utf-8")) <= 15000
    payload = json.loads(line.split(" ", 1)[1])
    assert payload["truncated"] is True and payload["underlyings"] == 400 and len(payload["inverted"]) == 400
    small = render_vterm_line(VTERM_RECORD_EVENT, vterm_document({"A": _entry("A")}, session_date=SESSION,
                                                                cutoff=CUTOFF, window_id=None, read_at=None,
                                                                read_seconds=0, seconds=0))
    assert "truncated" not in json.loads(small.split(" ", 1)[1])
