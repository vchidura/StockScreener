"""G106 D11 V-TERM input fix (W1-A, Nov 19 night): the lane reads each name's newest COMPLETE chain capture
(rt.option_breadth_captures), fresh at the window's cutoff, all its rows still stored, and computes the 7d / 30d ATM IV
exactly as the A2 IV summary does. Every name without a usable capture or tenor says why (separate reasons), nothing
partial or extrapolated becomes a ratio, and OFF does nothing at all.

Nov 19 (EOD_O1_F0DTE.md 6d): v1 read the newest observed_at group of rt.option_breadth_current at or before the cutoff.
The scheduler captures the next Equity cutoff's chain while the window still runs, so that group was the few rows the
newest capture had left behind (2-112 contracts, up to 11,305 s old): 535 TENOR_UNAVAILABLE + 38 NO_CHAIN_CAPTURE of
1,216 name-windows."""
from __future__ import annotations

import inspect
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

import realtime.advanced_options_p8_window as window_module
import realtime.advanced_options_vterm as vterm
from realtime.advanced_options_vterm import (
    CAPTURES_SQL,
    MAX_AFTER_CUTOFF_SECONDS,
    MAX_CAPTURE_AGE_SECONDS,
    ROW_NAMES,
    ROWS_SQL,
    VTERM_RECORD_EVENT,
    VTERM_SETTING,
    choose_capture,
    read_term_cursor,
    record_vterm,
    term_from_rows,
    term_status,
)
from realtime.options_iv_summary_read import ROW_NAMES as A2_ROW_NAMES, compute_iv_summary

UTC = timezone.utc
SESSION = date(2026, 11, 19)  # a Thursday
CUTOFF = datetime(2026, 11, 19, 16, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _unset(monkeypatch):
    monkeypatch.delenv(VTERM_SETTING, raising=False)


# ---- synthetic chains ---------------------------------------------------------------------------------------------------

def _chain(levels, *, observed, spot="100", strikes=(90, 95, 99, 101, 105, 110), skip=()):
    """levels: (days out, ATM IV); a mild smile around it. `skip`: (days, kind) pairs left out (no ATM on that side)."""
    rows = []
    for days, iv in levels:
        expiry = observed.date() + timedelta(days=days)
        for strike in strikes:
            moneyness = (strike - 100) / 100
            for kind in ("call", "put"):
                if (days, kind) in skip:
                    continue
                call_delta = max(0.02, min(0.98, 0.5 - moneyness * 4))
                delta = call_delta if kind == "call" else call_delta - 1
                local_iv = None if iv is None else round(iv + 0.3 * moneyness * moneyness, 6)
                rows.append({
                    "contract_type": kind, "expiration_date": expiry, "strike_price": Decimal(str(strike)),
                    "day_volume": 10, "open_interest": 100, "bid": Decimal("1.00"), "ask": Decimal("1.10"),
                    "implied_volatility": None if local_iv is None else local_iv + 0.01, "delta": delta,
                    "local_iv": local_iv, "local_delta": delta, "spot": None if spot is None else Decimal(spot),
                    "underlying_price": None, "risk_free_rate": 0.04, "dividend_yield": 0.0, "observed_at": observed,
                })
    return rows


def _a2_tenors(rows, observed):
    summary = compute_iv_summary([{name: row.get(name) for name in A2_ROW_NAMES} for row in rows], underlyer="T",
                                 session_date=SESSION, observed_at=observed, source="TEST")
    if not summary["available"]:
        return summary["reason"]
    return {tenor["days"]: (tenor["atm_iv"], tenor["atm_method"], tenor["atm_bracket"],
                            [reason for reason in tenor["quality_reasons"] if reason.startswith("ATM:")])
            for tenor in summary["tenors"] if tenor["days"] in (7, 30)}


def _ours(rows, observed):
    term = term_from_rows([{name: row.get(name) for name in ROW_NAMES} for row in rows], observed_at=observed)
    if term["status"] != "OK":
        return term["status"]
    return {days: (None if term[f"tenor_{days}"]["iv"] is None else round(term[f"tenor_{days}"]["iv"], 6),
                   term[f"tenor_{days}"]["method"], term[f"tenor_{days}"]["bracket"], term[f"tenor_{days}"]["reasons"])
            for days in (7, 30)}


OBSERVED = CUTOFF - timedelta(seconds=150)
CASES = {
    # weekly + monthly expiries, the 7d and 30d tenors inside them (interpolated)
    "interpolated": dict(levels=((1, 0.40), (8, 0.35), (15, 0.33), (22, 0.32), (29, 0.31), (36, 0.30), (57, 0.29))),
    # an expiry exactly 7 and 30 calendar days out
    "exact": dict(levels=((7, 0.50), (14, 0.45), (30, 0.40), (44, 0.38))),
    # the nearest expiries on each side have no ATM IV (only calls listed): the next ones are used
    "nearest_unusable": dict(levels=((1, 0.4), (6, 0.5), (8, 0.6), (10, 0.55), (27, 0.5), (29, 0.45), (32, 0.44),
                                     (40, 0.42)),
                             skip=((6, "put"), (8, "put"), (29, "put"), (32, "put"))),
    # first expiry 10 days out: the 7d tenor is only a flat extrapolation (3 days)
    "flat_front": dict(levels=((10, 0.5), (24, 0.45), (38, 0.40))),
    # first expiry 20 days out: no 7d tenor at all
    "outside_front": dict(levels=((20, 0.5), (34, 0.45))),
    # last expiry 27 days out: 30d flat (3 days)
    "flat_back": dict(levels=((2, 0.5), (9, 0.45), (27, 0.40))),
    # front IV far above back: total variance decreasing between the 7d bracket expiries
    "variance_decreasing": dict(levels=((1, 0.40), (3, 1.60), (10, 0.50), (24, 0.45), (38, 0.44))),
    # same-day expiry only (not in the tenors) plus two later ones
    "same_day_only_front": dict(levels=((0, 0.9), (31, 0.40), (45, 0.38))),
    # no spot on any row
    "no_spot": dict(levels=((8, 0.35), (36, 0.30)), spot=None),
    # every contract unpriced (no local IV)
    "unpriced": dict(levels=((8, None), (36, None))),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_the_term_equals_the_a2_summary(case):
    spec = dict(CASES[case])
    rows = _chain(spec.pop("levels"), observed=OBSERVED, **spec)
    assert _ours(rows, OBSERVED) == _a2_tenors(rows, OBSERVED)


def test_the_cases_cover_every_method_and_reason():
    seen = set()
    for spec in CASES.values():
        spec = dict(spec)
        ours = _ours(_chain(spec.pop("levels"), observed=OBSERVED, **spec), OBSERVED)
        if isinstance(ours, str):
            seen.add(ours)
            continue
        for _iv, method, _bracket, reasons in ours.values():
            seen.add(method)
            seen.update(reason.split(":")[1].split("_BEFORE")[0].split("_AFTER")[0] for reason in reasons)
    assert {"TOTAL_VARIANCE_INTERPOLATION", "EXACT_EXPIRY", "FLAT_EXTRAPOLATION", "UNAVAILABLE",
            "CALENDAR_VARIANCE_DECREASING", "TENOR_OUTSIDE_COVERAGE", "SPOT_UNAVAILABLE",
            "NO_PRICED_CONTRACTS"} <= seen


def test_only_the_expiries_the_tenors_need_are_computed():
    levels = tuple((days, 0.5 - days / 200) for days in (1, 2, 3, 6, 8, 9, 13, 16, 20, 23, 27, 31, 34, 41, 48, 55))
    term = term_from_rows(_chain(levels, observed=OBSERVED), observed_at=OBSERVED)
    assert term["status"] == "OK" and term["term_expiries"] == 16 and term["expiries_computed"] == 4
    assert term["tenor_7"]["bracket"] == [(OBSERVED.date() + timedelta(days=6)).isoformat(),
                                          (OBSERVED.date() + timedelta(days=8)).isoformat()]


def test_extrapolated_and_missing_tenors_are_separate_reasons_and_never_a_ratio():
    flat = term_status(term_from_rows(_chain(CASES["flat_front"]["levels"], observed=OBSERVED), observed_at=OBSERVED))
    assert flat["status"] == "TENOR_EXTRAPOLATED:7" and flat["ratio"] is None and flat["atm_iv_7d"] is None
    assert flat["atm_iv_30d"] is not None and flat["method_7d"] == "FLAT_EXTRAPOLATION"
    outside = term_status(term_from_rows(_chain(CASES["outside_front"]["levels"], observed=OBSERVED),
                                         observed_at=OBSERVED))
    assert outside["status"] == "TENOR_UNAVAILABLE:7" and outside["ratio"] is None
    assert outside["quality_7d"] == ["ATM:TENOR_OUTSIDE_COVERAGE_BEFORE_FIRST_EXPIRY:13D"]
    back = term_status(term_from_rows(_chain(CASES["flat_back"]["levels"], observed=OBSERVED), observed_at=OBSERVED))
    assert back["status"] == "TENOR_EXTRAPOLATED:30"


# ---- the capture of each name -------------------------------------------------------------------------------------------

def _capture(state="COMPLETE", *, age=150.0, contracts=100):
    observed = CUTOFF - timedelta(seconds=age)
    return {"state": state, "equity_cutoff": observed.replace(second=0, microsecond=0), "observed_at": observed,
            "contracts": contracts}


def test_capture_choice_names_every_reason():
    assert choose_capture(None, None, cutoff=CUTOFF) == {"status": "NO_CHAIN_CAPTURE"}
    assert choose_capture(_capture("PARTIAL"), None, cutoff=CUTOFF)["status"] == "PARTIAL_CAPTURE"
    assert choose_capture(_capture("FAILED"), None, cutoff=CUTOFF)["status"] == "FAILED_CAPTURE"
    stale = choose_capture(None, _capture(age=MAX_CAPTURE_AGE_SECONDS + 1), cutoff=CUTOFF)
    assert stale["status"] == "STALE_CAPTURE" and stale["age_s"] == 601.0 and "read" not in stale
    assert choose_capture(None, _capture(age=MAX_CAPTURE_AGE_SECONDS), cutoff=CUTOFF)["read"] is True
    late = choose_capture(None, _capture(age=-MAX_AFTER_CUTOFF_SECONDS - 1), cutoff=CUTOFF)
    assert late["status"] == "CAPTURE_AFTER_WINDOW" and late["after_cutoff"] is True
    after = choose_capture(None, _capture(age=-MAX_AFTER_CUTOFF_SECONDS), cutoff=CUTOFF)
    assert after["read"] is True and after["after_cutoff"] is True and after["age_s"] == -300.0
    assert choose_capture(None, _capture(contracts=0), cutoff=CUTOFF)["status"] == "EMPTY_CAPTURE"
    # A newer FAILED capture wrote no rows: the COMPLETE one still reads, and the newer state is named.
    failed_after = choose_capture(_capture("FAILED", age=10), _capture(age=150), cutoff=CUTOFF)
    assert failed_after["read"] is True and failed_after["newer_capture_state"] == "FAILED"
    older_partial = choose_capture(_capture("PARTIAL", age=900), _capture(age=150), cutoff=CUTOFF)
    assert older_partial["read"] is True and "newer_capture_state" not in older_partial


class _Store:
    """rt.option_breadth_captures + rt.option_breadth_current as the two statements see them (one snapshot)."""

    def __init__(self):
        self.captures, self.current = [], {}
        self.statements = []
        self._result = []

    def capture(self, name, state, observed, rows, *, equity_cutoff=None, contracts=None):
        self.captures.append({"underlying": name, "state": state, "observed_at": observed,
                              "equity_cutoff": equity_cutoff or observed.replace(second=0, microsecond=0),
                              "contracts": len(rows) if contracts is None else contracts})
        for index, row in enumerate(rows):  # one current row per contract, the newest capture's
            key = (name, row["contract_type"], row["expiration_date"], row["strike_price"])
            self.current[key] = dict(row, underlying=name, observed_at=observed)

    def execute(self, sql, params=None):
        self.statements.append(sql)
        if sql == CAPTURES_SQL:
            session, names = params
            picked = {}
            for item in sorted(self.captures, key=lambda item: item["observed_at"]):
                if item["underlying"] in names:
                    picked[(item["underlying"], item["state"] == "COMPLETE")] = item
            self._result = [(item["underlying"], item["state"], item["equity_cutoff"], item["observed_at"],
                             item["contracts"]) for _key, item in sorted(picked.items())]
        elif sql == ROWS_SQL:
            session, name, observed = params
            self._result = [tuple(row.get(column) for column in ROW_NAMES) for row in self.current.values()
                            if row["underlying"] == name and row["observed_at"] == observed]
        else:
            self._result = []

    def fetchall(self):
        return self._result


def test_the_nov19_shape_reads_the_newest_complete_capture_not_the_rows_left_behind():
    store = _Store()
    levels = ((1, 0.40), (8, 0.35), (15, 0.33), (29, 0.31), (36, 0.30))
    own = CUTOFF - timedelta(seconds=150)  # the window's own capture (Equity cutoff 15:55)
    nxt = CUTOFF + timedelta(seconds=90)  # the next Equity cutoff's capture, landed before the window's read
    wide = _chain(levels, observed=own, strikes=(85, 90, 95, 99, 101, 105, 110, 115))
    store.capture("AAPL", "COMPLETE", own, wide)
    store.capture("AAPL", "COMPLETE", nxt, _chain(levels, observed=nxt))  # 85 and 115 left the band
    leftover = [row for row in store.current.values() if row["observed_at"] == own]
    assert len(leftover) == 4 * len(levels)  # what v1 read: the rows the newest capture left behind
    store.capture("SPY", "COMPLETE", own, _chain(levels, observed=own))  # its next capture has not landed yet
    entries = read_term_cursor(store, session_date=SESSION, cutoff=CUTOFF, underlyings=("AAPL", "SPY", "TSLA"))
    aapl, spy = entries["AAPL"], entries["SPY"]
    assert aapl["status"] == "OK" and aapl["observed_at"] == nxt.isoformat() and aapl["after_cutoff"] is True
    assert aapl["age_s"] == -90.0 and aapl["rows"] == aapl["contracts"] == 6 * 2 * len(levels)
    assert spy["status"] == "OK" and spy["after_cutoff"] is False and spy["age_s"] == 150.0
    assert entries["TSLA"] == {"underlyer": "TSLA", "status": "NO_CHAIN_CAPTURE", "inverted": False}


def test_partial_and_incomplete_rows_are_never_read_as_a_chain():
    store = _Store()
    levels = ((1, 0.40), (8, 0.35), (29, 0.31), (36, 0.30))
    complete = CUTOFF - timedelta(seconds=150)
    store.capture("MU", "COMPLETE", complete, _chain(levels, observed=complete))
    later = CUTOFF - timedelta(seconds=20)
    store.capture("MU", "PARTIAL", later, _chain(levels[:1], observed=later))  # replaced the 1-day expiry's rows
    store.capture("NFLX", "COMPLETE", complete, _chain(levels, observed=complete), contracts=999)
    store.capture("QQQ", "PARTIAL", complete, _chain(levels, observed=complete))
    store.capture("AMD", "COMPLETE", complete, _chain(levels, observed=complete))
    store.capture("AMD", "FAILED", later, [])  # wrote no rows
    store.capture("IWM", "COMPLETE", CUTOFF - timedelta(seconds=700), _chain(levels, observed=complete))
    entries = read_term_cursor(store, session_date=SESSION, cutoff=CUTOFF,
                               underlyings=("MU", "NFLX", "QQQ", "AMD", "IWM"))
    assert entries["MU"]["status"] == "PARTIAL_CAPTURE" and entries["MU"]["rows"] < entries["MU"]["contracts"]
    assert entries["NFLX"]["status"] == "CAPTURE_ROWS_INCOMPLETE"
    assert entries["QQQ"]["status"] == "PARTIAL_CAPTURE" and "rows" not in entries["QQQ"]
    assert entries["AMD"]["status"] == "OK" and entries["AMD"]["newer_capture_state"] == "FAILED"
    assert entries["IWM"]["status"] == "STALE_CAPTURE" and "rows" not in entries["IWM"]
    # Only the names with a fresh COMPLETE capture read rows: MU, NFLX, AMD.
    assert store.statements.count(ROWS_SQL) == 3
    assert all(entry.get("ratio") is None for name, entry in entries.items() if name != "AMD")


def test_the_reads_are_the_capture_rule_on_the_index():
    assert "DISTINCT ON (underlying,state='COMPLETE')" in CAPTURES_SQL
    assert "ORDER BY underlying,state='COMPLETE',observed_at DESC" in CAPTURES_SQL
    assert "rt.option_breadth_captures WHERE session_date=%s AND underlying=ANY(%s)" in CAPTURES_SQL
    assert ROWS_SQL.endswith("WHERE session_date=%s AND underlying=%s AND observed_at=%s")


# ---- OFF parity -----------------------------------------------------------------------------------------------------------

def test_off_touches_nothing(monkeypatch):
    """OFF (unset, blank, OFF): record_vterm returns None before any read, line, wall-clock or computation."""

    def forbidden(*_args, **_kwargs):
        raise AssertionError("OFF must not get here")

    monkeypatch.setattr(vterm, "read_term_cursor", forbidden)
    monkeypatch.setattr(vterm, "term_from_rows", forbidden)
    monkeypatch.setattr(vterm, "vterm_document", forbidden)

    class _Provider:
        def transaction(self, *args, **kwargs):
            raise AssertionError("OFF opened a transaction")

    ticks = []
    for value in (None, "", " ", "OFF", "off"):
        if value is None:
            monkeypatch.delenv(VTERM_SETTING, raising=False)
        else:
            monkeypatch.setenv(VTERM_SETTING, value)
        assert record_vterm(_Provider(), session_date=SESSION, cutoff=CUTOFF, underlyings=("SPY",), emit=forbidden,
                            read=forbidden, clock=lambda: ticks.append(1) or 0.0, wall_clock=forbidden) is None
    assert len(ticks) == 5  # one monotonic reading per call, nothing else


def test_the_window_call_is_unchanged():
    source = inspect.getsource(window_module.build_and_run_p8_serial_window)
    call = source[source.index("record_vterm("):]
    call = call[:call.index(")\n") + 1]
    assert " ".join(call.split()) == (
        "record_vterm( provider, session_date=control.session_date, cutoff=cutoff, "
        "underlyings=tuple(control.universe.option_underlyings), window_id=str(binding.window_id), )")


def test_record_reads_in_one_snapshot_and_logs_the_capture_rule(monkeypatch):
    monkeypatch.setenv(VTERM_SETTING, "RECORD")
    store = _Store()
    levels = ((1, 0.40), (8, 0.60), (15, 0.55), (29, 0.40), (36, 0.38))
    store.capture("NVDA", "COMPLETE", CUTOFF + timedelta(seconds=60), _chain(levels, observed=CUTOFF))
    transactions, lines = [], []

    class _Provider:
        @contextmanager
        def transaction(self, role, *, read_only=False, isolation_level=None):
            transactions.append((read_only, isolation_level))
            yield SimpleNamespace(cursor=store)

    result = record_vterm(_Provider(), session_date=SESSION, cutoff=CUTOFF, underlyings=("NVDA", "SPY"),
                          window_id="w", emit=lambda event, document: lines.append((event, document)),
                          wall_clock=lambda: CUTOFF + timedelta(seconds=150))
    ((event, document),) = lines
    assert transactions == [(True, "REPEATABLE READ")] and event == VTERM_RECORD_EVENT
    assert document["capture_rule"] == "NEWEST_COMPLETE_CAPTURE" and document["available"] == 1
    assert document["available_after_cutoff"] == 1 and document["unavailable"] == {"NO_CHAIN_CAPTURE": 1}
    assert document["inverted"] == ["NVDA"] and result["inverted"] == ["NVDA"]
