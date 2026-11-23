"""G106 DQ2 + DQ3 step 3 (Nov 21 2026): REALTIME_V3_OS_EXPRESSION_CATALOG OFF / RECORD on the Options window
(realtime/advanced_options_os_expression_record.py). RECORD reads the chain once per window (bounded, timed, never
raises) and logs the chain arm and the v2 ranking beside the lane; nothing decides on it."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import realtime.advanced_options_native_loader as loader
from realtime import advanced_options_os_expression_record as rec
from realtime.advanced_options_os_participation import OSParticipationMode, os_participation_documents

UTC = timezone.utc
CUTOFF = datetime(2026, 11, 16, 18, 0, tzinfo=UTC)
SESSION = date(2026, 11, 16)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.delenv(rec.OS_EXPRESSION_CATALOG_SETTING, raising=False)
    monkeypatch.delenv("REALTIME_V3_OS_SETUP_REVALIDATION", raising=False)
    rec._WINDOW.update(key=None, read=None, catalogs={}, ranks={})
    yield
    rec._WINDOW.update(key=None, read=None, catalogs={}, ranks={})


def chain_row(ticker, *, cp="call", strike=100, exp="2026-11-27", bid=1.99, ask=2.01, delta=0.45, iv=0.288,
              observed=CUTOFF - timedelta(seconds=60), quote=CUTOFF - timedelta(seconds=70), oi=1000, vol=1000,
              underlying="NVDA", spot=100.0):
    return {"contract_ticker": ticker, "underlying": underlying, "contract_type": cp, "expiration_date": exp,
            "strike_price": strike, "bid": bid, "ask": ask, "quote_at": quote.isoformat(),
            "observed_at": observed.isoformat(), "open_interest": oi, "day_volume": vol, "implied_volatility": iv,
            "delta": delta, "local_iv": iv, "local_delta": delta, "spot": spot, "underlying_price": spot}


class Cursor:
    """Answers the read's statements; `rows` for the SELECT, `fail` raises on it."""

    def __init__(self, rows=(), fail=None):
        self.rows, self.fail, self.statements, self._result = list(rows), fail, [], None

    def execute(self, sql, params=None):
        self.statements.append((sql.split()[0] if not sql.startswith("SELECT row.") else "CATALOG_SELECT", params))
        if sql.startswith("SHOW statement_timeout"):
            self._result = [{"statement_timeout": "30s"}]
        elif sql.startswith("SELECT set_config"):
            self._result = [{"set_config": params[0]}]
        elif sql.startswith("SELECT row."):
            if self.fail:
                raise self.fail
            self._result = self.rows
        else:
            self._result = []

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return self._result


# --- switch and start -------------------------------------------------------------------------------------------------

def test_switch_values_and_refusals():
    assert rec.os_expression_catalog_mode({}) is rec.OSExpressionCatalogMode.OFF
    assert rec.os_expression_catalog_mode({rec.OS_EXPRESSION_CATALOG_SETTING: " record "}) is (
        rec.OSExpressionCatalogMode.RECORD)
    for bad in ("ON", "YES", "1"):
        with pytest.raises(ValueError, match=rec.OS_EXPRESSION_CATALOG_SETTING):
            rec.os_expression_catalog_mode({rec.OS_EXPRESSION_CATALOG_SETTING: bad})


def test_window_service_refuses_an_invalid_value_and_logs_the_setting(monkeypatch, capsys):
    from scripts import run_advanced_options_v3_production as cli

    def no_database():
        raise AssertionError("PROVIDER_REACHED")

    monkeypatch.setattr(cli, "_provider", no_database)
    monkeypatch.setenv(rec.OS_EXPRESSION_CATALOG_SETTING, "ON")
    with pytest.raises(ValueError, match=rec.OS_EXPRESSION_CATALOG_SETTING):
        cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
    for good in ("RECORD", "OFF"):
        monkeypatch.setenv(rec.OS_EXPRESSION_CATALOG_SETTING, good)
        capsys.readouterr()
        with pytest.raises(AssertionError, match="PROVIDER_REACHED"):
            cli._docker_service_main(["--docker-service-kind", "WINDOW", "--continuous"])
        lines = [line for line in capsys.readouterr().err.splitlines()
                 if line.startswith(rec.OS_EXPRESSION_CATALOG_SETTING_EVENT + " ")]
        setting = json.loads(lines[0].split(" ", 1)[1])
        assert len(lines) == 1 and setting["mode"] == good and setting["read_timeout_ms"] == rec.READ_TIMEOUT_MS
        assert setting["read_row_limit"] == rec.READ_ROW_LIMIT


# --- the read ---------------------------------------------------------------------------------------------------------

def test_the_read_is_bounded_timed_and_restores_the_statement_timeout():
    cursor = Cursor([chain_row("O:NVDA261127C00100000"), chain_row("O:AMD261127C00150000", underlying="AMD", strike=150,
                                                                   spot=150.0)])
    read = rec.read_catalog_rows(cursor, session_date=SESSION, cutoff=CUTOFF,
                                 pairs={("nvda", "call"): 100.0, ("AMD", "put"): 150.0}, limit=500, timeout_ms=1500)
    assert [s for s, _ in cursor.statements] == ["SAVEPOINT", "SHOW", "SELECT", "CATALOG_SELECT", "SELECT", "RELEASE"]
    assert cursor.statements[2][1] == ("1500ms",) and cursor.statements[4][1] == ("30s",)  # set, then restored
    names, kinds, low, high, session, start, end, limit = cursor.statements[3][1]
    assert names == ["AMD", "NVDA"] and kinds == ["put", "call"]
    assert low == pytest.approx([127.5, 85.0]) and high == pytest.approx([172.5, 115.0])
    assert (session, start, end, limit) == (SESSION, SESSION, SESSION + timedelta(days=45), 500)
    assert read["status"] == "OK" and read["row_count"] == 2 and not read["truncated"]
    assert set(read["rows"]) == {"NVDA", "AMD"} and read["ms"] >= 0
    assert rec.read_catalog_rows(Cursor([chain_row("x")]), session_date=SESSION, cutoff=CUTOFF,
                                 pairs={("NVDA", "call"): 100.0}, limit=1)["truncated"] is True


def test_a_failed_or_timed_out_read_is_a_status_and_rolls_back_to_its_savepoint():
    class Timeout(Exception):
        pass

    cursor = Cursor(fail=Timeout("canceling statement due to statement timeout"))
    read = rec.read_catalog_rows(cursor, session_date=SESSION, cutoff=CUTOFF, pairs={("NVDA", "call"): 100.0})
    assert read["status"] == "READ_FAILED:Timeout" and "statement timeout" in read["error"]
    assert [s for s, _ in cursor.statements][-2:] == ["ROLLBACK", "RELEASE"]
    assert rec.read_catalog_rows(Cursor(), session_date=SESSION, cutoff=CUTOFF, pairs={})["status"] == "NO_UNDERLYINGS"


# --- the lane record ------------------------------------------------------------------------------------------------

def _signal(sid="sig-1", direction=1, underlyer="NVDA"):
    return SimpleNamespace(signal_id=sid, underlyer=underlyer, direction=direction, stop=100.0 - 1.0 * direction,
                           target=100.0 + 2.2 * direction, trigger_price=100.0 + 1.1 * direction,
                           bars=[SimpleNamespace(close=100.0)])


def _outcome(sid="sig-1", contract=None, setup=None):
    return SimpleNamespace(signal=SimpleNamespace(signal_id=sid), confirmed_contract=contract, setup=setup)


def _plan():
    return SimpleNamespace(cutoff=CUTOFF, control_plane=SimpleNamespace(cohort_id="c-1", session_date=SESSION))


def test_the_lane_record_names_the_chain_and_watched_choices_and_reads_once_per_window():
    tight = chain_row("O:NVDA261127C00100000")
    wide = chain_row("O:NVDA261127C00101000", strike=101, bid=1.91, ask=2.09)  # 9% of mid: inside the catalog
    superseded = chain_row("O:NVDA261127C00102000", strike=102, observed=CUTOFF + timedelta(seconds=30))
    cursor = Cursor([tight, wide, superseded])
    vertical = SimpleNamespace(spots={"NVDA": 100.0}, by_ticker={"O:NVDA261127C00101000": object()})
    live = [(_signal(), True)]
    document = rec.expression_catalog_lane(cursor, _plan(), "OS1", live, [_outcome(contract="O:NVDA261120C00180000")],
                                           vertical)
    (entry,) = document["signals"]
    assert entry["chain_v2"]["contract"] == "O:NVDA261127C00100000"      # the 1% contract
    assert entry["watched_v2"]["contract"] == "O:NVDA261127C00101000"    # the only watched one
    assert entry["ratio_contract"] == "O:NVDA261120C00180000"
    assert document["catalogs"]["NVDA"]["after_cutoff"] == 1 and document["catalogs"]["NVDA"]["kept"] == 2
    assert document["read"]["status"] == "OK" and document["read"]["pairs"] == ["NVDA:call"]
    assert document["counts"] == {"signals": 1, "chain_chose": 1, "watched_chose": 1, "ratio_confirmed": 1,
                                  "chain_same_as_ratio": 0}
    statements = len(cursor.statements)
    again = rec.expression_catalog_lane(cursor, _plan(), "OS1", live, [_outcome()], vertical)  # the next assembly
    assert len(cursor.statements) == statements and again["read"]["status"] == "CACHED"
    assert again["signals"][0]["chain_v2"] == entry["chain_v2"]


def test_invalid_setups_are_listed_but_not_ranked_and_failures_never_raise():
    cursor = Cursor([chain_row("O:NVDA261127C00100000")])
    document = rec.expression_catalog_lane(cursor, _plan(), "OS2", [(_signal(), False)],
                                           [_outcome(setup={"valid": False})], SimpleNamespace(spots={}, by_ticker={}))
    assert document["signals"][0]["skipped"] == "SETUP_INVALID" and "chain_v2" not in document["signals"][0]
    assert document["counts"]["skipped_setup_invalid"] == 1
    broken = rec.expression_catalog_lane(cursor, SimpleNamespace(), "OS2", [(_signal(), False)], [_outcome()], None)
    assert broken["status"] == "RECORD_FAILED"


def test_the_line_is_bounded():
    rows = [chain_row(f"O:NVDA261127C00{100 + i:03d}000", strike=100 + i * 0.5) for i in range(30)]
    live = [(_signal(f"sig-{i}"), True) for i in range(200)]
    document = rec.expression_catalog_lane(Cursor(rows), _plan(), "OS1", live, [_outcome(f"sig-{i}") for i in range(200)],
                                           SimpleNamespace(spots={"NVDA": 100.0}, by_ticker={}))
    assert len(json.dumps(document, sort_keys=True, default=str)) <= rec.MAX_LINE_BYTES
    assert document["ranked_dropped"] is True and document["signals_truncated"] > 0


# --- the loader: OFF reads nothing, RECORD changes no decision --------------------------------------------------------

def test_off_reads_nothing_and_record_changes_no_lane_or_identity(monkeypatch, capsys):
    from test_os_setup_revalidation_dq1 import _setup_loader

    apply, sig, plan, call = _setup_loader(monkeypatch, breach=False)
    (off, off_identity), _ = apply(OSParticipationMode.ON)
    assert off.record.expression_catalog is None
    monkeypatch.setenv(rec.OS_EXPRESSION_CATALOG_SETTING, "RECORD")
    (recorded, identity), _ = apply(OSParticipationMode.ON)
    assert recorded == off and identity == off_identity  # the record is never compared or hashed
    document = recorded.record.expression_catalog
    assert document["mode"] == "RECORD" and document["applied"] is False and document["detector"] == "OS1"
    assert document["read"]["status"].startswith("READ_FAILED")  # the test double has no chain: a status, no failure
    capsys.readouterr()
    os_participation_documents(recorded.record, {})
    from realtime.advanced_options_os_participation import log_os_participation

    log_os_participation(recorded.record, ())
    lines = [line for line in capsys.readouterr().err.splitlines()
             if line.startswith(rec.OS_EXPRESSION_CATALOG_RECORD_EVENT + " ")]
    assert len(lines) == 1 and json.loads(lines[0].split(" ", 1)[1])["contract"] == "os-expression-catalog-record-v1"


def test_a_second_lane_reads_only_its_new_pairs_and_the_bound_never_trims_the_cache():
    nvda = chain_row("O:NVDA261127C00100000")
    amd_put = chain_row("O:AMD261127P00150000", cp="put", strike=150, delta=-0.45, underlying="AMD", spot=150.0)
    cursor = Cursor([nvda, amd_put])
    vertical = SimpleNamespace(spots={"NVDA": 100.0, "AMD": 150.0}, by_ticker={})
    first = rec.expression_catalog_lane(cursor, _plan(), "OS1", [(_signal("a"), True)], [_outcome("a")], vertical)
    reads = sum(1 for s, _ in cursor.statements if s == "CATALOG_SELECT")
    second = rec.expression_catalog_lane(cursor, _plan(), "OS2", [(_signal("b", -1, "AMD"), True)], [_outcome("b")],
                                         vertical)
    assert first["read"]["pairs"] == ["NVDA:call"] and second["read"]["pairs"] == ["AMD:put"]
    assert sum(1 for s, _ in cursor.statements if s == "CATALOG_SELECT") == reads + 1
    third = rec.expression_catalog_lane(cursor, _plan(), "OS1", [(_signal("a"), True)], [_outcome("a")], vertical)
    assert third["read"]["status"] == "CACHED" and sum(1 for s, _ in cursor.statements if s == "CATALOG_SELECT") == (
        reads + 1)
    assert second["signals"][0]["chain_v2"]["contract"] == "O:AMD261127P00150000"
    # A trimmed line elsewhere never empties the cached ranked lists.
    third["signals"][0]["chain_v2"]["ranked"].clear()
    again = rec.expression_catalog_lane(cursor, _plan(), "OS1", [(_signal("a"), True)], [_outcome("a")], vertical)
    assert again["signals"][0]["chain_v2"]["ranked"]


def test_the_line_counts_superseded_rows_and_empty_catalogs_per_window():
    """bd, Nov 21: windows often read after the next 5-min capture landed. Every row of the current table is then
    observed after the cutoff: the catalog is empty, and the line says so per window (never used, never guessed)."""
    later = CUTOFF + timedelta(seconds=40)
    rows = [chain_row("O:NVDA261127C00100000", observed=later), chain_row("O:NVDA261127C00101000", strike=101,
                                                                           observed=later)]
    document = rec.expression_catalog_lane(Cursor(rows), _plan(), "OS1", [(_signal(), True)], [_outcome()],
                                           SimpleNamespace(spots={"NVDA": 100.0}, by_ticker={}))
    assert document["window"] == {"pairs_read": 1, "underlyings": 1, "rows_read": 2, "rows_after_cutoff": 2,
                                  "rows_usable": 0, "catalogs_empty_after_cutoff": 1,
                                  "newest_capture_age_s_max": None}
    assert document["counts"]["catalogs_empty_after_cutoff"] == 1
    assert document["signals"][0]["chain_v2"]["status"] == "NO_CANDIDATES"
    assert document["catalogs"]["NVDA"]["after_cutoff"] == 2 and document["catalogs"]["NVDA"]["kept"] == 0
