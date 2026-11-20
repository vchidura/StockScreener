"""G106 W1-C (Nov 19 night): the offline Option-alert outcome recorder (realtime/options_alert_outcomes.py and
scripts/options_alert_outcomes.py). No database: the reader is exercised with a scripted cursor that accepts SELECTs
only; the acceptance reproduction on real Nov 18/19 data is in the ops evidence (W1C_GATES.md)."""
from __future__ import annotations

import csv
import dataclasses
import gzip
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from realtime import options_alert_outcomes as oao
from scripts import options_alert_outcomes as cli

UTC = timezone.utc
SESSION = date(2026, 11, 19)


def t(hhmmss: str, day: date = SESSION) -> datetime:
    h, m, *rest = (int(x) for x in hhmmss.split(":"))
    return datetime(day.year, day.month, day.day, h, m, rest[0] if rest else 0, tzinfo=UTC)


def clock(close: str = "21:00:00") -> oao.SessionClock:
    return oao.SessionClock(SESSION, t("14:30:00"), t(close),
                            lambda day: datetime(day.year, day.month, day.day, 21, 0, tzinfo=UTC))


def leg(ticker, side="BUY", mark=1.0, ratio=1, kind=None, expiry=None):
    parsed = oao.parse_contract_ticker(ticker)
    return {"side": side, "ratio": ratio, "model_mark": str(mark), "multiplier": 100, "contract_id": None,
            "contract_ticker": ticker, "contract_type": kind or parsed["contract_type"],
            "expiration_date": (expiry or parsed["expiration_date"]).isoformat(), "strike": str(parsed["strike"])}


def projection(legs, *, trig="15:00:00", mdt=None, detector="O1", direction=1, exit_deadline="21:00:00",
               underlyer="NVDA", structure=None):
    for index, item in enumerate(legs):
        item["leg_index"] = index
    return {
        "session_date": SESSION.isoformat(), "detector_id": detector, "underlyer": underlyer, "direction": direction,
        "triggered_at": t(trig).isoformat(), "exit_deadline": None if exit_deadline is None else t(exit_deadline).isoformat(),
        "outcome_status": "NOT_BOUND_TO_PROSPECTIVE_OUTCOMES", "hit_count": 1, "candidate_id": "c-1",
        "original_package": {"legs": legs, "market_data_time": t(mdt or trig).isoformat(), "structure_type": structure,
                             "status": "AVAILABLE", "capital_at_risk": "100"},
    }


def alert(legs, **kw) -> oao.OptionAlert:
    return oao.alert_from_projection(alert_id=kw.pop("alert_id", "a-1"), event_id="e-1", lifecycle="OPEN",
                                     projection=projection(legs, **kw))


def mark(ticker, at, bid, ask):
    return oao.Quote(ticker, at, at, bid, ask, oao.SOURCE_MARK)


def chain(ticker, observed, bid, ask, quote_age_s=10.0):
    return oao.Quote(ticker, observed, observed - timedelta(seconds=quote_age_s), bid, ask, oao.SOURCE_CHAIN,
                     ref=f"capture@{observed:%H:%M}")


C1 = "O:NVDA261120C00157500"
C2 = "O:NVDA261120C00160000"
ZERO_DTE = "O:QQQ261119P00672000"
POLICY = oao.OutcomePolicy()


# ---------------------------------------------------------------------------------------------------------------- parsing

def test_timestamps_from_psql_and_iso_forms():
    assert oao.parse_ts("2026-11-19 06:39:59.886-08") == datetime(2026, 11, 19, 14, 39, 59, 886000, tzinfo=UTC)
    assert oao.parse_ts("2026-11-18 15:09:13.02+00") == datetime(2026, 11, 18, 15, 9, 13, 20000, tzinfo=UTC)
    assert oao.parse_ts("2026-11-19T15:08:05.295919+00:00") == datetime(2026, 11, 19, 15, 8, 5, 295919, tzinfo=UTC)
    assert oao.parse_ts("2026-11-19T21:00:00Z") == t("21:00:00")
    assert oao.parse_ts("2026-11-19T16:00:00-0500") == t("21:00:00")
    assert oao.parse_ts("") is None and oao.parse_ts(None) is None
    with pytest.raises(ValueError, match="naive"):
        oao.parse_ts("2026-11-19 15:00:00")
    with pytest.raises(ValueError, match="naive"):
        oao.parse_ts(datetime(2026, 11, 19, 15))


def test_contract_ticker_parts():
    assert oao.parse_contract_ticker("O:NVDA261120C00157500") == {
        "root": "NVDA", "expiration_date": date(2026, 11, 20), "contract_type": "CALL", "strike": 157.5}
    assert oao.parse_contract_ticker("O:SPY261119P00738000")["contract_type"] == "PUT"
    assert oao.parse_contract_ticker("NVDA") is None


def test_alert_from_projection_entry_t0_structure():
    single = alert([leg(C1, mark=2.365)], trig="15:08:05", mdt="15:06:33")
    assert single.t0 == t("15:08:05")  # triggered after the package time
    assert single.entry_net == pytest.approx(2.365) and single.entry_dollars == pytest.approx(236.5)
    assert (single.structure, single.economics, single.side) == ("LONG_CALL", "DEBIT", "BULLISH")
    dv = alert([leg(C1, mark=0.81), leg(C2, "SELL", 0.405)], trig="15:38:15", mdt="15:39:59",
               structure="CALL_DEBIT_VERTICAL")
    assert dv.t0 == t("15:39:59")  # the package was priced after the trigger
    assert dv.entry_net == pytest.approx(0.405) and dv.structure == "CALL_DEBIT_VERTICAL"
    credit = alert([leg(C1, "SELL", 0.81), leg(C2, mark=0.405)], direction=-1)
    assert credit.entry_net == pytest.approx(-0.405)
    assert (credit.structure, credit.economics, credit.side) == ("CALL_CREDIT_VERTICAL", "CREDIT", "BEARISH")
    put = alert([leg(ZERO_DTE, mark=21.16)], detector="OS1", direction=-1)
    assert put.structure == "LONG_PUT" and put.detector == "OS1"


def test_alert_ticker_from_the_contract_map_and_package_problems():
    raw = leg(C1)
    raw["contract_ticker"] = None
    raw["contract_id"] = 42
    resolved = oao.alert_from_projection(alert_id="a", event_id=None, lifecycle="OPEN",
                                         projection=projection([raw]), ticker_by_contract={42: C1})
    assert resolved.legs[0].contract_ticker == C1 and resolved.package_problem() is None
    unresolved = oao.alert_from_projection(alert_id="a", event_id=None, lifecycle="OPEN", projection=projection([dict(raw)]))
    assert unresolved.package_problem() == "LEG_WITHOUT_CONTRACT_TICKER"
    assert alert([]).package_problem() == "NO_LEGS"
    no_mark = leg(C1)
    no_mark["model_mark"] = None
    assert alert([no_mark]).package_problem() == "LEG_WITHOUT_ENTRY_MARK"


def test_policy_validation_and_identity():
    with pytest.raises(ValueError):
        oao.OutcomePolicy(horizons_min=(0,))
    with pytest.raises(ValueError):
        oao.OutcomePolicy(source_order=("MARK", "MARK"))
    with pytest.raises(ValueError):
        oao.OutcomePolicy(source_order=("JOURNAL",))
    with pytest.raises(ValueError):
        oao.OutcomePolicy(chain_lookup="LATEST")
    assert oao.OutcomePolicy().sha256 == oao.OutcomePolicy().sha256
    assert oao.OutcomePolicy(max_leg_skew_s=6).sha256 != oao.OutcomePolicy().sha256
    assert oao.OutcomePolicy().identity()["version"] == oao.POLICY_VERSION


# ---------------------------------------------------------------------------------------------------------------- outcomes

def test_reproduces_the_hand_built_nov19_aapl_row_from_real_capture_rows():
    """EOD_O1_F0DTE.md 1a row 1: AAPL 15:08:05, B AAPL261125C355 at 2.365 -> -13.3 / -14.0 / +1.5 / close +1.1."""
    ticker = "O:AAPL261125C00355000"
    rows = [  # (observed_at, bid, ask, quote_at) of the saved E:HH:MM captures
        ("15:21:00.673199", 2.20, 2.32, "15:20:54.600721"), ("15:26:04.092431", 2.00, 2.10, "15:26:01.351738"),
        ("15:36:09.452083", 2.01, 2.13, "15:35:52.201089"), ("15:41:04.381471", 1.96, 2.11, "15:41:01.779441"),
        ("16:06:07.684867", 2.26, 2.44, "16:06:02.347384"), ("16:11:08.206963", 2.33, 2.47, "16:11:06.034852"),
        ("20:51:16.434140", 2.21, 2.34, "20:51:11.348200"), ("20:56:14.652936", 2.32, 2.46, "20:56:12.102189"),
    ]
    book = oao.QuoteBook(oao.Quote(ticker, oao.parse_ts(f"2026-11-19T{o}+00:00"), oao.parse_ts(f"2026-11-19T{q}+00:00"),
                                   b, a, oao.SOURCE_CHAIN) for o, b, a, q in rows)
    a = oao.alert_from_projection(alert_id="77d2f81d", event_id=None, lifecycle="OPEN", projection=projection(
        [leg(ticker, mark=2.365)], trig="15:08:05", mdt="15:06:33", underlyer="AAPL"))
    rec = oao.outcome_record(a, book, clock(), POLICY)
    got = [round(rec["horizons"][k]["return_mid_pct"], 1) for k in ("+15", "+30", "+60")]
    assert got == [-13.3, -14.0, 1.5]
    assert round(rec["close"]["return_mid_pct"], 1) == 1.1
    assert rec["close"]["source"] == "CHAIN" and rec["close"]["quote_times"] == ["2026-11-19T20:56:14.652936+00:00"]
    assert rec["exit"]["return_mid_pct"] == rec["close"]["return_mid_pct"]  # exit deadline = the close
    # conservative: a bought leg sells at the bid (2.32 vs entry 2.365)
    assert rec["close"]["return_cons_pct"] == pytest.approx((2.32 - 2.365) / 2.365 * 100, abs=1e-3)


def test_mark_first_then_chain_fallback_and_reasons():
    a = alert([leg(C1, mark=1.0)], trig="15:00:00")
    book = oao.QuoteBook([
        mark(C1, t("15:15:00"), 1.10, 1.20),        # +15: MARK at the target
        chain(C1, t("15:16:30"), 1.30, 1.40),
        chain(C1, t("15:31:30"), 0.90, 1.00),        # +30: no mark within 300 s -> CHAIN
        mark(C1, t("15:40:00"), 0.70, 0.80),         # 10 min after +30: too late for MARK, the capture wins
        chain(C1, t("20:56:30"), 0.40, 0.50),
    ])
    rec = oao.outcome_record(a, book, clock(), POLICY)
    h15, h30, h60 = (rec["horizons"][k] for k in ("+15", "+30", "+60"))
    assert (h15["source"], h15["return_mid_pct"], h15["lag_s"]) == ("MARK", pytest.approx(15.0), 0.0)
    assert (h30["source"], h30["return_mid_pct"]) == ("CHAIN", pytest.approx(-5.0))
    # +60 = 16:00: nothing within 300 s (MARK) / 600 s (CHAIN); a later quote exists -> STALE
    assert (h60["status"], h60["reason"]) == ("MISSING", "STALE")
    assert "NEXT_QUOTE_AFTER_MAX_LAG" in h60["detail"]
    assert rec["close"]["source"] == "CHAIN" and rec["close"]["return_mid_pct"] == pytest.approx(-55.0)


def test_a_late_mark_is_used_only_when_nothing_closer_values_the_point():
    a = alert([leg(C1, mark=1.0)], trig='15:00:00')
    late_only = oao.QuoteBook([mark(C1, t('15:23:00'), 1.3, 1.3)])  # 8 min after +15, beyond the MARK age
    h = oao.outcome_record(a, late_only, clock(), POLICY)['horizons']['+15']
    assert (h['source'], h['return_mid_pct'], h['lag_s']) == ('MARK_LATE', pytest.approx(30.0), 480.0)
    strict = oao.outcome_record(a, late_only, clock(), oao.OutcomePolicy(late_marks=False))['horizons']['+15']
    assert strict['reason'] == 'STALE' and 'NEXT_QUOTE_AFTER_MAX_LAG' in strict['detail']
    with_capture = oao.QuoteBook([mark(C1, t('15:23:00'), 1.3, 1.3), chain(C1, t('15:17:00'), 1.1, 1.1)])
    assert oao.outcome_record(a, with_capture, clock(), POLICY)['horizons']['+15']['source'] == 'CHAIN'


def test_after_close_expired_and_no_quote():
    late = alert([leg(C1)], trig="20:30:00")
    zero_dte = alert([leg(ZERO_DTE, mark=20.0)], trig="20:50:00", detector="OS1", direction=-1, underlyer="QQQ")
    book = oao.QuoteBook([mark(C1, t("20:45:00"), 1.0, 1.1), mark(ZERO_DTE, t("20:57:57"), 22.0, 22.2)])
    rec = oao.outcome_record(late, book, clock(), POLICY)
    assert rec["horizons"]["+15"]["status"] == "OK"  # 20:45 target, the 20:45:00 mark
    assert rec["horizons"]["+30"]["reason"] == "NO_QUOTE"  # 21:00 target: nothing at or after it before the close
    assert rec["horizons"]["+60"]["reason"] == "AFTER_CLOSE"
    # the close: the 20:45 mark is after t0 but older than the MARK age (300 s) at 21:00
    assert rec["close"]["reason"] == "STALE" and "LAST_QUOTE_OLDER_THAN_MAX_AGE" in rec["close"]["detail"]
    after_last = oao.outcome_record(alert([leg(C1)], trig="20:50:00"), book, clock(), POLICY)
    assert after_last["close"]["reason"] == "NO_QUOTE" and "NONE_AFTER_T0" in after_last["close"]["detail"]
    rec0 = oao.outcome_record(zero_dte, book, clock(), POLICY)
    assert rec0["horizons"]["+15"]["reason"] == "EXPIRED"  # 21:05 is after the 0DTE expiry
    assert rec0["close"]["status"] == "OK" and rec0["close"]["return_mid_pct"] == pytest.approx(10.5)
    after = alert([leg(C1)], trig="21:00:06")
    rec_after = oao.outcome_record(after, book, clock(), POLICY)
    assert {rec_after["close"]["reason"], rec_after["horizons"]["+15"]["reason"]} == {"AFTER_CLOSE"}
    assert rec_after["excursion"]["reason"] == "AFTER_CLOSE"


def test_horizon_without_any_quote_and_no_package():
    a = alert([leg(C1)], trig="15:00:00")
    rec = oao.outcome_record(a, oao.QuoteBook([mark(C2, t("15:15:00"), 1, 1.1)]), clock(), POLICY)
    assert rec["horizons"]["+15"]["reason"] == "NO_QUOTE" and "NO_ROWS" in rec["horizons"]["+15"]["detail"]
    empty = alert([], trig="15:00:00")
    rec2 = oao.outcome_record(empty, oao.QuoteBook([mark(C1, t("15:15:00"), 1, 1.1)]), clock(), POLICY)
    assert {rec2["horizons"]["+15"]["reason"], rec2["close"]["reason"], rec2["excursion"]["reason"]} == {"NO_PACKAGE"}
    assert rec2["structure"] == "NO_PACKAGE" and rec2["entry_net"] is None
    no_sources = oao.outcome_record(a, oao.QuoteBook(), clock(), POLICY)
    assert no_sources["close"]["detail"] == "NO_QUOTE_SOURCES_LOADED"


def test_stale_chain_rows_and_the_close_age():
    a = alert([leg(C1)], trig="15:00:00")
    book = oao.QuoteBook([
        chain(C1, t("15:16:00"), 1.0, 1.2, quote_age_s=900),   # NBBO 15 min old at capture: STALE, skipped
        chain(C1, t("15:21:00"), 1.4, 1.6),
        chain(C1, t("20:45:00"), 0.5, 0.6),                      # 15 min before the close: too old for the close
    ])
    rec = oao.outcome_record(a, book, clock(), POLICY)
    assert rec["horizons"]["+15"]["quote_times"] == [t("15:21:00").isoformat()]
    assert rec["horizons"]["+15"]["return_mid_pct"] == pytest.approx(50.0)
    assert rec["close"]["reason"] == "STALE" and "LAST_QUOTE_OLDER_THAN_MAX_AGE" in rec["close"]["detail"]
    only_stale = oao.QuoteBook([chain(C1, t("15:16:00"), 1.0, 1.2, quote_age_s=900)])
    rec2 = oao.outcome_record(a, only_stale, clock(), POLICY)
    assert rec2["horizons"]["+15"]["reason"] == "STALE" and "QUOTE_AGE" in rec2["horizons"]["+15"]["detail"]


def test_vertical_legs_are_valued_at_one_time_never_across_cutoffs():
    dv = alert([leg(C1, mark=0.81), leg(C2, "SELL", 0.405)], trig="15:39:59")
    book = oao.QuoteBook([
        mark(C1, t("15:54:59"), 1.00, 1.02),   # leg 1 marked at the 15:55 cutoff
        mark(C2, t("15:57:06"), 0.50, 0.52),   # leg 2 only at the next window
        mark(C1, t("15:57:06"), 0.90, 0.92),   # both at 15:57:06
        mark(C2, t("20:54:57"), 0.15, 0.17),   # the close: leg 2's earlier mark is not paired with leg 1's
        mark(C1, t("20:57:57"), 0.20, 0.22), mark(C2, t("20:57:57"), 0.10, 0.12),
    ])
    rec = oao.outcome_record(dv, book, clock(), POLICY)
    h15 = rec["horizons"]["+15"]
    assert h15["quote_times"] == [t("15:57:06").isoformat()] * 2 and h15["leg_skew_s"] == 0.0
    assert h15["value_mid"] == pytest.approx(0.91 - 0.51)
    assert rec["close"]["quote_times"] == [t("20:57:57").isoformat()] * 2
    assert rec["close"]["value_mid"] == pytest.approx(0.21 - 0.11)
    # conservative: sell the long at the bid, buy back the short at the ask
    assert rec["close"]["value_cons"] == pytest.approx(0.20 - 0.12)
    apart = oao.QuoteBook([mark(C1, t("15:55:00"), 1, 1.02), mark(C2, t("15:58:00"), 0.5, 0.52)])
    rec2 = oao.outcome_record(dv, apart, clock(), POLICY)
    assert rec2["horizons"]["+15"]["reason"] == "STALE"
    assert "LEGS_WITHIN_5S" in rec2["horizons"]["+15"]["detail"]


def test_mixed_sources_when_no_single_source_has_every_leg():
    dv = alert([leg(C1, mark=0.81), leg(C2, "SELL", 0.405)], trig="15:00:00")
    near = oao.QuoteBook([mark(C1, t("15:16:00"), 1.0, 1.1), chain(C2, t("15:16:02"), 0.5, 0.6)])
    rec = oao.outcome_record(dv, near, clock(), POLICY)
    assert rec["horizons"]["+15"]["source"] == "MIXED"
    assert rec["horizons"]["+15"]["leg_sources"] == ["MARK", "CHAIN"]
    no_mix = oao.outcome_record(dv, near, clock(), oao.OutcomePolicy(allow_mixed=False))
    assert no_mix["horizons"]["+15"]["reason"] == "NO_QUOTE"


def test_credit_package_signs_and_zero_bid():
    credit = alert([leg(C1, "SELL", 1.00), leg(C2, mark=0.40)], direction=-1, trig="15:00:00")
    book = oao.QuoteBook([mark(C1, t("15:15:00"), 0.50, 0.60), mark(C2, t("15:15:00"), 0.0, 0.10)])
    rec = oao.outcome_record(credit, book, clock(), POLICY)
    h = rec["horizons"]["+15"]
    # entry -0.60 (credit); value -0.55 + 0.05 = -0.50: the package made 0.10 = +16.7% of the credit
    assert rec["entry_net"] == pytest.approx(-0.60) and h["value_mid"] == pytest.approx(-0.50)
    assert h["return_mid_pct"] == pytest.approx(100 * 0.10 / 0.60, abs=1e-3)
    assert h["value_cons"] == pytest.approx(-0.60 + 0.0) and h["flags"] == ["ZERO_BID"]
    strict = oao.outcome_record(credit, book, clock(), oao.OutcomePolicy(allow_zero_bid=False))
    assert strict["horizons"]["+15"]["reason"] == "NO_QUOTE" and "ZERO_BID" in strict["horizons"]["+15"]["detail"]


def test_crossed_or_one_sided_quotes_are_not_used():
    a = alert([leg(C1)], trig="15:00:00")
    book = oao.QuoteBook([mark(C1, t("15:15:00"), 1.2, 1.1), chain(C1, t("15:16:00"), None, 1.0)])
    rec = oao.outcome_record(a, book, clock(), POLICY)
    assert rec["horizons"]["+15"]["reason"] == "NO_QUOTE"
    assert "CROSSED" in rec["horizons"]["+15"]["detail"] and "ONE_SIDED" in rec["horizons"]["+15"]["detail"]


def test_exit_deadline_rules():
    a = alert([leg(C1)], trig="15:00:00", exit_deadline="16:00:00")
    book = oao.QuoteBook([mark(C1, t("15:58:00"), 1.5, 1.6), mark(C1, t("20:58:00"), 0.5, 0.6)])
    rec = oao.outcome_record(a, book, clock(), POLICY)
    assert rec["exit"]["return_mid_pct"] == pytest.approx(55.0) and rec["exit"]["basis"] == "EXIT_DEADLINE"
    assert rec["close"]["return_mid_pct"] == pytest.approx(-45.0)
    assert rec["excursion"]["end"] == t("16:00:00").isoformat()  # MAE/MFE stop at the exit
    next_day = dataclasses.replace(alert([leg(C1)], trig="15:00:00"), exit_deadline=t("21:00:00") + timedelta(days=1))
    later = oao.outcome_record(next_day, book, clock(), POLICY)
    assert later["exit"]["reason"] == "AFTER_CLOSE" and later["close"]["status"] == "OK"
    missing = oao.outcome_record(alert([leg(C1)], trig="15:00:00", exit_deadline=None), book, clock(), POLICY)
    assert missing["exit"]["basis"] == "SESSION_CLOSE_NO_EXIT_DEADLINE"
    assert missing["exit"]["return_mid_pct"] == missing["close"]["return_mid_pct"]


def test_excursion_min_max_between_t0_and_exit():
    a = alert([leg(C1, mark=1.0)], trig="15:00:00")
    book = oao.QuoteBook([
        mark(C1, t("14:55:00"), 3.0, 3.0),     # before t0: ignored
        mark(C1, t("15:05:00"), 1.2, 1.2),
        mark(C1, t("15:10:00"), 0.6, 0.6),
        chain(C1, t("15:12:00"), 1.5, 1.5),
        mark(C1, t("20:58:00"), 0.9, 0.9),
    ])
    exc = oao.outcome_record(a, book, clock(), POLICY)["excursion"]
    assert exc["mae_pct"] == pytest.approx(-40.0) and exc["mae_at"] == t("15:10:00").isoformat()
    assert exc["mfe_pct"] == pytest.approx(50.0) and exc["mfe_at"] == t("15:12:00").isoformat()
    assert exc["points_by_source"]["MARK"] == 3 and exc["points_by_source"]["CHAIN"] == 1
    up_only = oao.QuoteBook([mark(C1, t("15:05:00"), 1.2, 1.2)])
    exc2 = oao.outcome_record(a, up_only, clock(), POLICY)["excursion"]
    assert exc2["mae_pct"] == 0.0 and exc2["mae_at"] is None and exc2["path_min_pct"] == pytest.approx(20.0)


def test_nearest_chain_lookup():
    a = alert([leg(C1)], trig="15:00:00")
    book = oao.QuoteBook([chain(C1, t("15:13:30"), 1.0, 1.0), chain(C1, t("15:18:30"), 2.0, 2.0)])
    after = oao.outcome_record(a, book, clock(), POLICY)["horizons"]["+15"]
    nearest = oao.outcome_record(a, book, clock(), oao.OutcomePolicy(chain_lookup="NEAREST"))["horizons"]["+15"]
    assert after["value_mid"] == 2.0 and nearest["value_mid"] == 1.0


def test_file_source_and_source_order():
    a = alert([leg(C1)], trig="15:00:00")
    rows = [{"contract_ticker": C1, "valid_at": "2026-11-19T15:15:00+00:00", "bid": "1.5", "ask": "1.7"},
            {"contract_ticker": C2, "valid_at": "2026-11-19T15:15:00+00:00", "bid": "9", "ask": "9"}]
    quotes = oao.file_quotes_from_rows(rows, origin="journal_minutes.csv", tickers={C1})
    assert len(quotes) == 1 and quotes[0].quote_at == quotes[0].valid_at
    book = oao.QuoteBook(quotes + [mark(C1, t("15:15:00"), 1.0, 1.0)])
    assert oao.outcome_record(a, book, clock(), POLICY)["horizons"]["+15"]["source"] == "MARK"
    file_first = oao.OutcomePolicy(source_order=("FILE", "MARK"))
    h = oao.outcome_record(a, book, clock(), file_first)["horizons"]["+15"]
    assert h["source"] == "FILE" and h["value_mid"] == pytest.approx(1.6)


def test_t0_basis_trigger_reproduces_the_nov18_hand_built_horizons():
    dv = alert([leg(C1, mark=0.81), leg(C2, "SELL", 0.405)], trig="16:02:10", mdt="16:04:59")
    book = oao.QuoteBook([mark(C1, t("16:18:00"), 1.0, 1.0), mark(C2, t("16:18:00"), 0.5, 0.5),
                          mark(C1, t("16:20:00"), 2.0, 2.0), mark(C2, t("16:20:00"), 0.5, 0.5)])
    default = oao.outcome_record(dv, book, clock(), POLICY)
    trigger = oao.outcome_record(dv, book, clock(), oao.OutcomePolicy(t0_basis="TRIGGER"))
    assert default["t0"] == t("16:04:59").isoformat() and trigger["t0"] == t("16:02:10").isoformat()
    assert default["horizons"]["+15"]["quote_times"][0] == t("16:20:00").isoformat()
    assert trigger["horizons"]["+15"]["quote_times"][0] == t("16:18:00").isoformat()
    assert trigger["entry_net"] == default["entry_net"]  # the entry is the package's marks either way
    with pytest.raises(ValueError):
        oao.OutcomePolicy(t0_basis="FIRST_SEEN")


def test_session_clock_without_and_with_a_calendar():
    plain = oao.session_clock(date(2026, 11, 19))
    assert (plain.open_at, plain.close_at) == (t("14:30:00"), t("21:00:00"))
    assert plain.expiry_cutoff(date(2026, 11, 20)) == datetime(2026, 11, 20, 21, 0, tzinfo=UTC)

    class Calendar:
        def session_open(self, d):
            return datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC)

        def session_close(self, d):
            return datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)  # a half-day

        def expiration_cutoff(self, d):
            return datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)

    half = oao.session_clock(date(2026, 11, 27), Calendar())
    assert half.close_at == datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
    override = oao.session_clock(date(2026, 11, 19), close_override=t("20:00:00"))
    assert override.close_at == t("20:00:00")


# ---------------------------------------------------------------------------------------------------------------- readers

class ScriptedCursor:
    """A read-only stand-in: answers the reader's SELECTs from tables and refuses anything else."""

    def __init__(self, tables, daily_exists=True):
        self.tables = tables
        self.daily_exists = daily_exists
        self.statements = []
        self.description = None
        self._rows = []

    def execute(self, sql, params):
        text = " ".join(sql.split())
        assert text.upper().startswith("SELECT"), text
        assert not any(word in text.upper() for word in ("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP"))
        self.statements.append((text, params))
        if "FROM rt.alert_current" in text:
            rows = self.tables["alerts"]
        elif "FROM ref.option_contracts" in text:
            rows = [r for r in self.tables["contracts"] if r["contract_id"] in params["contract_ids"]]
        elif "FROM rt.option_packages" in text:
            rows = [r for r in self.tables["packages"] if r["candidate_id"] in params["candidate_ids"]]
        elif "FROM rt.option_mark_evidence" in text:
            rows = [r for r in self.tables["marks"] if r["instrument_id"] in params["instrument_ids"]
                    and params["start"] <= r["market_time"] <= params["end"]]
        elif "to_regclass" in text:
            present = params["relation"] != "rt.option_breadth_daily" or self.daily_exists
            rows = [{"relation": params["relation"] if present else None}]
        elif "FROM rt.option_breadth_current" in text or "FROM rt.option_breadth_daily" in text:
            name = "breadth_current" if "current" in text else "breadth_daily"
            rows = [r for r in self.tables[name] if r["contract_ticker"] in params["tickers"]]
        else:
            raise AssertionError(text)
        self._rows = rows
        self.description = [(k,) for k in (rows[0].keys() if rows else ["x"])]

    def fetchall(self):
        return list(self._rows)


def _db_tables():
    raw = leg(C1, mark=1.0)
    raw["contract_ticker"] = None  # the reader resolves it from ref.option_contracts
    raw["contract_id"] = 7
    proj = projection([raw], trig="15:00:00")
    return {
        "alerts": [{"alert_id": "a-1", "event_id": "e-1", "alert_kind": "OPTION", "lifecycle": "OPEN", "projection": proj},
                   {"alert_id": "a-2", "event_id": "e-2", "alert_kind": "OPTION", "lifecycle": "OPEN",
                    "projection": {**proj, "detector_id": "O3"}}],
        "contracts": [{"contract_id": 7, "contract_ticker": C1, "instrument_id": 70}],
        "packages": [{"candidate_id": "c-1", "exit_deadline": t("21:00:00")}],
        "marks": [{"evidence_id": "m1", "instrument_id": 70, "contract_id": 7, "market_time": t("15:15:00"),
                   "bid": 1.1, "ask": 1.3, "mark": 1.2},
                  {"evidence_id": "m0", "instrument_id": 70, "contract_id": 7, "market_time": t("13:00:00"),
                   "bid": 9, "ask": 9, "mark": 9}],
        "breadth_current": [{"session_date": SESSION, "contract_ticker": C1, "bid": 0.4, "ask": 0.6,
                             "quote_at": t("20:56:50"), "equity_cutoff": t("20:55:00"), "observed_at": t("20:57:00")}],
        "breadth_daily": [{"session_date": SESSION, "contract_ticker": C1, "bid": 0.4, "ask": 0.6,
                           "quote_at": t("20:56:50"), "equity_cutoff": t("20:55:00"), "observed_at": t("20:57:00")}],
    }


def test_reader_uses_selects_only_and_maps_alerts_marks_and_breadth():
    cursor = ScriptedCursor(_db_tables())
    alerts, quotes, counts = oao.read_session_from_cursor(cursor, SESSION, clock(), detectors=oao.DEFAULT_DETECTORS)
    assert [a.alert_id for a in alerts] == ["a-1"]  # O3 is not an outcome detector
    assert alerts[0].legs[0].contract_ticker == C1
    assert counts["mark_rows"] == 1  # the pre-session mark is outside the read window
    book = oao.QuoteBook(quotes)
    assert book.counts() == {"MARK": {"contracts": 1, "quotes": 1}, "CHAIN": {"contracts": 1, "quotes": 1}}
    rec = oao.outcome_record(alerts[0], book, clock(), POLICY)
    assert rec["horizons"]["+15"]["return_mid_pct"] == pytest.approx(20.0)
    assert rec["close"]["source"] == "CHAIN" and rec["close"]["return_mid_pct"] == pytest.approx(-50.0)
    absent = ScriptedCursor(_db_tables(), daily_exists=False)
    _, _, counts2 = oao.read_session_from_cursor(absent, SESSION, clock())
    assert counts2["rt.option_breadth_daily"] == "ABSENT"


def test_file_readers_and_chain_prefilter(tmp_path):
    chain_dir = tmp_path / "chains" / "1525"
    chain_dir.mkdir(parents=True)
    with gzip.open(chain_dir / "NVDA.csv.gz", "wt", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=oao.BREADTH_COLUMNS)
        writer.writeheader()
        for ticker, bid in ((C1, "1.0"), (C2, "2.0"), ("O:NVDA261120C00200000", "0.01")):
            writer.writerow({**{c: "" for c in oao.BREADTH_COLUMNS}, "session_date": "2026-11-19",
                             "contract_ticker": ticker, "bid": bid, "ask": "2.5", "quote_at": "2026-11-19T15:26:01+00:00",
                             "equity_cutoff": "2026-11-19T15:25:00+00:00", "observed_at": "2026-11-19T15:26:04+00:00"})
    files = oao.chain_capture_files(tmp_path / "chains")
    assert [p.name for p in files] == ["NVDA.csv.gz"]
    rows = oao.read_csv_rows_matching(files[0], {C1})
    assert [r["contract_ticker"] for r in rows] == [C1]
    quotes = oao.chain_quotes_from_rows(rows, origin="capture", tickers={C1}, session_date=SESSION)
    assert quotes[0].ref == "capture@15:25" and quotes[0].valid_at == t("15:26:04")
    marks_csv = tmp_path / "marks.csv"
    marks_csv.write_text("instrument_id,contract_id,contract_ticker,market_time,bid,ask,mark\n"
                         f"70,7,{C1},2026-11-19 07:15:00-08,1.1,1.3,1.2\n", encoding="utf-8")
    marks = oao.mark_quotes_from_rows(oao.read_rows(marks_csv), tickers={C1})
    assert marks[0].valid_at == t("15:15:00") and marks[0].source == "MARK"


# ---------------------------------------------------------------------------------------------------------------- CLI

def _write_inputs(tmp_path: Path) -> dict:
    alerts_csv = tmp_path / "alerts.csv"
    with alerts_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["alert_id", "event_id", "lifecycle", "session_date", "detector_id", "proj"])
        writer.writeheader()
        for alert_id, det, legs, trig in (
                ("a-1", "O1", [leg(C1, mark=1.0)], "15:00:00"),
                ("a-2", "O1", [leg(C1, mark=0.81), leg(C2, "SELL", 0.405)], "15:10:00"),
                ("a-3", "OS1", [leg(ZERO_DTE, mark=20.0)], "18:44:47"),
                ("a-4", "O3", [leg(C1)], "15:00:00")):
            proj = projection(legs, trig=trig, detector=det, underlyer="QQQ" if det == "OS1" else "NVDA")
            writer.writerow({"alert_id": alert_id, "event_id": f"e-{alert_id}", "lifecycle": "OPEN",
                             "session_date": "2026-11-19", "detector_id": det, "proj": json.dumps(proj)})
    marks_csv = tmp_path / "marks.csv"
    lines = ["instrument_id,contract_id,contract_ticker,market_time,bid,ask,mark"]
    for ticker, hhmm, bid, ask in ((C1, "15:15:00", 1.1, 1.3), (C1, "15:25:00", 0.9, 1.0), (C2, "15:25:00", 0.4, 0.45),
                                   (ZERO_DTE, "19:00:00", 22.0, 22.4), (C1, "20:57:57", 0.5, 0.6),
                                   (C2, "20:57:57", 0.2, 0.25), (ZERO_DTE, "20:57:57", 25.0, 25.4)):
        lines.append(f"1,1,{ticker},2026-11-19 {hhmm}+00,{bid},{ask},{(bid + ask) / 2}")
    marks_csv.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"alerts": alerts_csv, "marks": marks_csv}


def test_cli_writes_jsonl_and_summary_from_files(tmp_path, capsys):
    paths = _write_inputs(tmp_path)
    out = tmp_path / "out"
    code = cli.main(["--session-date", "2026-11-19", "--alerts-file", str(paths["alerts"]),
                     "--marks-file", str(paths["marks"]), "--out-dir", str(out), "--no-calendar"])
    assert code == 0
    records = [json.loads(line) for line in (out / "outcomes.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [r["alert_id"] for r in records] == ["a-1", "a-2", "a-3"]  # t0 order; O3 is not recorded
    assert all(r["schema"] == oao.SCHEMA for r in records)
    by_id = {r["alert_id"]: r for r in records}
    assert by_id["a-1"]["horizons"]["+15"]["return_mid_pct"] == pytest.approx(20.0)
    assert by_id["a-2"]["horizons"]["+15"]["value_mid"] == pytest.approx(0.95 - 0.425)
    assert by_id["a-3"]["close"]["return_mid_pct"] == pytest.approx((25.2 - 20.0) / 20.0 * 100)
    summary = (out / "summary.md").read_text(encoding="utf-8")
    for heading in ("## By detector", "## By detector / name", "## By detector / side", "## By detector / structure",
                    "## Quote source per outcome", "## Every alert"):
        assert heading in summary
    tables = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    by_det = {row["group"]["detector"]: row for row in tables["tables"]["detector"]}
    assert by_det["O1"]["alerts"] == 2 and by_det["OS1"]["metrics"]["close"]["n"] == 1
    run = json.loads((out / "run.json").read_text(encoding="utf-8"))
    assert run["policy_sha256"] == oao.OutcomePolicy().sha256 and run["inputs"]["alerts_file"]["alerts"] == 3
    assert "OUTCOMES session=2026-11-19 alerts=3" in capsys.readouterr().out


def test_cli_argument_rules(tmp_path):
    with pytest.raises(SystemExit):
        cli.parse_args(["--session-date", "2026-11-19", "--out-dir", str(tmp_path)])
    with pytest.raises(SystemExit):
        cli.parse_args(["--session-date", "2026-11-19", "--out-dir", str(tmp_path), "--dsn-file", "x",
                        "--alerts-file", "y"])
    args = cli.parse_args(["--session-date", "2026-11-19", "--out-dir", str(tmp_path), "--alerts-file", "a",
                           "--sources", "chain,mark", "--horizons", "5,15"])
    assert args.sources == ("CHAIN", "MARK") and args.horizons == (5, 15)


def test_cli_read_only_transaction_sets_the_role_and_refuses_a_writable_session(monkeypatch, tmp_path):
    statements = []

    class Cursor:
        def __init__(self, read_only):
            self.read_only = read_only

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, statement, params=None):
            statements.append(statement if isinstance(statement, str) else repr(statement))

        def fetchone(self):
            return {"ro": self.read_only, "default_ro": self.read_only}

    class Conn:
        def __init__(self, read_only):
            self.read_only, self.closed, self.rolled_back = read_only, False, False

        def set_session(self, **kw):
            assert kw == {"readonly": True}

        def cursor(self, cursor_factory=None):
            return Cursor(self.read_only)

        def rollback(self):
            self.rolled_back = True

        def close(self):
            self.closed = True

    import psycopg2

    made, seen = [], {}

    def connect(read_only):
        def _connect(dsn, **kw):
            seen.update(kw)
            made.append(Conn(read_only))
            return made[-1]
        return _connect

    dsn = tmp_path / "dsn"
    dsn.write_text("postgresql://example/db", encoding="utf-8")
    monkeypatch.setattr(psycopg2, "connect", connect("on"))
    with cli.read_only_cursor(dsn, "stocks_realtime_v2") as cursor:
        assert cursor.read_only == "on"
    assert statements[0] == "SET TRANSACTION READ ONLY" and "stocks_realtime_v2_app" in statements[1]
    assert made[-1].rolled_back and made[-1].closed
    assert "default_transaction_read_only=on" in seen["options"]
    monkeypatch.setattr(psycopg2, "connect", connect("off"))
    with pytest.raises(RuntimeError, match="read-only session check failed"):
        with cli.read_only_cursor(dsn, ""):
            raise AssertionError("must not be reached")
    assert made[-1].closed
