"""G106 A3 (Nov 25 2026): no 0DTE contract on Nov 25 - the v4 product of a daily-listing name in a holiday week.

`v4_product_kind` needs 4 listed expiries in DTE 0..6; it counted the short-expiry evidence, which stops at DTE 5. On
Tue / Wed before Thanksgiving DTE 0..5 holds 3 sessions, so SPY / QQQ / IWM became WEEKLY_EXPIRY (no SAME_DAY bucket).
`REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION` (Options lifecycle): OFF = as before; RECORD = one line, nothing else; ON =
the evidence carries the catalog's listing to DTE 6 (memory only: no payload or hash changes)."""
from __future__ import annotations

import io
import json
from collections import Counter
from contextlib import redirect_stderr
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from realtime.advanced_options_activity_momentum_c6 import (
    LEGACY_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    PRODUCT_RECOGNITION_WINDOW_DAYS,
    SUCCESSOR_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    V4_ACTIVITY_MOMENTUM_PROFILE_VERSION,
    activity_momentum_allocation_from_payload,
    activity_momentum_allocation_payload,
    activity_momentum_short_expiry_evidence_from_payload,
    activity_momentum_short_expiry_evidence_payload,
    allocate_activity_momentum,
    listed_recognition_expiries,
    load_activity_momentum_profile,
    resolve_activity_momentum_selection,
    v4_product_kind,
)
from realtime.advanced_options_automatic_preparation import PostgresAutomaticOptionsPreparationExecutor
from realtime.advanced_options_product_recognition import (
    PRODUCT_RECOGNITION_RECORD_EVENT,
    PRODUCT_RECOGNITION_RECORD_FAILED_EVENT,
    PRODUCT_RECOGNITION_SETTING,
    PRODUCT_RECOGNITION_SETTING_EVENT,
    ProductRecognitionMode,
    log_product_recognition_setting,
    parse_product_recognition_mode,
    product_recognition_mode,
    record_product_recognition,
)
from realtime.advanced_options_same_day_admission import SAME_DAY_ADMISSION_SETTING, SameDayAdmissionMode
from realtime.advanced_options_selection_c6 import OptionSide
from realtime.advanced_options_slot_selection import SLOT_SELECTION_SETTING, SlotSelectionMode
from realtime.advanced_options_slot_side_balance import SLOT_SIDE_BALANCE_SETTING, SlotSideBalanceMode
from realtime.advanced_options_stock_same_day import STOCK_SAME_DAY_SETTING, StockSameDayMode
from tests.realtime.test_advanced_options_activity_momentum_c6 import _candidate, _expiry_calendar
from tests.realtime.test_options_stock_same_day_d5 import REVISION_ID, WEDNESDAY, _executor, _raw_capture

UTC = timezone.utc
THANKSGIVING = date(2026, 11, 26)
CHRISTMAS = date(2026, 12, 25)
NEW_YEAR = date(2027, 1, 1)
HOLIDAYS = {THANKSGIVING, CHRISTMAS, NEW_YEAR}


def _sessions(start: date, days: int = 21) -> list[date]:
    return [start + timedelta(days=n) for n in range(days)
            if (start + timedelta(days=n)).weekday() < 5 and start + timedelta(days=n) not in HOLIDAYS]


def _listing(session: date, kind: str) -> tuple[date, ...]:
    """Listed expiries from `session`: DAILY = every session; MWF = Mon / Wed / Fri sessions; FRIDAY = Fridays (the
    week's last session when Friday is a holiday)."""
    days = _sessions(session)
    if kind == "DAILY":
        return tuple(days)
    if kind == "MWF":
        return tuple(value for value in days if value.weekday() in (0, 2, 4))
    weeks: dict[date, date] = {}
    for value in days:
        monday = value - timedelta(days=value.weekday())
        weeks[monday] = max(weeks.get(monday, value), value)
    return tuple(sorted(weeks.values()))


def _evidence(session: date, kind: str, *, window: bool):
    listing = _listing(session, kind)
    return SimpleNamespace(
        candidate_expiries=tuple(value for value in listing if (value - session).days <= 5),
        recognition_expiries=(
            tuple(value for value in listing if (value - session).days <= PRODUCT_RECOGNITION_WINDOW_DAYS)
            if window else ()
        ),
    )


# --- the product test -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("session", [date(2026, 11, 24), date(2026, 11, 25), date(2026, 12, 22), date(2026, 12, 23),
                                     date(2026, 12, 24), date(2026, 12, 29), date(2026, 12, 30), date(2026, 12, 31)])
def test_a_holiday_week_took_a_daily_product_for_a_weekly_one_and_the_window_restores_it(session):
    assert v4_product_kind(_evidence(session, "DAILY", window=False), session) == "WEEKLY_EXPIRY"  # the defect
    assert v4_product_kind(_evidence(session, "DAILY", window=True), session) == "DAILY_EXPIRY"


@pytest.mark.parametrize("session", _sessions(date(2026, 11, 16), 60))
@pytest.mark.parametrize("kind, product", [("MWF", "WEEKLY_EXPIRY"), ("FRIDAY", "WEEKLY_EXPIRY"),
                                           ("DAILY", "DAILY_EXPIRY")])
def test_with_the_window_every_session_gets_its_designed_product(session, kind, product):
    assert v4_product_kind(_evidence(session, kind, window=True), session) == product


@pytest.mark.parametrize("session", [value for value in _sessions(date(2026, 11, 16), 60) if value not in {
    date(2026, 11, 24), date(2026, 11, 25), date(2026, 12, 22), date(2026, 12, 23), date(2026, 12, 24),
    date(2026, 12, 29), date(2026, 12, 30), date(2026, 12, 31)}])
@pytest.mark.parametrize("kind", ["DAILY", "MWF", "FRIDAY"])
def test_outside_those_days_the_window_changes_no_product(session, kind):
    assert v4_product_kind(_evidence(session, kind, window=True), session) == v4_product_kind(
        _evidence(session, kind, window=False), session)


def test_evidence_without_the_field_is_read_as_before():
    session = date(2026, 11, 25)
    old_style = SimpleNamespace(candidate_expiries=_evidence(session, "DAILY", window=False).candidate_expiries)
    assert v4_product_kind(old_style, session) == "WEEKLY_EXPIRY"
    assert v4_product_kind(None, session) == "WEEKLY_EXPIRY"


# --- the resolution: evidence field in memory only --------------------------------------------------------------------

def _v4():
    return load_activity_momentum_profile(version=V4_ACTIVITY_MOMENTUM_PROFILE_VERSION)


def _spy_rows(session, observed_at):
    """SPY the Wednesday before Thanksgiving: Wed 0, Fri 2, Mon 5, Tue 6 DTE, then 9 / 16 / 23."""
    rows, index = [], 0
    for dte, count in ((0, 10), (2, 6), (5, 6), (6, 6), (9, 6), (16, 6), (23, 6)):
        for number in range(count):
            side = OptionSide.CALL if number % 2 == 0 else OptionSide.PUT
            rows.append(_candidate("SPY", index, dte=dte, side=side, session_date=session, observed_at=observed_at,
                                   strike_millis=100_000 + 500 * (number // 2)))
            index += 1
    return tuple(rows)


def _resolve(rows, session, preparation_at, **extra):
    expiries = sorted({row.expiration for row in rows})
    calendar = _expiry_calendar(
        "SPY", session_date=session, week_end_session_date=session + timedelta(days=4 - session.weekday()),
        expiries=tuple(value for value in expiries if (value - session).days <= 5),
        last_trading_at=datetime(session.year, session.month, session.day, 21, 0, tzinfo=UTC),
    )
    return resolve_activity_momentum_selection(
        _v4(), session_date=session, candidates=rows, required_contract_tickers=(), preparation_at=preparation_at,
        expiry_calendars=(calendar,), same_day_enabled=None, short_delta_override=None, **extra)


@pytest.fixture(scope="module")
def thanksgiving_wednesday():
    session = date(2026, 11, 25)
    preparation_at = datetime(2026, 11, 24, 23, 0, tzinfo=UTC)
    rows = _spy_rows(session, preparation_at)
    off = _resolve(rows, session, preparation_at)
    on = _resolve(rows, session, preparation_at, product_recognition_window=True)
    return session, rows, off, on


def test_the_evidence_carries_the_listing_to_dte_6_only_when_asked(thanksgiving_wednesday):
    session, rows, off, on = thanksgiving_wednesday
    (off_evidence,), (on_evidence,) = off.short_expiry_evidence, on.short_expiry_evidence
    assert off_evidence.recognition_expiries == ()
    assert on_evidence.recognition_expiries == tuple(session + timedelta(days=dte) for dte in (0, 2, 5, 6))
    assert on_evidence.candidate_expiries == off_evidence.candidate_expiries == tuple(
        session + timedelta(days=dte) for dte in (0, 2, 5))
    assert listed_recognition_expiries(rows, session_date=session) == {"SPY": on_evidence.recognition_expiries}
    assert v4_product_kind(off_evidence, session) == "WEEKLY_EXPIRY"
    assert v4_product_kind(on_evidence, session) == "DAILY_EXPIRY"


def test_the_field_is_never_in_a_payload_and_never_compared(thanksgiving_wednesday):
    _session, _rows, off, on = thanksgiving_wednesday
    (off_evidence,), (on_evidence,) = off.short_expiry_evidence, on.short_expiry_evidence
    payload = activity_momentum_short_expiry_evidence_payload(on_evidence)
    assert "recognition_expiries" not in json.dumps(payload)
    assert payload == activity_momentum_short_expiry_evidence_payload(off_evidence)
    assert on_evidence == off_evidence
    assert activity_momentum_short_expiry_evidence_from_payload(payload).recognition_expiries == ()
    assert off.groups == on.groups  # the resolution is the same; only the allocation's buckets differ


def test_recognition_expiries_outside_the_window_are_refused(thanksgiving_wednesday):
    session, _rows, _off, on = thanksgiving_wednesday
    (evidence,) = on.short_expiry_evidence
    with pytest.raises(ValueError, match="recognition expiries"):
        replace(evidence, recognition_expiries=(session + timedelta(days=PRODUCT_RECOGNITION_WINDOW_DAYS + 1),))
    with pytest.raises(ValueError, match="recognition expiries"):
        replace(evidence, recognition_expiries=(session - timedelta(days=1),))


def test_the_flag_is_boolean_and_refused_outside_the_v3_family(thanksgiving_wednesday):
    session, rows, _off, _on = thanksgiving_wednesday
    preparation_at = datetime(2026, 11, 24, 23, 0, tzinfo=UTC)
    with pytest.raises(TypeError, match="product_recognition_window"):
        _resolve(rows, session, preparation_at, product_recognition_window="yes")
    legacy = load_activity_momentum_profile(version=LEGACY_ACTIVITY_MOMENTUM_PROFILE_VERSION)
    with pytest.raises(ValueError, match="legacy activity/momentum selection inputs changed"):
        resolve_activity_momentum_selection(legacy, session_date=session, candidates=rows,
                                            product_recognition_window=True)


def _allocation(resolution, session):
    return allocate_activity_momentum(_v4(), session_date=session, rotation_key="a3-fixture",
                                      ready_underlyings=("SPY",), groups=resolution.groups, resolution=resolution)


def test_with_the_window_spy_keeps_its_same_day_bucket_on_the_wednesday_before_thanksgiving(thanksgiving_wednesday):
    session, rows, off, on = thanksgiving_wednesday
    by_ticker = {row.contract_ticker: row for row in rows}

    def by_dte(allocation):
        return Counter((by_ticker[t].expiration - session).days for t in allocation.selected_contract_tickers)

    off_allocation, on_allocation = _allocation(off, session), _allocation(on, session)
    # As it ran: WEEKLY_EXPIRY has no SAME_DAY bucket; 0DTE only through the leftover rounds (2 here; live Nov 24 13,
    # Nov 25 0 once the buckets took every slot). With the window: the DAILY_EXPIRY SAME_DAY bucket (6 contracts).
    assert by_dte(off_allocation)[0] == 2
    assert by_dte(on_allocation)[0] == 6
    assert len(on_allocation.selected_contract_tickers) == len(off_allocation.selected_contract_tickers)
    restored = activity_momentum_allocation_from_payload(activity_momentum_allocation_payload(on_allocation))
    assert restored.allocation_sha256 == on_allocation.allocation_sha256


# --- the switch ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [
    (None, ProductRecognitionMode.OFF), ("", ProductRecognitionMode.OFF), ("  ", ProductRecognitionMode.OFF),
    ("off", ProductRecognitionMode.OFF), ("record", ProductRecognitionMode.RECORD), (" ON ", ProductRecognitionMode.ON),
    (ProductRecognitionMode.ON, ProductRecognitionMode.ON)])
def test_mode_values(raw, expected):
    assert parse_product_recognition_mode(raw) is expected
    if raw is None or isinstance(raw, str):
        assert product_recognition_mode({} if raw is None else {PRODUCT_RECOGNITION_SETTING: raw}) is expected


@pytest.mark.parametrize("raw", ["MAYBE", "1", "TRUE", 1])
def test_invalid_mode_raises_naming_the_key(raw):
    with pytest.raises(ValueError, match=PRODUCT_RECOGNITION_SETTING):
        parse_product_recognition_mode(raw)


def test_setting_line(capsys):
    log_product_recognition_setting(ProductRecognitionMode.RECORD)
    event, _, body = capsys.readouterr().err.strip().partition(" ")
    assert event == PRODUCT_RECOGNITION_SETTING_EVENT
    assert json.loads(body) == {"mode": "RECORD", "policy_version": "options-product-recognition-v1",
                                "setting": PRODUCT_RECOGNITION_SETTING}


# --- the RECORD document ----------------------------------------------------------------------------------------------

def test_the_record_names_the_changed_products(thanksgiving_wednesday):
    session, rows, off, _on = thanksgiving_wednesday
    lines = []
    document = record_product_recognition(
        mode=ProductRecognitionMode.RECORD, session_date=session, underlyings=("SPY", "AAPL"), candidates=rows,
        short_expiry_evidence=off.short_expiry_evidence, emit=lambda event, body: lines.append((event, body)))
    assert lines == [(PRODUCT_RECOGNITION_RECORD_EVENT, document)]
    assert document["changed"] == ["SPY"] and document["applied"] is False
    assert document["daily_expiry"] == {"evidence": [], "window": ["SPY"]}
    assert document["names"]["SPY"] == {
        "evidence": "WEEKLY_EXPIRY", "window": "DAILY_EXPIRY", "evidence_missing": False,
        "evidence_expiries": ["2026-11-25", "2026-11-27", "2026-11-30"],
        "window_expiries": ["2026-11-25", "2026-11-27", "2026-11-30", "2026-12-01"]}
    assert "AAPL" not in document["names"] and document["underlyings"] == 2  # no evidence, weekly both ways
    assert len(json.dumps(document)) < 4_000


def test_record_reads_the_same_with_on_evidence(thanksgiving_wednesday):
    session, rows, off, on = thanksgiving_wednesday
    kwargs = dict(session_date=session, underlyings=("SPY",), candidates=rows)
    record = record_product_recognition(mode=ProductRecognitionMode.RECORD, emit=lambda *_: None,
                                        short_expiry_evidence=off.short_expiry_evidence, **kwargs)
    applied = record_product_recognition(mode=ProductRecognitionMode.ON, emit=lambda *_: None,
                                         short_expiry_evidence=on.short_expiry_evidence, **kwargs)
    assert {**record, "applied": True, "mode": "ON"} == applied


def test_off_logs_nothing_and_a_failure_never_raises(thanksgiving_wednesday):
    session, rows, off, _on = thanksgiving_wednesday
    lines = []
    assert record_product_recognition(mode=ProductRecognitionMode.OFF, session_date=session, underlyings=("SPY",),
                                      candidates=rows, short_expiry_evidence=off.short_expiry_evidence,
                                      emit=lambda *line: lines.append(line)) is None
    assert lines == []
    assert record_product_recognition(mode=ProductRecognitionMode.RECORD, session_date=session, underlyings=("SPY",),
                                      candidates=None, short_expiry_evidence=off.short_expiry_evidence,
                                      emit=lambda *line: lines.append(line)) is None
    assert [event for event, _ in lines] == [PRODUCT_RECOGNITION_RECORD_FAILED_EVENT]


# --- the executor: _allocate_capture end to end with the live switch set (AL8 / D5 / 0DTE RECORD, AL11 ON) -------------

LIVE = {"_slot_side_balance": SlotSideBalanceMode.RECORD, "_stock_same_day": StockSameDayMode.RECORD,
        "_same_day_admission": SameDayAdmissionMode.RECORD, "_slot_selection": SlotSelectionMode.ON}


def _holiday_capture():
    """D5's Wednesday capture (SPY 0/1/2/5/6 DTE, AAPL Mon / Wed / Fri) without SPY's Thursday: Thanksgiving's shape."""
    capture = _raw_capture()
    thursday = (WEDNESDAY + timedelta(days=1)).isoformat()
    capture["selected_snapshots"] = {
        ticker: raw for ticker, raw in capture["selected_snapshots"].items()
        if not (raw["underlying_asset"]["ticker"] == "SPY" and raw["details"]["expiration_date"] == thursday)}
    return capture


def _lines(text):
    out = []
    for line in text.splitlines():
        event, _, body = line.partition(" ")
        if event.startswith("OPTIONS_") and body.startswith("{"):
            out.append((event, json.loads(body)))
    return out


def _run(capture, mode):
    # mode None: the attribute is absent (an executor built before the switch existed) - read as OFF.
    executor = _executor(capture, **LIVE, **({} if mode is None else {"_product_recognition": mode}))
    claim = SimpleNamespace(revision_id=REVISION_ID, session_date=WEDNESDAY, option_underlyings=("AAPL", "SPY"))
    stderr = io.StringIO()
    with redirect_stderr(stderr):
        filtered, allocation = executor._allocate_capture(claim, json.loads(json.dumps(capture)))
    return filtered, allocation, _lines(stderr.getvalue())


def _same_day(allocation, underlying):
    prefix = f"O:{underlying}{WEDNESDAY:%y%m%d}"
    return sum(1 for ticker in allocation.selected_contract_tickers if ticker.startswith(prefix))


@pytest.fixture(scope="module")
def executor_runs():
    runs = {}
    for label, capture in (("normal", _raw_capture()), ("holiday", _holiday_capture())):
        for mode in ProductRecognitionMode:
            runs[label, mode.value] = _run(capture, mode)
        runs[label, "unset"] = _run(capture, None)
    return runs


def test_executor_unset_is_off(executor_runs):
    for label in ("normal", "holiday"):
        assert executor_runs[label, "unset"][1].allocation_sha256 == executor_runs[label, "OFF"][1].allocation_sha256
        assert executor_runs[label, "unset"][2] == executor_runs[label, "OFF"][2]


def test_executor_off_and_record_store_the_same_allocation(executor_runs):
    for label in ("normal", "holiday"):
        off_filtered, off, off_lines = executor_runs[label, "OFF"]
        record_filtered, record, record_lines = executor_runs[label, "RECORD"]
        assert record.allocation_sha256 == off.allocation_sha256
        assert record_filtered["semantic_sha256"] == off_filtered["semantic_sha256"]
        assert [line for line in record_lines if line[0] != PRODUCT_RECOGNITION_RECORD_EVENT] == off_lines
        assert [event for event, _ in record_lines].count(PRODUCT_RECOGNITION_RECORD_EVENT) == 1
        assert PRODUCT_RECOGNITION_RECORD_EVENT not in [event for event, _ in off_lines]


def test_executor_on_a_normal_wednesday_on_is_byte_identical(executor_runs):
    off_filtered, off, _ = executor_runs["normal", "OFF"]
    on_filtered, on, on_lines = executor_runs["normal", "ON"]
    assert on.allocation_sha256 == off.allocation_sha256
    assert on_filtered["semantic_sha256"] == off_filtered["semantic_sha256"]
    (document,) = [body for event, body in on_lines if event == PRODUCT_RECOGNITION_RECORD_EVENT]
    assert document["changed"] == [] and document["applied"] is True
    assert document["daily_expiry"] == {"evidence": ["SPY"], "window": ["SPY"]}


def test_executor_in_a_holiday_week_on_restores_spys_same_day_contracts(executor_runs):
    _filtered, off, off_lines = executor_runs["holiday", "OFF"]
    _filtered, on, on_lines = executor_runs["holiday", "ON"]
    _filtered, normal, _ = executor_runs["normal", "OFF"]
    assert _same_day(normal, "SPY") > 0  # a normal Wednesday: SPY's SAME_DAY bucket
    assert _same_day(off, "SPY") < _same_day(on, "SPY")
    assert _same_day(on, "SPY") == _same_day(normal, "SPY")
    assert _same_day(on, "AAPL") == _same_day(off, "AAPL")  # Mon / Wed / Fri stays weekly
    (document,) = [body for event, body in on_lines if event == PRODUCT_RECOGNITION_RECORD_EVENT]
    assert document["changed"] == ["SPY"] and document["daily_expiry"]["window"] == ["SPY"]
    side_balance = [body for event, body in on_lines
                    if event == "OPTIONS_SLOT_SIDE_BALANCE_RECORD" and body.get("part") == "summary"]
    assert side_balance and any(key.startswith("DAILY_EXPIRY") for key in side_balance[0]["bucket_calls_puts"]["off"])
    off_side = [body for event, body in off_lines
                if event == "OPTIONS_SLOT_SIDE_BALANCE_RECORD" and body.get("part") == "summary"]
    assert not any(key.startswith("DAILY_EXPIRY") for key in off_side[0]["bucket_calls_puts"]["off"])  # Nov 25


def test_allocate_capture_routes_through_the_switch():
    import inspect

    from realtime import advanced_options_automatic_preparation as preparation

    source = inspect.getsource(preparation.PostgresAutomaticOptionsPreparationExecutor._allocate_capture)
    assert '"_product_recognition"' in source and "ProductRecognitionMode.OFF" in source
    assert source.index('"product_recognition_window": True') < source.index(
        "resolution = resolve_activity_momentum_selection(") < source.index("record_product_recognition(") < source.index(
        "def allocate_resolved(")


# --- service: constructor and lifecycle main --------------------------------------------------------------------------

def test_executor_refuses_an_invalid_value_and_a_non_v4_profile():
    with pytest.raises(ValueError, match=PRODUCT_RECOGNITION_SETTING):
        PostgresAutomaticOptionsPreparationExecutor(
            None, api_key="k", backend_image_id="i", admission_profile_version=V4_ACTIVITY_MOMENTUM_PROFILE_VERSION,
            product_recognition="MAYBE")
    for mode in ("RECORD", "ON"):
        with pytest.raises(ValueError, match=f"{PRODUCT_RECOGNITION_SETTING} requires the v4"):
            PostgresAutomaticOptionsPreparationExecutor(
                None, api_key="k", backend_image_id="i",
                admission_profile_version=SUCCESSOR_ACTIVITY_MOMENTUM_PROFILE_VERSION, product_recognition=mode)


class _Constructed(Exception):
    pass


def _lifecycle(monkeypatch, value):
    from scripts import run_advanced_options_v3_lifecycle as resident

    seen = {}

    def executor(*_args, **kwargs):
        seen.update(kwargs)
        raise _Constructed

    monkeypatch.setenv("POLYGON_API_KEY", "offline-fixture")
    monkeypatch.setenv("REALTIME_V3_OPTIONS_ADMISSION_PROFILE", V4_ACTIVITY_MOMENTUM_PROFILE_VERSION)
    for key in (SLOT_SIDE_BALANCE_SETTING, SLOT_SELECTION_SETTING, STOCK_SAME_DAY_SETTING, SAME_DAY_ADMISSION_SETTING):
        monkeypatch.delenv(key, raising=False)
    if value is None:
        monkeypatch.delenv(PRODUCT_RECOGNITION_SETTING, raising=False)
    else:
        monkeypatch.setenv(PRODUCT_RECOGNITION_SETTING, value)
    monkeypatch.setattr(resident, "dotenv_values", lambda *_: {})
    monkeypatch.setattr(resident, "_provider", lambda: (SimpleNamespace(), SimpleNamespace(closeall=lambda: None)))
    monkeypatch.setattr(resident, "PostgresAutomaticOptionsPreparationExecutor", executor)
    args = ["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2", "--continuous",
            "--execute"]
    return resident, seen, args


@pytest.mark.parametrize("value, expected", [
    (None, ProductRecognitionMode.OFF), ("", ProductRecognitionMode.OFF), ("record", ProductRecognitionMode.RECORD),
    (" ON ", ProductRecognitionMode.ON)])
def test_lifecycle_service_passes_the_switch(monkeypatch, value, expected):
    resident, seen, args = _lifecycle(monkeypatch, value)
    with pytest.raises(_Constructed):
        resident.main(args)
    assert seen["product_recognition"] is expected
    assert seen["same_day_admission"] is SameDayAdmissionMode.OFF


def test_lifecycle_service_refuses_to_start_on_an_invalid_value(monkeypatch):
    resident, seen, args = _lifecycle(monkeypatch, "WINDOW")
    with pytest.raises(ValueError, match=PRODUCT_RECOGNITION_SETTING):
        resident.main(args)
    assert seen == {}
