"""G106 A3 (Nov 25 2026): no 0DTE contract on Nov 25 - the v4 product of a daily-listing name in a holiday week.

`v4_product_kind` needs 4 listed expiries in DTE 0..6; it counted the short-expiry evidence, which stops at DTE 5. On
Tue / Wed before Thanksgiving DTE 0..5 holds 3 sessions, so SPY / QQQ / IWM became WEEKLY_EXPIRY (no SAME_DAY bucket).
Permanent since switch batch 2 (Nov 27 2026; was `REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION` on the Options lifecycle, the
key is ignored now): the evidence carries the catalog's listing to DTE 6 (memory only: no payload or hash changes) and
one record line names each name's product."""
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
    PRODUCT_RECOGNITION_MODE,
    PRODUCT_RECOGNITION_RECORD_EVENT,
    PRODUCT_RECOGNITION_RECORD_FAILED_EVENT,
    record_product_recognition,
)
from realtime.advanced_options_same_day_admission import SAME_DAY_ADMISSION_SETTING, SameDayAdmissionMode
from realtime.advanced_options_selection_c6 import OptionSide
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


# --- permanent since switch batch 2 (Nov 27 2026): no switch, the retired key is ignored ------------------------------

OLD_KEY = "REALTIME_V3_OPTIONS_PRODUCT_RECOGNITION"
OLD_VALUES = [None, "OFF", "RECORD", "ON", "junk"]


def test_the_module_has_no_switch_any_more():
    from realtime import advanced_options_product_recognition as module

    for name in ("PRODUCT_RECOGNITION_SETTING", "PRODUCT_RECOGNITION_SETTING_EVENT", "ProductRecognitionMode",
                 "parse_product_recognition_mode", "product_recognition_mode", "log_product_recognition_setting"):
        assert not hasattr(module, name), name
    assert PRODUCT_RECOGNITION_MODE == "ON"


# --- the record document ----------------------------------------------------------------------------------------------

def test_the_record_names_the_changed_products(thanksgiving_wednesday):
    session, rows, off, _on = thanksgiving_wednesday
    lines = []
    document = record_product_recognition(
        session_date=session, underlyings=("SPY", "AAPL"), candidates=rows,
        short_expiry_evidence=off.short_expiry_evidence, emit=lambda event, body: lines.append((event, body)))
    assert lines == [(PRODUCT_RECOGNITION_RECORD_EVENT, document)]
    assert document["changed"] == ["SPY"] and document["applied"] is True and document["mode"] == "ON"
    assert document["daily_expiry"] == {"evidence": [], "window": ["SPY"]}
    assert document["names"]["SPY"] == {
        "evidence": "WEEKLY_EXPIRY", "window": "DAILY_EXPIRY", "evidence_missing": False,
        "evidence_expiries": ["2026-11-25", "2026-11-27", "2026-11-30"],
        "window_expiries": ["2026-11-25", "2026-11-27", "2026-11-30", "2026-12-01"]}
    assert "AAPL" not in document["names"] and document["underlyings"] == 2  # no evidence, weekly both ways
    assert len(json.dumps(document)) < 4_000


def test_the_record_reads_the_same_from_either_evidence(thanksgiving_wednesday):
    """The line compares the DTE 0..5 evidence with the listing to DTE 6 itself, so it is the same whether the
    evidence it is handed carries the listing (the preparation's, always since batch 2) or not."""
    session, rows, off, on = thanksgiving_wednesday
    kwargs = dict(session_date=session, underlyings=("SPY",), candidates=rows, emit=lambda *_: None)
    assert record_product_recognition(short_expiry_evidence=off.short_expiry_evidence, **kwargs) == (
        record_product_recognition(short_expiry_evidence=on.short_expiry_evidence, **kwargs))


def test_a_record_failure_never_raises(thanksgiving_wednesday):
    session, _rows, off, _on = thanksgiving_wednesday
    lines = []
    assert record_product_recognition(session_date=session, underlyings=("SPY",), candidates=None,
                                      short_expiry_evidence=off.short_expiry_evidence,
                                      emit=lambda *line: lines.append(line)) is None
    assert [event for event, _ in lines] == [PRODUCT_RECOGNITION_RECORD_FAILED_EVENT]
    assert lines[0][1]["mode"] == "ON"


# --- the executor: _allocate_capture end to end with the live switch set (AL8 / D5 / 0DTE RECORD, AL11 ON) -------------

LIVE = {"_slot_side_balance": SlotSideBalanceMode.RECORD, "_stock_same_day": StockSameDayMode.RECORD,
        "_same_day_admission": SameDayAdmissionMode.RECORD}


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


def _run(capture, **attributes):
    executor = _executor(capture, **LIVE, **attributes)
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
    return {"normal": _run(_raw_capture()), "holiday": _run(_holiday_capture())}


@pytest.mark.parametrize("old", OLD_VALUES)
def test_the_executor_applies_it_whatever_the_retired_key_says(monkeypatch, executor_runs, old):
    """A value still set (the compose file keeps the key until a later cleanup) is ignored, never refused. A stale
    `_product_recognition` attribute (OFF) changes nothing either."""
    if old is None:
        monkeypatch.delenv(OLD_KEY, raising=False)
    else:
        monkeypatch.setenv(OLD_KEY, old)
    for label, capture in (("normal", _raw_capture()), ("holiday", _holiday_capture())):
        _filtered, allocation, lines = _run(capture, _product_recognition="OFF")
        assert allocation.allocation_sha256 == executor_runs[label][1].allocation_sha256
        assert [event for event, _ in lines].count(PRODUCT_RECOGNITION_RECORD_EVENT) == 1


def test_executor_on_a_normal_wednesday_changes_no_product(executor_runs):
    _filtered, normal, lines = executor_runs["normal"]
    assert _same_day(normal, "SPY") > 0  # a normal Wednesday: SPY's SAME_DAY bucket
    (document,) = [body for event, body in lines if event == PRODUCT_RECOGNITION_RECORD_EVENT]
    assert document["changed"] == [] and document["applied"] is True and document["mode"] == "ON"
    assert document["daily_expiry"] == {"evidence": ["SPY"], "window": ["SPY"]}


def test_executor_in_a_holiday_week_keeps_spys_same_day_contracts(executor_runs):
    _filtered, holiday, lines = executor_runs["holiday"]
    _filtered, normal, _ = executor_runs["normal"]
    assert _same_day(holiday, "SPY") == _same_day(normal, "SPY") > 0
    assert _same_day(holiday, "AAPL") == _same_day(normal, "AAPL")  # Mon / Wed / Fri stays weekly
    (document,) = [body for event, body in lines if event == PRODUCT_RECOGNITION_RECORD_EVENT]
    assert document["changed"] == ["SPY"] and document["daily_expiry"]["window"] == ["SPY"]
    side_balance = [body for event, body in lines
                    if event == "OPTIONS_SLOT_SIDE_BALANCE_RECORD" and body.get("part") == "summary"]
    assert side_balance and any(key.startswith("DAILY_EXPIRY") for key in side_balance[0]["bucket_calls_puts"]["off"])


def test_allocate_capture_always_applies_it():
    import inspect

    from realtime import advanced_options_automatic_preparation as preparation

    source = inspect.getsource(preparation.PostgresAutomaticOptionsPreparationExecutor._allocate_capture)
    assert '"_product_recognition"' not in source and "ProductRecognitionMode" not in source
    assert source.index('"product_recognition_window": True') < source.index(
        "resolution = resolve_activity_momentum_selection(") < source.index("record_product_recognition(") < source.index(
        "def allocate_resolved(")


# --- service: constructor and lifecycle main --------------------------------------------------------------------------

def test_the_executor_takes_no_product_recognition_argument():
    import inspect

    assert "product_recognition" not in inspect.signature(PostgresAutomaticOptionsPreparationExecutor).parameters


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
    for key in (SLOT_SIDE_BALANCE_SETTING, STOCK_SAME_DAY_SETTING, SAME_DAY_ADMISSION_SETTING):
        monkeypatch.delenv(key, raising=False)
    if value is None:
        monkeypatch.delenv(OLD_KEY, raising=False)
    else:
        monkeypatch.setenv(OLD_KEY, value)
    monkeypatch.setattr(resident, "dotenv_values", lambda *_: {})
    monkeypatch.setattr(resident, "_provider", lambda: (SimpleNamespace(), SimpleNamespace(closeall=lambda: None)))
    monkeypatch.setattr(resident, "PostgresAutomaticOptionsPreparationExecutor", executor)
    args = ["--database", "stocks_realtime_v2", "--confirm-database-name", "stocks_realtime_v2", "--continuous",
            "--execute"]
    return resident, seen, args


@pytest.mark.parametrize("value", [*OLD_VALUES, "", " ON ", "WINDOW"])
def test_the_lifecycle_service_ignores_the_retired_key(monkeypatch, capsys, value):
    resident, seen, args = _lifecycle(monkeypatch, value)
    with pytest.raises(_Constructed):
        resident.main(args)
    assert "product_recognition" not in seen
    assert seen["same_day_admission"] is SameDayAdmissionMode.OFF
    assert "OPTIONS_PRODUCT_RECOGNITION_SETTING" not in capsys.readouterr().err
