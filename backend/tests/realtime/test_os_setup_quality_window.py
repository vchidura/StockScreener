"""The corrected OS stock trigger in the Options window: which signals it keeps, the line, the guarded read, and the
two policy changes of Nov 30 2026 (the rule in the v2 policy, five days to expiry at least)."""
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest

from realtime import advanced_options_os_participation as participation
from realtime import advanced_options_os_setup_quality as lane

pytestmark = pytest.mark.real_os_setup_rule  # this file is about the rule in the window

DAY = date(2026, 11, 27)
OPEN = datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc)


def _end(slot):
    return OPEN + timedelta(minutes=5 * (slot + 1))


def _name(closes, prior=Decimal(100), half=Decimal(1)):
    return {"prior_close": prior, "threshold": half, "closes": [Decimal(str(value)) for value in closes],
            "slots": list(range(len(closes))), "ends": [_end(index) for index in range(len(closes))]}


def _signal(ticker, direction, slot):
    return SimpleNamespace(underlyer=ticker, direction=direction, market_time=_end(slot))


def test_only_os1_signals_at_a_setup_are_kept():
    names = {"AAA": _name([100, 102, 101.5, 103]),             # one setup, at slot 1
             "BBB": _name([102, 100, 102, 100, 100, 100, 98])}  # gap up at slot 0, not re-armed at 2, down at slot 6
    signals = {
        "OS1": [(_signal("AAA", 1, 1), False), (_signal("BBB", 1, 2), True), (_signal("BBB", -1, 6), True),
                (_signal("AAA", -1, 1), True), (_signal("CCC", 1, 1), True)],
        "OS2": [(_signal("AAA", 1, 3), True)],                  # the old pullback pattern: dropped
    }
    kept = lane.keep_setup_signals(signals, names)
    assert [(item[0].underlyer, item[0].direction, item[1]) for item in kept["OS1"]] == [("AAA", 1, False), ("BBB", -1, True)]
    assert kept["OS2"] == []


def test_line_lists_new_setups_with_the_market_share_and_whether_a_signal_went_on():
    names = {f"N{index:02d}": _name([100, 100, 102]) for index in range(4)}       # four break up on the newest bar
    names.update({f"Q{index:02d}": _name([100, 100, 100]) for index in range(6)})  # six stay inside
    names["OLD"] = _name([102, 102, 102])                                          # a gap at the open: not new now
    names["LATE"] = _name([100, 102])                                              # its newest bar is an older slot
    detected = {"OS1": [(_signal("N00", 1, 2), True), (_signal("OLD", 1, 1), False)], "OS2": [(_signal("OLD", 1, 2), True)]}
    line = lane.setup_quality_document(cutoff=OPEN, names=names, missing={"X": lane.REASON_NO_BAND}, detected=detected,
                                       kept=lane.keep_setup_signals(detected, names))
    assert [item["underlyer"] for item in line["new"]] == ["N00", "N01", "N02", "N03"] and line["new_count"] == 4
    first = line["new"][0]
    assert (first["side"], first["number"], first["gap"], first["slot"], first["signal"]) == (1, 1, False, 2, True)
    assert line["new"][1]["signal"] is False
    assert first["share_outside"] == round(5 / 11, 4) and first["market_wide"] is True  # LATE is not at the newest slot
    assert line["outside_up"] == 5 and line["outside_down"] == 0 and line["names_at_latest_slot"] == 11
    assert line["session"]["OLD"] == [[0, 1, 1]] and line["session"]["LATE"] == [[1, 1, 1]] and "Q00" not in line["session"]
    assert line["session_setups"] == 6 and line["names_missing"] == {lane.REASON_NO_BAND: 1}
    assert line["detected"] == {"OS1": 2, "OS2": 1} and line["kept"] == {"OS1": 1, "OS2": 0}
    json.dumps(line, default=str)


class _Cursor:
    def __init__(self, fail_on=None):
        self.statements, self.fail_on, self._rows = [], fail_on, []

    def execute(self, sql, parameters=None):
        self.statements.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("boom")
        if sql.startswith("SHOW"):
            self._rows = [{"statement_timeout": "30s"}]
        elif "rt.instruments" in sql:
            self._rows = [{"instrument_id": 7, "security_id": parameters[0][0]}]
        else:
            self._rows = [{"set_config": "x"}]

    def fetchone(self):
        return self._rows[0]

    def fetchall(self):
        return self._rows


def _plan_and_captured(daily_count=15):
    security = uuid4()
    plan = SimpleNamespace(
        cutoff=OPEN + timedelta(minutes=17), equity_input_receipt=SimpleNamespace(cutoff=OPEN + timedelta(minutes=15)),
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(security_ids={"AAA": security})),
        control_plane=SimpleNamespace(session_date=DAY, universe=SimpleNamespace(option_underlyings=("AAA",))),
    )
    daily = [(SimpleNamespace(interval="1d", session_date=DAY - timedelta(days=20 - index),
                              bar_end=datetime(2026, 11, 7 + index, 21, tzinfo=timezone.utc),
                              high_price=Decimal(101), low_price=Decimal(99), close_price=Decimal(100)), None)
             for index in range(daily_count)]
    return plan, {"OS1": {"by_ticker": {"AAA": daily}, "known_by": plan.cutoff}}


def _rows(closes):
    return {7: [{"availability_mode": "LIVE_OBSERVED", "is_final": True, "session_date": DAY,
                 "bar_start": OPEN + timedelta(minutes=5 * index), "bar_end": _end(index),
                 "close_price": Decimal(str(close))} for index, close in enumerate(closes)]}


def _line(capsys):
    text = capsys.readouterr().err.strip()
    assert text.startswith(lane.OS_SETUP_QUALITY_RECORD_EVENT + " ")
    return json.loads(text.split(" ", 1)[1])


def test_the_window_hook_reads_in_a_savepoint_filters_and_writes_one_line(monkeypatch, capsys):
    from realtime import equity_bar_repository

    seen = {}
    monkeypatch.setattr(equity_bar_repository, "load_known_bar_revisions_cursor",
                        lambda cursor, **options: seen.update(options) or _rows([100, 100.5, 102]))
    cursor = _Cursor()
    plan, captured = _plan_and_captured()
    setup, wiggle = _signal("AAA", 1, 2), _signal("AAA", 1, 1)
    kept = lane.apply_setup_rule(cursor, plan, captured, {"OS1": [(setup, True), (wiggle, False)], "OS2": [(setup, True)]})
    assert kept == {"OS1": [(setup, True)], "OS2": []}
    line = _line(capsys)
    assert line["status"] == "APPLIED" and line["names"] == 1 and line["policy"] == "os_setup_quality_v1"
    assert line["session"] == {"AAA": [[2, 1, 1]]} and line["new"][0]["signal"] is True
    assert Decimal(line["new"][0]["threshold"]) == 1  # ATR 2 (range 99 to 101) x 0.5
    assert seen["interval"] == "5m" and seen["latest"] == lane.SESSION_5M_BARS and seen["end"] == plan.equity_input_receipt.cutoff
    assert cursor.statements[0] == "SAVEPOINT os_setup_quality" and cursor.statements[-1] == "RELEASE SAVEPOINT os_setup_quality"
    assert sum("set_config('statement_timeout'" in sql for sql in cursor.statements) == 2


def test_a_name_without_a_band_or_without_bars_gets_no_signal_and_is_counted(monkeypatch, capsys):
    from realtime import equity_bar_repository

    monkeypatch.setattr(equity_bar_repository, "load_known_bar_revisions_cursor", lambda cursor, **options: {})
    plan, captured = _plan_and_captured()
    signals = {"OS1": [(_signal("AAA", 1, 2), True)], "OS2": []}
    assert lane.apply_setup_rule(_Cursor(), plan, captured, signals) == {"OS1": [], "OS2": []}
    assert _line(capsys)["names_missing"] == {lane.REASON_NO_BARS: 1}
    plan, captured = _plan_and_captured(daily_count=14)
    assert lane.apply_setup_rule(_Cursor(), plan, captured, signals) == {"OS1": [], "OS2": []}
    assert _line(capsys)["names_missing"] == {lane.REASON_NO_BAND: 1}


def test_a_failed_read_rolls_back_and_raises_so_the_caller_blocks_the_lanes(capsys):
    cursor = _Cursor(fail_on="rt.instruments")
    with pytest.raises(RuntimeError):
        lane.apply_setup_rule(cursor, *_plan_and_captured(), {"OS1": [], "OS2": []})
    assert cursor.statements[-2:] == ["ROLLBACK TO SAVEPOINT os_setup_quality", "RELEASE SAVEPOINT os_setup_quality"]
    assert capsys.readouterr().err == ""
    assert lane.apply_setup_rule(None, None, {"OS1": {}}, {"OS1": [("x", True)]}) == {"OS1": [], "OS2": []}  # no OS input


def test_the_v2_policy_carries_the_rule_and_five_days_to_expiry():
    policy = participation.os_participation_policy_from({})
    assert policy.document["stock_rule"]["version"] == "os_setup_quality_v1"
    assert policy.document["stock_rule"]["sha256"] == lane.rule.POLICY_SHA256
    assert policy.document["zero_dte_gate"]["minimum_dte"] == 5 and policy.minimum_dte == 5
    cutoff = datetime(2026, 11, 16, 18, tzinfo=timezone.utc)  # exchange date Nov 16
    drops = lambda ticker: participation.expires_by_cutoff_date(ticker, cutoff, policy.minimum_dte)  # noqa: E731
    assert drops("O:NVDA261116P00170000") and drops("O:NVDA261120P00170000")      # 0 and 4 days
    assert not drops("O:NVDA261121P00170000") and not drops("O:NVDA261218P00170000")  # 5 days and more
    assert not drops("NOT_A_CONTRACT")
    assert participation.expires_by_cutoff_date("O:NVDA261116P00170000", cutoff)   # the default is the 0DTE rule
    assert not participation.expires_by_cutoff_date("O:NVDA261117P00170000", cutoff)


@pytest.mark.os_default_confirmation
def test_the_default_confirmation_is_the_rule_chosen_contract_and_the_ratio_stays_selectable():
    from realtime import advanced_options_os_stock_arm as arm

    key = participation.OS_PARTICIPATION_CONFIRMATION_SETTING
    default = participation.os_participation_policy_from({})
    assert default.confirmation == "STOCK_ONLY" == participation.DEFAULT_CONFIRMATION
    assert default.document["confirmation"]["version"] == "os_stock_only_expression_v2"
    assert (arm.STOCK_ARM_SEEDS["minimum_dte"], arm.STOCK_ARM_SEEDS["minimum_abs_delta"]) == (5, "0.35")
    ratio = participation.os_participation_policy_from({key: "RATIO"})
    assert ratio.confirmation == "RATIO" and "confirmation" not in ratio.document
    assert ratio.policy_sha256 != default.policy_sha256
    with pytest.raises(ValueError):
        participation.os_participation_policy_from({key: "VOLUME"})
