"""r207 iso2 (Dec 4 2026, the r205 survey's O9): one name's short Equity context no longer blocks OS1 / OS2 / O3.

Before: one missing 5m bar (E3 now completes the Equity window with that member set aside) or one missing daily bar of
ONE name gave `{lane}_{ticker}_E_CONTEXT_INCOMPLETE` and blocked OS1, OS2 and O3 for every name. Now (switch
REALTIME_V3_REFERENCE_SET_ASIDE, unset = ON, OFF = r206) the Options window sets that name aside for the window: the
lane's context is available without its members, the lane skips it (no OS signal, no O3 invocation), the other names
run; one OPTIONS_ITEM_SET_ASIDE line + ITEM_REJECTED fault per lane, name and window; RECOVERED when a later window takes
it again. Above max(1, n // 5) names (or every name, e.g. the first windows of the session), or with a lane-wide reason,
the lane blocks exactly as before (one SYSTEMIC_REFUSED line).
"""
from __future__ import annotations

import inspect
import json
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from realtime import advanced_options_equity_input as equity_input
from realtime import advanced_options_native_loader as loader
from realtime.advanced_options_equity_input import (
    AdvancedOptionsEquityContextMember,
    AdvancedOptionsLaneEquityContext,
    EQUITY_CONTEXT_POLICY_VERSION,
    equity_context_membership_sha256,
    initial_advanced_options_equity_context_requirements,
    load_advanced_options_equity_context_cursor,
    set_aside_incomplete_tickers,
)
from realtime.advanced_options_native_adapters import AdvancedOptionsLaneInputs
from realtime.advanced_options_reference_set_aside import REFERENCE_SET_ASIDE_SETTING
from realtime.preflight import DetectorFamily
from tests.realtime.test_advanced_options_equity_input import (  # noqa: F401 - the autouse history read
    _Cursor,
    _dependencies,
    history_resolver,
)

UTC = timezone.utc
SPY_SECURITY = "55555555-5555-4555-8555-555555555555"
HISTORY = uuid5(NAMESPACE_URL, "r207-iso2-o9-history")
NAMES25 = ("AAPL", "AMD", "AMZN", "APP", "AVGO", "BAC", "COIN", "CRM", "DELL", "GOOGL", "IWM", "LLY", "META", "MSFT",
           "MSTR", "MU", "NFLX", "NOW", "NVDA", "PLTR", "QQQ", "SNOW", "SPY", "TSLA", "WMT")


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(REFERENCE_SET_ASIDE_SETTING, raising=False)
    # r209 review fix: O9 needs the iso2 switch ON; the tests below describe ON unless they say otherwise.
    monkeypatch.setenv("REALTIME_V2_TICKER_SET_ASIDE", "ON")
    equity_input._CONTEXT_REPORTED.clear()
    equity_input._CONTEXT_LAST.clear()
    yield
    equity_input._CONTEXT_REPORTED.clear()
    equity_input._CONTEXT_LAST.clear()


class _StableCursor(_Cursor):
    """The known-by read of test_advanced_options_equity_input with stable revision ids, and `drop` = {(security,
    minutes before the cutoff)} 5m bars missing (one missing bar of one name: the E3 hole)."""

    def __init__(self, drop=(), **kwargs):
        super().__init__(**kwargs)
        self.drop = set(drop)

    def fetchall(self):
        rows = super().fetchall()
        if "WITH candidate AS" not in self.query:
            return rows
        kept = []
        for row in rows:
            security = self.securities_by_instrument[row["instrument_id"]]
            row["bar_revision_id"] = str(uuid5(NAMESPACE_URL, f"{security}:{self.parameters['interval']}:"
                                                              f"{row['bar_end'].isoformat()}"))
            minutes = int((self.parameters["end"] - row["bar_end"]).total_seconds() // 60)
            if self.parameters["interval"] == "5m" and (security, minutes) in self.drop:
                continue
            kept.append(row)
        return kept


def _contexts(drop=(), **kwargs):
    equity, binding = _dependencies()
    return load_advanced_options_equity_context_cursor(
        _StableCursor(drop=drop), equity_plan=equity, history_source_cohort_id=HISTORY,
        equity_cutoff=binding.equity_cutoff, requirements=initial_advanced_options_equity_context_requirements(),
        underlyings=("QQQ", "SPY"), **kwargs,
    ), binding


def _by_lane(contexts):
    return {row.lane.value: row for row in contexts}


def _lines(text, prefix="OPTIONS_ITEM_SET_ASIDE"):
    return [json.loads(line[len(prefix) + 1:]) for line in text.splitlines() if line.startswith(prefix + " ")]


def _faults(text):
    return [json.loads(line[len("FAULT "):]) for line in text.splitlines() if line.startswith("FAULT ")]


# ------------------------------------------------------------------------------------------- the context set-aside
def test_the_detail_read_changes_nothing_in_the_contexts():
    plain, _binding = _contexts(drop={(SPY_SECURITY, 10)})
    detail = {}
    kept, _binding = _contexts(drop={(SPY_SECURITY, 10)}, incomplete_out=detail)
    assert plain == kept
    assert _by_lane(plain)["O3"].reason_codes == ("O3_SPY_E_CONTEXT_INCOMPLETE",)
    assert _by_lane(plain)["OS2"].reason_codes == ("OS2_SPY_E_CONTEXT_INCOMPLETE",)
    assert _by_lane(plain)["OS1"].reason_codes == ()  # OS1 reads the last two 5m bars only
    assert sorted(detail) == [("O3", "SPY"), ("OS2", "SPY")]
    assert detail[("O3", "SPY")][0].startswith("E:5m:3/3:ends=")


def test_one_name_missing_one_5m_bar_is_set_aside_and_the_others_run(capsys):
    contexts, binding = _contexts(drop={(SPY_SECURITY, 10)})
    detail = {}
    _contexts(drop={(SPY_SECURITY, 10)}, incomplete_out=detail)
    clean, _ = _contexts()
    aside = _by_lane(set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff,
                                                  incomplete=detail))
    for lane in ("O3", "OS2"):
        context = aside[lane]
        assert context.available and context.reason_codes == ()
        assert {row.ticker for row in context.members} == {"QQQ"}
        assert context.membership_sha256 == equity_context_membership_sha256(context.members)
        assert [ticker for ticker, _detail in context.set_aside] == ["SPY"]
        # QQQ's members are exactly the clean read's
        assert context.members == tuple(row for row in _by_lane(clean)[lane].members if row.ticker == "QQQ")
    assert aside["OS1"] is _by_lane(contexts)["OS1"] and aside["OS1"].set_aside == ()
    out = capsys.readouterr()
    lines = _lines(out.out)
    assert [(line["lane"], line["ticker"], line["reason_code"]) for line in lines] == [
        ("O3", "SPY", "O3_E_CONTEXT_INCOMPLETE"), ("OS2", "SPY", "OS2_E_CONTEXT_INCOMPLETE")]
    assert lines[0]["error_type"] == "EquityContextIncomplete" and "E:5m:3/3:ends=" in lines[0]["error"]
    assert [(fault["kind"], fault["context"]["ticker"]) for fault in _faults(out.err)] == [
        ("ITEM_REJECTED", "SPY"), ("ITEM_REJECTED", "SPY")]


def test_the_same_window_reports_once_and_a_later_window_recovers(capsys):
    contexts, binding = _contexts(drop={(SPY_SECURITY, 10)})
    for _replay in range(3):  # the PLAN read and its replays
        set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff)
    assert len(_lines(capsys.readouterr().out)) == 2
    clean, _ = _contexts()
    later = binding.equity_cutoff + timedelta(minutes=5)
    assert set_aside_incomplete_tickers(clean, underlyings=("QQQ", "SPY"), cutoff=later) == clean
    out = capsys.readouterr()
    recovered = _lines(out.out)
    assert [(line["action"], line["lane"], line["tickers"]) for line in recovered] == [
        ("RECOVERED", "O3", ["SPY"]), ("RECOVERED", "OS2", ["SPY"])]
    assert [fault["kind"] for fault in _faults(out.err)] == ["MEMBER_RECOVERED", "MEMBER_RECOVERED"]


def test_off_returns_the_contexts_exactly(monkeypatch, capsys):
    contexts, binding = _contexts(drop={(SPY_SECURITY, 10)})
    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    assert set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff) == contexts
    assert capsys.readouterr().out == ""


def test_a_clean_window_returns_the_same_objects(capsys):
    contexts, binding = _contexts()
    result = set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff)
    assert all(a is b for a, b in zip(result, contexts)) and len(result) == len(contexts)
    out = capsys.readouterr()
    assert out.out == "" and out.err == ""


def test_every_name_short_blocks_as_before_with_one_line_and_no_fault(capsys):
    contexts, binding = _contexts(drop={(SPY_SECURITY, 10), ("44444444-4444-4444-8444-444444444444", 10)})
    result = set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff)
    assert result == contexts
    assert _by_lane(result)["O3"].reason_codes == ("O3_QQQ_E_CONTEXT_INCOMPLETE", "O3_SPY_E_CONTEXT_INCOMPLETE")
    out = capsys.readouterr()
    assert [(line["action"], line["lane"]) for line in _lines(out.out)] == [
        ("SYSTEMIC_REFUSED", "O3"), ("SYSTEMIC_REFUSED", "OS2")]
    assert _faults(out.err) == []


def _context(lane, names, short):
    members = tuple(
        AdvancedOptionsEquityContextMember(
            ticker=name, source_cohort_id=HISTORY, bar_revision_id=uuid5(NAMESPACE_URL, f"o9:{lane}:{name}"),
            bar_end=datetime(2026, 12, 2, 15, 0, tzinfo=UTC), observed_at=datetime(2026, 12, 2, 15, 0, 5, tzinfo=UTC),
            payload_sha256="a" * 64)
        for name in names if name not in short)
    reasons = tuple(sorted(f"{lane}_{name}_E_CONTEXT_INCOMPLETE" for name in short))
    return AdvancedOptionsLaneEquityContext(
        lane=DetectorFamily(lane), policy_version=EQUITY_CONTEXT_POLICY_VERSION, requirements_sha256="r" * 64,
        membership_sha256=equity_context_membership_sha256(members), available=not reasons, reason_codes=reasons,
        members=members)


def test_the_valve_is_max_one_or_a_fifth_of_the_names(capsys):
    cutoff = datetime(2026, 12, 2, 15, 0, tzinfo=UTC)
    five = ("AAPL", "BAC", "DELL", "MU", "WMT")
    within = set_aside_incomplete_tickers((_context("O3", NAMES25, five),), underlyings=NAMES25, cutoff=cutoff)
    assert within[0].available and [ticker for ticker, _ in within[0].set_aside] == list(five)
    six = (*five, "NOW")
    above = (_context("O3", NAMES25, six),)
    assert set_aside_incomplete_tickers(above, underlyings=NAMES25, cutoff=cutoff + timedelta(minutes=5)) == above
    out = capsys.readouterr()
    systemic = [line for line in _lines(out.out) if line.get("action") == "SYSTEMIC_REFUSED"]
    assert len(systemic) == 1 and systemic[0]["systemic_limit"] == 5 and len(systemic[0]["tickers"]) == 6
    assert [fault["kind"] for fault in _faults(out.err)][-1] == "ITEM_SET_ASIDE_SYSTEMIC"


def test_a_lane_wide_reason_blocks_as_before():
    context = _context("OS1", ("QQQ", "SPY"), ("SPY",))
    context = replace(context, reason_codes=("OS1_E_CONTEXT_REQUIREMENTS_INCOMPLETE", *context.reason_codes))
    assert set_aside_incomplete_tickers((context,), underlyings=("QQQ", "SPY"))[0] is context


# ------------------------------------------------------------------------------------------------- the native loader
def _plan(names=("QQQ", "SPY")):
    return SimpleNamespace(
        enrollment=SimpleNamespace(equity_plan=SimpleNamespace(
            security_ids=tuple((name, uuid5(NAMESPACE_URL, f"o9-security:{name}")) for name in names))),
        history_source_cohort_id=HISTORY, equity_input_receipt=SimpleNamespace(cutoff=datetime(2026, 12, 2, 15, 0,
                                                                                               tzinfo=UTC)),
        equity_context_requirements=(), equity_input_receipt_id=uuid5(NAMESPACE_URL, "o9-receipt"),
        control_plane=SimpleNamespace(universe=SimpleNamespace(option_underlyings=names), stored_identity=None,
                                      session_date=date(2026, 12, 2)),
        cutoff=datetime(2026, 12, 2, 15, 0, 20, tzinfo=UTC),
    )


def test_the_window_assembly_identity_changes_only_with_a_set_aside(monkeypatch):
    calls = []
    contexts = {"short": (_context("O3", ("QQQ", "SPY"), ("SPY",)), _context("OS1", ("QQQ", "SPY"), ())),
                "clean": (_context("O3", ("QQQ", "SPY"), ()), _context("OS1", ("QQQ", "SPY"), ()))}
    state = {"read": "clean"}

    def read(_cursor, **kwargs):
        calls.append(sorted(kwargs))
        if kwargs.get("incomplete_out") is not None and state["read"] == "short":
            kwargs["incomplete_out"][("O3", "SPY")] = ["E:5m:2/3:ends=14:50,15:00"]
        return contexts[state["read"]]

    monkeypatch.setattr(loader, "load_advanced_options_equity_context_cursor", read)
    on = loader._load_equity_context(None, _plan(), [])
    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    off_evidence = []
    off = loader._load_equity_context(None, _plan(), off_evidence)
    assert on[0] == off[0] and on[1] == off[1] and "set_aside" not in str(on[1])
    assert "incomplete_out" in calls[0] and "incomplete_out" not in calls[1]  # OFF: exactly r206's call
    state["read"] = "short"
    blocked_reasons, blocked_identity, _ = loader._load_equity_context(None, _plan(), [])
    assert blocked_reasons[DetectorFamily.O3] == ("O3_SPY_E_CONTEXT_INCOMPLETE",)  # OFF: the lane blocks
    monkeypatch.delenv(REFERENCE_SET_ASIDE_SETTING)
    evidence = []
    reasons, identity, aside_contexts = loader._load_equity_context(None, _plan(), evidence)
    assert reasons[DetectorFamily.O3] == ()
    o3_identity = next(row for row in identity if row["lane"] == "O3")
    assert o3_identity["set_aside"] == (("SPY", "E:5m:2/3:ends=14:50,15:00"),)
    assert {row[0] for row in o3_identity["members"]} == {"QQQ"}
    assert all(row.available for row in evidence)
    assert identity != blocked_identity


def _os_lane(monkeypatch, names, context, bad_signal=()):
    detected = []

    def detect(*, underlyer, **_kwargs):
        detected.append(underlyer)
        if underlyer in bad_signal:
            raise ValueError("canonical stock signal requires 15 completed daily bars")
        return (SimpleNamespace(detector_id="OS1", underlyer=underlyer, direction=1,
                                signal_id=uuid5(NAMESPACE_URL, f"o9-signal:{underlyer}")),)

    monkeypatch.setattr(loader, "_equity_bar", lambda row: SimpleNamespace(ticker=row["ticker"]))
    monkeypatch.setattr(loader, "detect_canonical_stock_signals", detect)
    members = context.members

    class Cursor:
        def execute(self, *_args):
            pass

        def fetchone(self):
            return {"known_by": datetime(2026, 12, 2, 15, 0, tzinfo=UTC)}

        def fetchall(self):
            return [{"bar_revision_id": str(row.bar_revision_id), "ticker": row.ticker,
                     "created_at": datetime(2026, 12, 2, 15, 0, tzinfo=UTC)} for row in members]

    evidence, bars_out = [], {}
    inputs, identity = loader._load_os(
        Cursor(), _plan(names), detector=DetectorFamily.OS1, contexts=(context,), o1_inputs=AdvancedOptionsLaneInputs(),
        evidence=evidence, bars_out=bars_out)
    return inputs, identity, evidence, bars_out, detected


def test_the_os_lane_skips_a_name_its_context_set_aside(monkeypatch, capsys):
    names = ("BAC", "SPY", "WMT")
    clean = _os_lane(monkeypatch, names, _context("OS1", names, ()))
    (aside_context,) = set_aside_incomplete_tickers((_context("OS1", names, ("BAC",)),), underlyings=names)
    inputs, _identity, evidence, bars_out, detected = _os_lane(monkeypatch, names, aside_context)
    assert inputs.blocked_reason_codes == () and detected == ["SPY", "WMT"]
    assert [signal.underlyer for signal in bars_out["signals"]] == ["SPY", "WMT"]
    assert bars_out["set_aside"] == ("BAC",) and "set_aside" not in clean[3]
    assert evidence != clean[2]
    # r205's own set-aside lines are not emitted for it (it is the context's set-aside, reported once)
    assert [line["reason_code"] for line in _lines(capsys.readouterr().out)] == ["OS1_E_CONTEXT_INCOMPLETE"]


def test_context_and_signal_set_asides_have_separate_valves(monkeypatch):
    names = ("BAC", "SPY", "WMT")  # limit max(1, 3 // 5) = 1
    (aside_context,) = set_aside_incomplete_tickers((_context("OS1", names, ("BAC",)),), underlyings=names)
    inputs, _identity, _evidence, _bars, detected = _os_lane(
        monkeypatch,
        names,
        aside_context,
        bad_signal=("SPY",),
    )
    assert inputs.blocked_reason_codes == ()
    assert detected == ["SPY", "WMT"]


def _o3_invocation(name):
    return SimpleNamespace(candidate=SimpleNamespace(underlyer=name), event_id=uuid5(NAMESPACE_URL, f"o3:{name}"))


def test_the_o3_lane_drops_only_the_set_aside_names_invocations():
    names = ("QQQ", "SPY")
    lane = AdvancedOptionsLaneInputs(invocations=tuple(_o3_invocation(name) for name in ("QQQ", "SPY", "QQQ")))
    identity = ({"event": "q1"}, {"event": "s1"}, {"event": "q2"})
    (context,) = set_aside_incomplete_tickers((_context("O3", names, ("SPY",)),), underlyings=names)
    kept, kept_identity = loader._drop_o3_context_set_aside(lane, identity, (context,))
    assert [row.candidate.underlyer for row in kept.invocations] == ["QQQ", "QQQ"]
    assert kept_identity == ({"event": "q1"}, {"event": "q2"})
    clean = _context("O3", names, ())
    assert loader._drop_o3_context_set_aside(lane, identity, (clean,)) == (lane, identity)
    blocked = AdvancedOptionsLaneInputs(blocked_reason_codes=("CANONICAL_MARKS_UNAVAILABLE",))
    assert loader._drop_o3_context_set_aside(blocked, {"blocked_reason_codes": ("X",)}, (context,))[0] is blocked
    odd, odd_identity = loader._drop_o3_context_set_aside(lane, {"not": "a tuple"}, (context,))
    assert odd.blocked_reason_codes == ("O3_SPY_E_CONTEXT_INCOMPLETE",) and odd.invocations == ()  # not proven
    assert odd_identity == {"blocked_reason_codes": ("O3_SPY_E_CONTEXT_INCOMPLETE",)}


def test_the_window_assembly_applies_the_o3_drop_after_the_context_block():
    source = inspect.getsource(loader.assemble_advanced_options_native_inputs_cursor)
    assert source.index("o3_context_reasons = equity_context.get(") < source.index("_drop_o3_context_set_aside(")
    assert source.index("_drop_o3_context_set_aside(") < source.index("input_identity = {")


def test_the_v2_reads_drop_a_set_aside_name_only_from_its_lane(monkeypatch):
    names = ("BAC", "SPY")
    seen = []

    class Cursor:
        def execute(self, *_args):
            pass

        def fetchall(self):
            return []

    def live(**kwargs):
        seen.append(kwargs["underlyer"])
        return [(SimpleNamespace(detector_id=detector, underlyer=kwargs["underlyer"],
                                 signal_id=uuid5(NAMESPACE_URL, f"o9:{detector}:{kwargs['underlyer']}")), True)
                for detector in ("OS1", "OS2")]

    monkeypatch.setattr(loader, "load_known_bar_revisions_cursor", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(loader, "live_signals", live)
    monkeypatch.setattr(loader, "load_o1_vertical_inputs_cursor", lambda *_args: None)
    import realtime.advanced_options_os_setup_quality as setup
    import realtime.advanced_options_pkg_horizon as horizon

    monkeypatch.setattr(setup, "apply_setup_rule", lambda _cursor, _plan, _captured, signals: signals)
    monkeypatch.setattr(horizon, "note_pkg_horizon_bars", lambda *_args: None)
    monkeypatch.setenv("REALTIME_V3_OS_SETUP_REVALIDATION", "OFF")
    plan = _plan(names)
    plan.control_plane.cohort_id = uuid5(NAMESPACE_URL, "o9-cohort")
    plan.source_flow = SimpleNamespace(source_flow_id=uuid5(NAMESPACE_URL, "o9-flow"))
    plan.rolling_state = SimpleNamespace(committed_offset=1)
    captured = {DetectorFamily.OS1: {"by_ticker": {}, "signals": (), "known_by": plan.cutoff},
                DetectorFamily.OS2: {"by_ticker": {}, "signals": (), "known_by": plan.cutoff, "set_aside": ("BAC",)}}
    signals = loader._os_participation_inputs(Cursor(), plan, captured)[0]
    assert seen == ["BAC", "SPY"]
    assert [signal.underlyer for signal, _ in signals["OS1"]] == ["BAC", "SPY"]  # OS1's own context was complete
    assert [signal.underlyer for signal, _ in signals["OS2"]] == ["SPY"]
    captured[DetectorFamily.OS2].pop("set_aside")
    signals = loader._os_participation_inputs(Cursor(), plan, captured)[0]
    assert [signal.underlyer for signal, _ in signals["OS2"]] == ["BAC", "SPY"]  # unchanged without a set-aside


def test_the_real_context_read_through_the_window_assembly(monkeypatch, capsys):
    """The real loader (fake known-by read) through `_load_equity_context`: a clean window is identical ON / OFF; one
    SPY 5m hole sets SPY aside in O3 and OS2 only (OS1 reads two bars and is unchanged); OFF blocks as r206."""
    equity, binding = _dependencies()

    def plan():
        return SimpleNamespace(
            enrollment=SimpleNamespace(equity_plan=equity), history_source_cohort_id=HISTORY,
            equity_input_receipt=SimpleNamespace(cutoff=binding.equity_cutoff),
            equity_context_requirements=initial_advanced_options_equity_context_requirements(),
            control_plane=SimpleNamespace(universe=SimpleNamespace(option_underlyings=("QQQ", "SPY")),
                                          stored_identity=object()),
            equity_input_receipt_id=None, cutoff=binding.equity_cutoff + timedelta(seconds=20))

    def run(drop=()):
        evidence = []
        reasons, identity, _contexts = loader._load_equity_context(_StableCursor(drop=drop), plan(), evidence)
        return reasons, identity, evidence

    clean_on = run()
    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    clean_off = run()
    hole_off = run(drop={(SPY_SECURITY, 10)})
    monkeypatch.delenv(REFERENCE_SET_ASIDE_SETTING)
    hole_on = run(drop={(SPY_SECURITY, 10)})
    assert clean_on == clean_off
    assert hole_off[0][DetectorFamily.O3] == ("O3_SPY_E_CONTEXT_INCOMPLETE",)
    assert hole_off[0][DetectorFamily.OS2] == ("OS2_SPY_E_CONTEXT_INCOMPLETE",)
    assert all(codes == () for codes in hole_on[0].values())
    lanes_on = {row["lane"]: row for row in hole_on[1]}
    lanes_clean = {row["lane"]: row for row in clean_on[1]}
    assert lanes_on["OS1"] == lanes_clean["OS1"] and lanes_on["O1"] == lanes_clean["O1"]
    for lane in ("O3", "OS2"):
        assert [ticker for ticker, _detail in lanes_on[lane]["set_aside"]] == ["SPY"]
        assert lanes_on[lane]["members"] == tuple(row for row in lanes_clean[lane]["members"] if row[0] == "QQQ")
    assert all(row.available for row in hole_on[2])


# ------------------------------------------------------------- r209 review fix: the iso2 switch gates O9
@pytest.mark.parametrize("iso2", [None, "OFF", "RECORD"])
def test_iso2_not_on_keeps_the_r208_lane_block(monkeypatch, capsys, iso2):
    """REFERENCE_SET_ASIDE unset (= ON, live) and the iso2 switch unset / OFF / RECORD: the incomplete context blocks
    its lanes exactly as r208 (the same contexts, reasons and identities as REFERENCE_SET_ASIDE=OFF, which is r208's
    loader call). RECORD writes one WOULD_SET_ASIDE line per lane and window and changes nothing else."""
    contexts, binding = _contexts(drop={(SPY_SECURITY, 10)})
    if iso2 is None:
        monkeypatch.delenv("REALTIME_V2_TICKER_SET_ASIDE", raising=False)
    else:
        monkeypatch.setenv("REALTIME_V2_TICKER_SET_ASIDE", iso2)
    for _replay in range(2):
        result = set_aside_incomplete_tickers(contexts, underlyings=("QQQ", "SPY"), cutoff=binding.equity_cutoff)
        assert result == contexts and all(a is b for a, b in zip(result, contexts))
    assert _by_lane(result)["O3"].reason_codes == ("O3_SPY_E_CONTEXT_INCOMPLETE",)
    out = capsys.readouterr()
    assert out.err == ""
    lines = _lines(out.out)
    if iso2 == "RECORD":
        assert [(line["action"], line["lane"], line["tickers"], line["mode"]) for line in lines] == [
            ("WOULD_SET_ASIDE", "O3", ["SPY"], "RECORD"), ("WOULD_SET_ASIDE", "OS2", ["SPY"], "RECORD")]
    else:
        assert lines == []


@pytest.mark.parametrize("iso2", [None, "OFF", "RECORD"])
def test_iso2_not_on_window_loader_is_r208(monkeypatch, iso2):
    equity, binding = _dependencies()

    def plan():
        return SimpleNamespace(
            enrollment=SimpleNamespace(equity_plan=equity), history_source_cohort_id=HISTORY,
            equity_input_receipt=SimpleNamespace(cutoff=binding.equity_cutoff),
            equity_context_requirements=initial_advanced_options_equity_context_requirements(),
            control_plane=SimpleNamespace(universe=SimpleNamespace(option_underlyings=("QQQ", "SPY")),
                                          stored_identity=object()),
            equity_input_receipt_id=None, cutoff=binding.equity_cutoff + timedelta(seconds=20))

    def run():
        evidence = []
        reasons, identity, contexts = loader._load_equity_context(
            _StableCursor(drop={(SPY_SECURITY, 10)}), plan(), evidence)
        return reasons, identity, evidence, contexts

    monkeypatch.setenv(REFERENCE_SET_ASIDE_SETTING, "OFF")
    r208 = run()
    monkeypatch.delenv(REFERENCE_SET_ASIDE_SETTING)
    if iso2 is None:
        monkeypatch.delenv("REALTIME_V2_TICKER_SET_ASIDE", raising=False)
    else:
        monkeypatch.setenv("REALTIME_V2_TICKER_SET_ASIDE", iso2)
    live = run()
    assert live == r208
    assert live[0][DetectorFamily.O3] == ("O3_SPY_E_CONTEXT_INCOMPLETE",)
    assert all(not getattr(context, "set_aside", ()) for context in live[3])
