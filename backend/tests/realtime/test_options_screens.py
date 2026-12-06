"""Options screen definitions (options-screen-v1) and the built-in Unusual-activity screens."""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from options.discovery import CONTRACT_FILTERS, EligibleChainQuery, contract_filter_sql
from options.screens import (
    ScreenDefinition, builtin_screen_catalog, builtin_screens, derive_screen_fields, evaluate_screen, rule_labels,
)

NOW = datetime(2026, 11, 9, 15, 0, tzinfo=timezone.utc)
# Nov 21: screens added beside the two Unusual-activity screens, which the U-SCAN lane's policy hash is built from.
ADDED_SCREENS = (
    "o1-activity-observation", "uscan-unusual-activity", "uscan-zero-dte", "income-cash-secured-put-candidates",
    "credit-spread-short-put-candidates", "credit-spread-short-call-candidates",
)
UNUSUAL_ACTIVITY_SHA256 = {
    "unusual-activity-calls": "dd0555b3ca33550555c9024644ae8c9cda40e96f0fd90df26e193767fb87348c",
    "unusual-activity-puts": "9454222d2152adfd11f6beca3069b94a74de6d10c37a264ddabeecc2bf3ebc57",
}
UNIVERSE = ("SPY", "QQQ", "IWM", "AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "MSFT", "MSTR", "MU", "NFLX", "NVDA",
            "PLTR", "TSLA")


def _row(ticker, underlying="SPY", kind="CALL", *, dte=10, volume=8000, oi=1000, mark="2.00"):
    return {"contract_ticker": ticker, "underlying": underlying, "contract_type": kind, "calendar_dte": dte,
            "day_volume": volume, "open_interest": oi, "mark": mark, "model_mark": mark,
            "volume_open_interest_ratio": None if not oi else str(volume / oi), "expiration_date": "2026-11-19",
            "strike": "740", "contract_id": 0}


def test_the_builtin_screens_load_and_follow_the_flow_policy():
    screens = builtin_screens()
    assert set(screens) == {"unusual-activity-calls", "unusual-activity-puts", *ADDED_SCREENS}
    calls = screens["unusual-activity-calls"]
    assert calls.contract_type == "CALL" and calls.sort == "day_premium" and calls.caps.per_underlying == 3
    assert calls.caps.total == 20 and calls.parameters.values["ETF"] == {
        "minimum_day_volume": 5000, "minimum_day_premium": 1000000}
    assert calls.parameters.underlying_tiers["NVDA"] == "HIGH_BETA_HIGH_PREMIUM"
    assert len(calls.sha256) == 64 and calls.sha256 != screens["unusual-activity-puts"].sha256
    labels = rule_labels(calls.rule, calls.parameters)
    assert labels[0] == "Open interest >= 500" and labels[2] == "not (DTE in 3, 4)"
    assert labels[3].startswith("Volume >= CORE_MEGA_CAP 1500, ETF 5000, HIGH_BETA_HIGH_PREMIUM 750")
    assert {item["id"] for item in builtin_screen_catalog()} == set(screens)


def test_a_definition_is_checked_before_it_runs():
    base = builtin_screens()["unusual-activity-calls"].model_dump(mode="json", by_alias=True)
    with pytest.raises(ValidationError):
        ScreenDefinition.model_validate({**base, "rule": {"field": "open_interest", "op": ">=", "parameter": "nope"}})
    with pytest.raises(ValidationError):
        ScreenDefinition.model_validate({**base, "rule": {"field": "not_a_field", "op": ">=", "value": 1}})
    with pytest.raises(ValidationError):
        ScreenDefinition.model_validate({**base, "rule": {"field": "open_interest", "op": "in", "value": 1}})
    with pytest.raises(ValidationError):
        ScreenDefinition.model_validate({**base, "unexpected": True})


def test_tiers_lanes_premium_and_caps_decide_what_the_screen_shows():
    screen = builtin_screens()["unusual-activity-calls"]
    rows = [
        _row("O:SPY_A", volume=20000, oi=4000, mark="3.00"),             # premium $6.0M: in
        _row("O:SPY_B", volume=9000, oi=2000, mark="2.00"),              # $1.8M: in
        _row("O:SPY_C", volume=6000, oi=1500, mark="2.00"),              # $1.2M: in
        _row("O:SPY_D", volume=5500, oi=1500, mark="2.50"),              # $1.375M: in, but over the per-underlying cap
        _row("O:SPY_E", volume=4000, oi=1000, mark="9.00"),              # under the ETF volume minimum
        _row("O:SPY_F", volume=9000, oi=400, mark="5.00"),               # prior OI under 500
        _row("O:SPY_G", volume=9000, oi=2000, mark="5.00", dte=3),       # 3-4 DTE lane excluded
        _row("O:SPY_H", volume=9000, oi=2000, mark="5.00", kind="PUT"),  # a put
        _row("O:NVDA_A", "NVDA", volume=800, oi=200, mark="8.00"),       # OI under 500
        _row("O:NVDA_B", "NVDA", volume=2000, oi=600, mark="3.00"),      # high-beta: 750 contracts, $0.6M: in
        _row("O:XYZ_A", "XYZ", volume=99999, oi=1000, mark="9.00"),      # not in the tier map: default tier (Dec 6), in
        _row("O:SPY_I", volume=9000, oi=2000, mark=None),                # no mark, no premium: out
    ]
    shown, note = evaluate_screen(screen, rows)
    assert [row["contract_ticker"] for row in shown] == ["O:XYZ_A", "O:SPY_A", "O:SPY_B", "O:SPY_D", "O:NVDA_B"]
    assert note["matched"] == 6 and note["shown"] == 5
    # Dec 6 (user): like the O1 flow policy (O-3) and U-SCAN, an unlisted underlying gets the middle tier, not excluded.
    assert note["untiered_underlyings"] == [] and note["default_tier_underlyings"] == ["XYZ"]
    assert shown[0]["screen_tier"] == "CORE_MEGA_CAP"
    assert shown[1]["day_premium"] == "6000000.00" and shown[1]["screen_tier"] == "ETF"
    assert derive_screen_fields({"day_volume": 10, "mark": "0"}) == {"day_premium": None, "spread_fraction": None}


def test_the_screener_runs_a_builtin_screen_beside_the_users_filters(monkeypatch):
    from options.discovery import ContractRange
    from realtime import advanced_options_projection as projection

    monkeypatch.setattr(projection, "_validate_page_identity", lambda *_a, **_k: None)
    publication = projection.AdvancedOptionsScreenerPagePublication({
        "provider_tier": "MASSIVE_ADVANCED", "scope_sha256": "s" * 64, "rows": [_row("O:SPY_A", volume=20000, oi=4000)],
        "coverage": [{"underlying": "SPY", "market_time": NOW.isoformat(), "observed_time": NOW.isoformat()},
                     {"underlying": "NVDA", "market_time": NOW.isoformat(), "observed_time": NOW.isoformat()}],
        "underlyers": ["SPY", "NVDA"], "filter_values": {}, "published_at": NOW.isoformat(), "policy_sha256": "p" * 64,
    })
    breadth = [_row("O:SPY_B", volume=9000, oi=2000), _row("O:NVDA_B", "NVDA", volume=2000, oi=600, mark="3.00")]
    result = publication.query(
        EligibleChainQuery(screen_id="unusual-activity-calls", sort="day_premium"),
        cohort_id=UUID(int=1), provider_tier="MASSIVE_ADVANCED", scope_sha256="s" * 64, breadth_rows=breadth,
    )
    data = result["data"]
    assert [row["contract_ticker"] for row in data["rows"]] == ["O:SPY_A", "O:SPY_B", "O:NVDA_B"]
    assert data["screen"]["id"] == "unusual-activity-calls" and data["screen"]["shown"] == 3
    narrowed = publication.query(
        EligibleChainQuery(screen_id="unusual-activity-calls", underlyer="NVDA",
                           filters=(ContractRange(field="day_premium", minimum=100000),)),
        cohort_id=UUID(int=1), provider_tier="MASSIVE_ADVANCED", scope_sha256="s" * 64, breadth_rows=breadth,
    )
    assert [row["contract_ticker"] for row in narrowed["data"]["rows"]] == ["O:NVDA_B"]
    with pytest.raises(ValueError):
        publication.query(EligibleChainQuery(screen_id="no-such-screen"), cohort_id=UUID(int=1),
                          provider_tier="MASSIVE_ADVANCED", scope_sha256="s" * 64)
    assert "day_premium" in CONTRACT_FILTERS


def test_the_legacy_sql_screener_refuses_screens_but_filters_day_premium():
    from options.discovery import ContractRange

    with pytest.raises(ValueError):
        contract_filter_sql(EligibleChainQuery(screen_id="unusual-activity-calls"))
    sql, params = contract_filter_sql(EligibleChainQuery(filters=(ContractRange(field="day_premium", minimum=1),)))
    assert "day_premium >= %s" in sql and params == (1.0,)


def test_builtin_catalog_publishes_flat_criteria_for_prefilling_the_page():
    """Nov 10: the page prefills its filter fields from these instead of showing the rules as text."""
    from options.screens import builtin_screen_catalog

    calls = next(item for item in builtin_screen_catalog() if item["id"] == "unusual-activity-calls")
    assert calls["criteria"] == [
        {"field": "open_interest", "op": ">=", "negated": False, "value": 500},
        {"field": "volume_open_interest_ratio", "op": ">=", "negated": False, "value": 3},
        {"field": "calendar_dte", "op": "in", "negated": True, "value": [3, 4]},
        {"field": "day_volume", "op": ">=", "negated": False,
         "values_by_tier": {"ETF": 5000, "CORE_MEGA_CAP": 1500, "HIGH_BETA_HIGH_PREMIUM": 750}},
        {"field": "day_premium", "op": ">=", "negated": False,
         "values_by_tier": {"ETF": 1000000, "CORE_MEGA_CAP": 500000, "HIGH_BETA_HIGH_PREMIUM": 500000}},
    ]
    assert calls["rules"]


def test_page_edits_customize_a_builtin_screen_and_unknown_edits_are_refused():
    """Nov 10: the Options Screener fills its fields from a built-in screen and sends the user's edits back."""
    from options.discovery import ScreenOverrides
    from options.screens import customize_screen

    calls = builtin_screens()["unusual-activity-calls"]
    edited = customize_screen(calls, ScreenOverrides(
        minimums={"open_interest": 100, "volume_open_interest_ratio": None},
        tier_minimums={"day_volume": {"ETF": 9000}}, exclude_calendar_dte=(),
        caps={"per_underlying": 5, "total": 50},
    ))
    leaves = edited.model_dump(mode="json", by_alias=True)["rule"]["all"]
    assert [leaf.get("field") for leaf in leaves] == ["open_interest", "day_volume", "day_premium"]
    assert leaves[0]["value"] == 100
    assert edited.parameters.values["ETF"]["minimum_day_volume"] == 9000
    assert edited.parameters.values["CORE_MEGA_CAP"]["minimum_day_volume"] == 1500
    assert (edited.caps.per_underlying, edited.caps.total) == (5, 50)
    assert edited.sha256 != calls.sha256 and edited.id == calls.id
    unchanged = customize_screen(calls, ScreenOverrides())
    assert unchanged.sha256 == calls.sha256
    with pytest.raises(ValueError, match="no editable criterion"):
        customize_screen(calls, ScreenOverrides(minimums={"local_iv": 0.2}))
    with pytest.raises(ValueError, match="unknown tiers"):
        customize_screen(calls, ScreenOverrides(tier_minimums={"day_volume": {"SMALL": 1}}))
    row = {"contract_ticker": "O:SPY261120C00700000", "underlying": "SPY", "contract_type": "CALL", "open_interest": 200,
           "volume_open_interest_ratio": 1, "calendar_dte": 3, "day_volume": 9500, "mark": 2.0}
    assert evaluate_screen(calls, [row])[0] == []
    assert len(evaluate_screen(edited, [row])[0]) == 1
    with pytest.raises(ValueError, match="need a built-in screen"):
        EligibleChainQuery(screen_overrides=ScreenOverrides())


# ---- Nov 21: the added built-in screens ---------------------------------------------------------------------------------

def _candidate(ticker, underlying="SPY", kind="PUT", *, delta=0.2, dte=30, oi=1000, otm="0.05", iv=0.3, volume=100):
    return {**_row(ticker, underlying, kind, dte=dte, volume=volume, oi=oi), "absolute_delta": delta,
            "otm_fraction": otm, "local_iv": iv}


def _shown(screen_id, rows):
    shown, note = evaluate_screen(builtin_screens()[screen_id], rows)
    return [row["contract_ticker"] for row in shown], note


def test_adding_screens_leaves_the_unusual_activity_screens_and_the_uscan_tiers_as_they_were():
    from realtime import advanced_options_uscan as uscan

    screens = builtin_screens()
    assert {name: screens[name].sha256 for name in UNUSUAL_ACTIVITY_SHA256} == UNUSUAL_ACTIVITY_SHA256
    tiers = {"SPY": "ETF", "QQQ": "ETF", "IWM": "ETF", "AAPL": "CORE_MEGA_CAP", "AMZN": "CORE_MEGA_CAP",
             "MSFT": "CORE_MEGA_CAP", "NFLX": "HIGH_BETA_HIGH_PREMIUM", "NVDA": "HIGH_BETA_HIGH_PREMIUM",
             "TSLA": "HIGH_BETA_HIGH_PREMIUM"}
    for name, kind in (("unusual-activity-calls", "CALL"), ("unusual-activity-puts", "PUT")):
        screen = screens[name]
        assert (screen.version, screen.contract_type, screen.sort, screen.descending) == (1, kind, "day_premium", True)
        assert screen.parameters.underlying_tiers == tiers and screen.caps.model_dump() == {
            "per_underlying": 3, "total": 20}
    parameters = uscan.tier_parameters()
    assert parameters["call"]["sha256"] == UNUSUAL_ACTIVITY_SHA256["unusual-activity-calls"]
    assert parameters["put"]["sha256"] == UNUSUAL_ACTIVITY_SHA256["unusual-activity-puts"]
    assert sorted(parameters["call"]["tiers"]) == sorted(tiers)


def test_every_added_screen_loads_is_listed_and_says_it_is_not_a_recommendation():
    screens, catalog = builtin_screens(), {item["id"]: item for item in builtin_screen_catalog()}
    assert list(catalog) == ["unusual-activity-calls", "unusual-activity-puts", *ADDED_SCREENS]
    for name in ADDED_SCREENS:
        screen = screens[name]
        assert ScreenDefinition.model_validate(screen.model_dump(mode="json", by_alias=True)) == screen
        assert screen.version == 1 and len(screen.sha256) == 64
        assert screen.summary.endswith("information only, not a trade recommendation.")
        assert catalog[name]["rules"] and catalog[name]["criteria"] and catalog[name]["name"] == screen.name
    assert len({screen.sha256 for screen in screens.values()}) == len(screens)
    assert screens["o1-activity-observation"].name == "O1 activity: volume at least 3x open interest"
    assert "Direction: none" in screens["o1-activity-observation"].summary
    assert "not a bullish or bearish signal" in screens["o1-activity-observation"].summary
    assert "no support level, IV-rank or assignment analysis" in screens["income-cash-secured-put-candidates"].summary
    for name in ("credit-spread-short-put-candidates", "credit-spread-short-call-candidates"):
        assert "does not build or price the spread" in screens[name].summary
    # Without tier parameters every name is screened; the tiered ones name all 16 names of the universe.
    untiered = ("o1-activity-observation", "income-cash-secured-put-candidates", "credit-spread-short-put-candidates",
                "credit-spread-short-call-candidates")
    assert all(screens[name].parameters is None and catalog[name]["tiers"] is None for name in untiered)
    for name in ("uscan-unusual-activity", "uscan-zero-dte"):
        assert sorted(screens[name].parameters.underlying_tiers) == sorted(UNIVERSE)
        assert screens[name].parameters.values == screens["unusual-activity-calls"].parameters.values
        assert screens[name].contract_type is None


def test_the_o1_activity_screen_is_the_detector_rule_over_calls_and_puts_of_any_name():
    rows = [
        _row("O:SPY_A", volume=3000, oi=1000),                    # 3x, calls: in
        _row("O:SPY_B", volume=4000, oi=1000, kind="PUT"),        # 4x, puts: in (no direction)
        _row("O:XYZ_A", "XYZ", volume=500, oi=100),               # 5x at both minimums, a name in no tier map: in
        _row("O:SPY_C", volume=2999, oi=1000),                    # under 3x
        _row("O:SPY_D", volume=499, oi=100),                      # under 500 contracts
        _row("O:SPY_E", volume=5000, oi=99),                      # open interest under 100
        _row("O:SPY_F", volume=5000, oi=1000, dte=0),             # expires today
        _row("O:SPY_G", volume=5000, oi=0),                       # no open interest, no ratio
    ]
    shown, note = _shown("o1-activity-observation", rows)
    assert shown == ["O:XYZ_A", "O:SPY_B", "O:SPY_A"]
    assert note["untiered_underlyings"] == [] and note["matched"] == 3
    many = [_row(f"O:SPY_{index:02d}", volume=3000 + index, oi=1000) for index in range(8)]
    assert len(_shown("o1-activity-observation", many)[0]) == 5
    wide = [_row(f"O:N{name}_{index}", f"N{name}", volume=3000, oi=1000) for name in range(10) for index in range(5)]
    assert _shown("o1-activity-observation", wide)[1]["shown"] == 40


def test_the_uscan_screens_split_at_zero_dte_and_use_the_tier_minimums_for_all_sixteen_names():
    rows = [
        _row("O:SPY_A", volume=20000, oi=4000, mark="3.00", dte=1),                # $6.0M: later expiry
        _row("O:SPY_B", volume=9000, oi=2000, mark="2.00", dte=0, kind="PUT"),     # $1.8M: expires today
        _row("O:SPY_C", volume=9000, oi=2000, mark="2.00", dte=3),                 # the 3-4 DTE lane is kept here
        _row("O:SPY_D", volume=4000, oi=1000, mark="9.00", dte=1),                 # under the ETF volume minimum
        _row("O:SPY_E", volume=9000, oi=400, mark="5.00", dte=1),                  # prior OI under 500
        _row("O:MU_A", "MU", volume=1600, oi=500, mark="4.00", dte=2),             # core tier: $0.64M: in
        _row("O:MU_B", "MU", volume=1600, oi=500, mark="3.00", dte=2),             # $0.48M: under the premium minimum
        _row("O:NVDA_A", "NVDA", volume=800, oi=250, mark="9.00", dte=0),          # OI under 500
        _row("O:NVDA_B", "NVDA", volume=2000, oi=600, mark="3.00", dte=0),         # high beta, today: in
        _row("O:XYZ_A", "XYZ", volume=99999, oi=1000, mark="9.00", dte=1),         # no listed tier: default tier, in
    ]
    shown, note = _shown("uscan-unusual-activity", rows)
    assert shown == ["O:XYZ_A", "O:SPY_A", "O:SPY_C", "O:MU_A"] and note["default_tier_underlyings"] == ["XYZ"]
    today, note = _shown("uscan-zero-dte", rows)
    assert today == ["O:SPY_B", "O:NVDA_B"] and note["caps"] == {"per_underlying": 2, "total": 5}
    assert builtin_screens()["uscan-unusual-activity"].caps.model_dump() == {"per_underlying": 3, "total": 20}
    for name in UNIVERSE:
        assert _shown("uscan-unusual-activity", [_row("O:X", name, volume=50000, oi=1000, mark="5.00")])[0] == ["O:X"]


@pytest.mark.parametrize(("screen_id", "kind", "minimum_dte"), [
    ("income-cash-secured-put-candidates", "PUT", 21),
    ("credit-spread-short-put-candidates", "PUT", 7),
    ("credit-spread-short-call-candidates", "CALL", 7),
])
def test_the_candidate_screens_keep_out_of_the_money_contracts_inside_the_delta_and_dte_bounds(
        screen_id, kind, minimum_dte):
    other = "CALL" if kind == "PUT" else "PUT"
    rows = [
        _candidate("O:IN_LOW", kind=kind, delta=0.15, dte=minimum_dte, oi=500, otm="0", iv=0.2, volume=10),
        _candidate("O:IN_HIGH", "XYZ", kind=kind, delta=0.30, dte=45, iv=0.5, volume=30),   # any name is screened
        _candidate("O:IN_MID", "QQQ", kind=kind, delta=0.2, dte=30, iv=0.4, volume=20),
        _candidate("O:OTHER_TYPE", kind=other),
        _candidate("O:DELTA_LOW", kind=kind, delta=0.149),
        _candidate("O:DELTA_HIGH", kind=kind, delta=0.301),
        _candidate("O:DTE_LOW", kind=kind, dte=minimum_dte - 1),
        _candidate("O:DTE_HIGH", kind=kind, dte=46),
        _candidate("O:OI_LOW", kind=kind, oi=499),
        # Positive is out of the money for calls and puts alike (strike above spot / below spot); negative is in.
        _candidate("O:IN_THE_MONEY", kind=kind, otm="-0.01"),
        _candidate("O:NO_SPOT", kind=kind, otm=None),
        _candidate("O:NO_DELTA", kind=kind, delta=None),
    ]
    shown, note = _shown(screen_id, rows)
    expected = ["O:IN_HIGH", "O:IN_MID", "O:IN_LOW"]  # by implied volatility or by volume: the same order here
    assert shown == expected and note["untiered_underlyings"] == []
    screen = builtin_screens()[screen_id]
    assert screen.sort == ("local_iv" if screen_id.startswith("income") else "day_volume") and screen.descending
    assert screen.caps.model_dump() == {"per_underlying": 3, "total": 30}


def test_out_of_the_money_follows_the_chain_row_sign_for_calls_and_puts():
    from datetime import date
    from decimal import Decimal

    from realtime.advanced_options_breadth import breadth_screener_row

    def chain_row(kind, strike):
        return breadth_screener_row({
            "session_date": date(2026, 11, 20), "contract_ticker": f"O:SPY261218{kind[0].upper()}{strike}",
            "underlying": "SPY", "contract_type": kind, "expiration_date": date(2026, 12, 18),
            "strike_price": Decimal(strike), "day_volume": 900, "open_interest": 800, "bid": Decimal("1.00"),
            "ask": Decimal("1.20"), "spot": Decimal("600"), "local_delta": -0.2 if kind == "put" else 0.2,
            "local_iv": 0.25, "observed_at": NOW,
        })

    rows = [chain_row("put", "570"), chain_row("put", "630"), chain_row("call", "630"), chain_row("call", "570")]
    assert [row["otm_fraction"] for row in rows] == ["0.05", "-0.05", "0.05", "-0.05"]
    assert _shown("credit-spread-short-put-candidates", rows)[0] == ["O:SPY261218P570"]
    assert _shown("credit-spread-short-call-candidates", rows)[0] == ["O:SPY261218C630"]
    assert _shown("income-cash-secured-put-candidates", rows)[0] == ["O:SPY261218P570"]


def test_the_screener_runs_a_screen_without_tiers_over_every_name(monkeypatch):
    from realtime import advanced_options_projection as projection

    monkeypatch.setattr(projection, "_validate_page_identity", lambda *_a, **_k: None)
    publication = projection.AdvancedOptionsScreenerPagePublication({
        "provider_tier": "MASSIVE_ADVANCED", "scope_sha256": "s" * 64, "rows": [_row("O:SPY_A", volume=3000, oi=1000)],
        "coverage": [{"underlying": name, "market_time": NOW.isoformat(), "observed_time": NOW.isoformat()}
                     for name in ("SPY", "MU")],
        "underlyers": ["SPY", "MU"], "filter_values": {}, "published_at": NOW.isoformat(), "policy_sha256": "p" * 64,
    })
    result = publication.query(
        EligibleChainQuery(screen_id="o1-activity-observation", sort="volume_open_interest_ratio"),
        cohort_id=UUID(int=1), provider_tier="MASSIVE_ADVANCED", scope_sha256="s" * 64,
        breadth_rows=[_row("O:MU_A", "MU", volume=4000, oi=1000, kind="PUT")],
    )
    assert [row["contract_ticker"] for row in result["data"]["rows"]] == ["O:MU_A", "O:SPY_A"]
    assert result["data"]["screen"]["untiered_underlyings"] == []
    assert "open_interest_change" not in result["data"]["rows"][0]


def test_page_edits_to_upper_bounds_of_a_builtin_screen():
    # Nov 22: `<=` criteria (delta, DTE, OI change) are editable like minimums; an unknown one is refused.
    from options.discovery import ScreenOverrides
    from options.screens import available_screens, customize_screen
    screens = available_screens(oi_change=True)
    puts = screens["income-cash-secured-put-candidates"]
    assert customize_screen(puts, ScreenOverrides()).rule == puts.rule
    edited = customize_screen(puts, ScreenOverrides(maximums={"absolute_delta": 0.4, "calendar_dte": None}))
    labels = rule_labels(edited.rule, edited.parameters)
    assert "Absolute delta <= 0.4" in labels and "Absolute delta >= 0.15" in labels
    assert "DTE >= 21" in labels and not any(label.startswith("DTE <=") for label in labels)
    closed = customize_screen(screens["oi-change-closed"], ScreenOverrides(maximums={"open_interest_change": -5000}))
    assert "OI change <= -5000" in rule_labels(closed.rule, closed.parameters)
    with pytest.raises(ValueError, match="maximum"):
        customize_screen(puts, ScreenOverrides(maximums={"local_iv": 1.0}))
    assert all(item["maximums_editable"] is True for item in builtin_screen_catalog(oi_change=True))


def test_unlisted_underlyings_get_the_same_default_tier_as_the_flow_and_uscan_detectors_and_hashes_stay():
    """Dec 6 (user): the screens' default for an underlying outside the tier map is the flow policy's (O-3); the screen
    documents (and so the U-SCAN policy hash built from the two Unusual-activity screens) are unchanged."""
    from options.screens import DEFAULT_UNDERLYING_TIER
    from realtime.advanced_options_flow_policy import DEFAULT_FLOW_UNDERLYING_TIER
    from realtime import advanced_options_uscan as uscan

    assert DEFAULT_UNDERLYING_TIER == DEFAULT_FLOW_UNDERLYING_TIER.value == uscan.DEFAULT_TIER
    screens = builtin_screens()
    assert {name: screens[name].sha256 for name in UNUSUAL_ACTIVITY_SHA256} == UNUSUAL_ACTIVITY_SHA256
    dec4 = ("SPY", "QQQ", "IWM", "AAPL", "AMD", "AMZN", "AVGO", "COIN", "GOOGL", "MSFT", "MSTR", "MU", "NFLX", "NVDA", "PLTR",
            "TSLA", "APP", "BAC", "CRM", "DELL", "LLY", "META", "NOW", "SNOW", "WMT")
    rows = [_row(f"O:{name}_A", name, volume=200000, oi=1000, mark="9.00", dte=1) for name in dec4]
    for screen_id in ("unusual-activity-calls", "uscan-unusual-activity"):
        shown, note = evaluate_screen(screens[screen_id], rows)
        assert note["untiered_underlyings"] == [] and note["matched"] == len(dec4), screen_id
