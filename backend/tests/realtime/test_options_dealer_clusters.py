"""Nov 26 (user, ticker chart): dealer gamma clusters from the exposure read, the levels route's opt-in `clusters` and
`scope`, and the names read that gates the chart tool."""
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

import realtime.options_exposure_read as exposure
from realtime.options_dealer_clusters import MIN_SHARE, VERSION, dealer_clusters
from realtime.portal_api import RealtimePortalRepositories, create_realtime_portal_app
from realtime.portal_compatibility_repository import RealtimeOptionFlowRepository

SESSION = date(2026, 11, 25)
OBSERVED = datetime(2026, 11, 25, 20, 55, 30, tzinfo=timezone.utc)
NOW = datetime(2026, 11, 25, 21, 30, tzinfo=timezone.utc)


def read(strikes, *, spot="100", levels=None, available=True, greek="gamma"):
    """A gamma exposure read reduced to what the clusters use: `strikes` as (strike, call, put) in dollars per 1%."""
    return {
        "available": available, "reason": None if available else "NO_CHAIN_CAPTURE", "greek": greek, "spot": spot,
        "levels": levels or {},
        "strikes": [{"strike": str(strike), "call": call, "put": put, "net": call + put} for strike, call, put in strikes],
    }


def flat(low, high, step, value, *, call_share=0.5):
    """Even background gamma: `value` gross per strike, split calls (+) and puts (-) as the convention signs them."""
    rows, strike = [], Decimal(str(low))
    while strike <= Decimal(str(high)):
        rows.append((strike, value * call_share, -value * (1 - call_share)))
        strike += Decimal(str(step))
    return rows


def replace(rows, updates):
    by_strike = {Decimal(str(strike)): (call, put) for strike, call, put in updates}
    return [(strike, *by_strike.get(strike, (call, put))) for strike, call, put in rows]


def test_two_concentrations_give_two_bands_ranked_by_share():
    rows = replace(flat(80, 120, 1, 10.0), [
        (95, -0, -400.0), (96, 0, -300.0), (94, 0, -150.0),  # put-heavy zone below spot
        (105, 500.0, -20.0), (106, 200.0, 0),                 # call-heavy zone above spot
    ])
    result = dealer_clusters(read(rows, levels={"call_wall": {"strike": "105"}, "put_wall": {"strike": "95"},
                                                "peak_gamma_strike": "105", "flip_spot": "101.2"}))
    assert result["version"] == VERSION and result["available"] is True and result["reason"] is None
    first, second = result["clusters"]
    assert first["rank"] == 1 and second["rank"] == 2 and first["share"] >= second["share"]
    above, below = sorted(result["clusters"], key=lambda item: -float(item["center"]))
    assert below["side"] == "NEGATIVE" and above["side"] == "POSITIVE"
    # The strong neighbours 95 and 96 are one band, not two (and 96 is not lost between them).
    assert float(below["band_low"]) < 95 and float(below["band_high"]) > 96 and below["high_strike"] == "96"
    assert float(above["band_low"]) < 105 and float(above["band_high"]) > 106 and above["low_strike"] == "105"
    assert 95 < float(below["center"]) < 96 and 105 < float(above["center"]) < 106
    assert "PUT_WALL" in below["tags"] and {"CALL_WALL", "PEAK_GAMMA"} <= set(above["tags"])
    assert "FLIP_INSIDE" not in below["tags"] + above["tags"]
    assert all(item["share"] >= MIN_SHARE for item in result["clusters"])
    assert result["clustered_share"] == pytest.approx(first["share"] + second["share"], abs=1e-4)
    assert above["contains_spot"] is False and above["distance_to_spot_fraction"] > 0


def test_strike_spacing_does_not_decide_the_cluster():
    """The same gamma at one $5 strike or spread over five $0.50 strikes is one band around the same price."""
    coarse = replace(flat(70, 130, 5, 10.0), [(110, 600.0, -0.0)])
    fine = replace(flat(70, 130, 0.5, 1.0), [(109, 120.0, 0), (109.5, 120.0, 0), (110, 120.0, 0), (110.5, 120.0, 0),
                                              (111, 120.0, 0)])
    one, many = dealer_clusters(read(coarse))["clusters"], dealer_clusters(read(fine))["clusters"]
    assert len(one) == 1 and len(many) == 1
    one, many = one[0], many[0]
    assert float(one["center"]) == pytest.approx(110, abs=0.01) and float(many["center"]) == pytest.approx(110, abs=0.01)
    assert float(one["band_low"]) < 110 < float(one["band_high"]) and one["strikes"] == 1
    assert float(many["band_low"]) < 109 and float(many["band_high"]) > 111 and many["strikes"] == 5
    assert one["side"] == many["side"] == "POSITIVE"


def test_bands_never_overlap_and_a_strike_is_in_one_band_only():
    rows = replace(flat(85, 115, 0.5, 5.0), [(99, 0, -300.0), (100, 250.0, -250.0), (101, 300.0, 0),
                                              (102.5, 200.0, 0), (97.5, 0, -200.0)])
    clusters = sorted(dealer_clusters(read(rows))["clusters"], key=lambda item: float(item["band_low"]))
    assert len(clusters) >= 2
    for lower, upper in zip(clusters, clusters[1:]):
        assert float(lower["band_high"]) <= float(upper["band_low"])
    total = sum(abs(call) + abs(put) for _strike, call, put in rows)
    assert sum(item["gross"] for item in clusters) <= total


def test_a_broad_hump_is_one_band_at_its_core_of_at_most_three_percent():
    rows = replace(flat(70, 130, 1, 1.0), [(strike, 50.0, -50.0) for strike in range(95, 106)])
    clusters = dealer_clusters(read(rows))["clusters"]
    assert len(clusters) == 1
    assert float(clusters[0]["band_high"]) - float(clusters[0]["band_low"]) <= 3.05
    assert float(clusters[0]["band_low"]) <= 100 <= float(clusters[0]["band_high"])


def test_bumps_on_a_hump_are_not_clusters_but_a_separate_zone_is():
    """Nov 26 (user, MSFT): four touching bands over one hump 473-517. Uneven strikes on one hump give one band; a zone
    beyond a real dip stays its own band."""
    hump = [(strike, 40.0 + 15.0 * (strike % 3 == 0), -40.0) for strike in range(94, 107)]
    rows = replace(flat(70, 130, 1, 1.0), hump)
    assert len(dealer_clusters(read(rows))["clusters"]) == 1
    separate = replace(rows, [(112, 400.0, 0), (113, 300.0, 0)])
    clusters = sorted(dealer_clusters(read(separate))["clusters"], key=lambda item: float(item["center"]))
    assert len(clusters) == 2
    assert float(clusters[0]["band_low"]) <= 100 <= float(clusters[0]["band_high"]) and clusters[1]["side"] == "POSITIVE"
    assert float(clusters[1]["band_low"]) < 112 and float(clusters[1]["band_high"]) > 113


def test_even_gamma_has_no_cluster_and_far_strikes_are_ignored():
    even = dealer_clusters(read(flat(80, 120, 1, 10.0)))
    assert even["available"] is True and even["clusters"] == [] and even["reason"] == "NO_CONCENTRATION"
    far = replace(flat(80, 120, 1, 1.0), [(80, 5000.0, 0)])  # 20% below spot: outside the 15% window
    assert all(float(item["center"]) > 85 for item in dealer_clusters(read(far))["clusters"])


def test_place_and_share_do_not_depend_on_the_dealer_convention():
    rows = replace(flat(80, 120, 1, 10.0), [(95, 50.0, -400.0), (105, 500.0, -20.0)])
    mirrored = [(strike, -call, -put) for strike, call, put in rows]
    base, other = dealer_clusters(read(rows))["clusters"], dealer_clusters(read(mirrored))["clusters"]
    keys = ("band_low", "band_high", "center", "share", "gross", "strikes")
    assert [{key: item[key] for key in keys} for item in base] == [{key: item[key] for key in keys} for item in other]
    assert [item["side"] for item in base] == [{"POSITIVE": "NEGATIVE", "NEGATIVE": "POSITIVE"}[item["side"]]
                                                for item in other]


def test_flip_inside_and_spot_inside():
    rows = replace(flat(80, 120, 1, 10.0), [(100, 300.0, -280.0), (101, 200.0, -10.0)])
    cluster = dealer_clusters(read(rows, levels={"flip_spot": "100.4"}))["clusters"][0]
    assert cluster["contains_spot"] is True and "FLIP_INSIDE" in cluster["tags"]


def test_unavailable_reads_pass_their_reason():
    assert dealer_clusters(read([], available=False)) == {
        "version": VERSION, "rule": dealer_clusters(read([], available=False))["rule"], "available": False,
        "reason": "NO_CHAIN_CAPTURE", "clusters": []}
    assert dealer_clusters(read(flat(90, 110, 1, 1.0), greek="delta"))["reason"] == "NOT_A_GAMMA_READ"
    assert dealer_clusters(read(flat(90, 110, 1, 1.0), spot=None))["reason"] == "SPOT_UNAVAILABLE"
    assert dealer_clusters(read([]))["reason"] == "NO_STRIKES"
    assert dealer_clusters(read(flat(90, 110, 1, 0.0)))["reason"] == "NO_GAMMA"


# ---- the real read and the routes -------------------------------------------------------------------------------------

def contract(kind, strike, oi, *, expiry=date(2026, 12, 5), underlying="QQQ", spot=Decimal("600")):
    return dict(session_date=SESSION, underlying=underlying, contract_type=kind, expiration_date=expiry,
                strike_price=Decimal(str(strike)), open_interest=oi, day_volume=0, local_iv=0.22,
                implied_volatility=None, gamma=None, delta=None, risk_free_rate=0.04, dividend_yield=0.0,
                spot=spot, underlying_price=spot, observed_at=OBSERVED)


def chain_rows():
    rows = []
    for strike in range(540, 661, 5):
        call_oi = 30_000 if strike == 630 else 2_000
        put_oi = 40_000 if strike == 580 else 2_000
        rows += [contract("call", strike, call_oi), contract("put", strike, put_oi)]
    return rows


class Store:
    """The statements the exposure, levels and names reads issue, on `rt.option_breadth_current` / `_captures`."""

    def __init__(self, rows, captures):
        self.rows, self.captures, self.result, self.statements = rows, captures, [], []

    @contextmanager
    def cursor(self):
        yield self

    def execute(self, sql, params=()):
        self.statements.append(sql)
        self.result = []
        if sql.startswith("SET"):
            return
        if sql == exposure._NAMES_SESSION_SQL:
            (available_by,) = params
            found = [session for session, _name, state, at in self.captures if state == "COMPLETE" and at <= available_by]
            self.result = [(max(found) if found else None,)]
        elif sql == exposure._NAMES_SQL:
            session, available_by = params
            self.result = [(name,) for name in sorted({name for day, name, state, at in self.captures
                                                       if day == session and state == "COMPLETE" and at <= available_by})]
        elif sql.startswith("SELECT max(session_date) FROM rt.option_breadth_current"):
            underlyer, available_by = params
            found = [row["session_date"] for row in self.rows
                     if row["underlying"] == underlyer and row["observed_at"] <= available_by]
            self.result = [(max(found) if found else None,)]
        elif sql.startswith("SELECT DISTINCT underlying FROM rt.option_breadth_captures WHERE session_date=%s ORDER"):
            self.result = [(name,) for name in sorted({name for _day, name, _state, _at in self.captures})]
        elif "GROUP BY observed_at" in sql:
            session, underlyer, available_by = params
            counts = {}
            for row in self.rows:
                if row["session_date"] == session and row["underlying"] == underlyer and row["observed_at"] <= available_by:
                    counts[row["observed_at"]] = counts.get(row["observed_at"], 0) + 1
            self.result = sorted(counts.items(), reverse=True)
        elif sql.startswith("SELECT state,observed_at,contracts,reason FROM rt.option_breadth_captures"):
            session, underlyer, available_by = params
            found = sorted(at for day, name, _state, at in self.captures if name == underlyer and at <= available_by)
            if found:
                self.result = [("COMPLETE", found[-1], 0, None)]
        elif sql.startswith("SELECT contract_type,"):
            session, underlyer, observed = params
            self.result = [tuple(row[name] for name in exposure._ROW_NAMES) for row in self.rows
                           if row["session_date"] == session and row["underlying"] == underlyer
                           and row["observed_at"] == observed]
        else:
            raise AssertionError(f"Unexpected SQL: {sql}")

    def fetchone(self):
        return self.result[0] if self.result else None

    def fetchall(self):
        return list(self.result)


CAPTURES = [
    (date(2026, 11, 24), "IWM", "COMPLETE", datetime(2026, 11, 24, 20, 55, tzinfo=timezone.utc)),
    (SESSION, "QQQ", "COMPLETE", OBSERVED),
    (SESSION, "SPY", "COMPLETE", OBSERVED),
    (SESSION, "NVDA", "FAILED", OBSERVED),
]


def setup_function(_function):
    exposure._CHAIN_CACHE.clear()
    exposure._RESULT_CACHE.clear()


def _app(store):
    return create_realtime_portal_app(
        RealtimePortalRepositories(None, None, None, option_flow=RealtimeOptionFlowRepository(store.cursor)),
        clock=lambda: NOW,
    )


def test_clusters_on_a_real_read_sit_at_the_open_interest_concentrations():
    result = exposure.exposure_from_breadth_cursor(Store(chain_rows(), CAPTURES), underlyer="QQQ", available_by=NOW,
                                                   environment={})
    clusters = dealer_clusters(result)["clusters"]
    by_side = {item["side"]: item for item in clusters}
    assert float(by_side["POSITIVE"]["band_low"]) <= 630 <= float(by_side["POSITIVE"]["band_high"])
    assert float(by_side["NEGATIVE"]["band_low"]) <= 580 <= float(by_side["NEGATIVE"]["band_high"])
    assert "CALL_WALL" in by_side["POSITIVE"]["tags"] and "PUT_WALL" in by_side["NEGATIVE"]["tags"]


def test_levels_route_is_unchanged_without_clusters_and_adds_them_on_request(monkeypatch):
    monkeypatch.delenv(exposure.OPTIONS_EXPOSURE_GREEKS_SWITCH, raising=False)
    with TestClient(_app(Store(chain_rows(), CAPTURES))) as client:
        plain = client.get("/api/options/exposure/levels", params={"underlyer": "QQQ"})
        assert plain.status_code == 200
        body = plain.json()
        assert "clusters" not in body and body["scope"] == "all" and set(body) <= set(exposure.LEVELS_ONLY_KEYS)
        banded = client.get("/api/options/exposure/levels", params={"underlyer": "QQQ", "clusters": "true"}).json()
        assert {key: value for key, value in banded.items() if key != "clusters"} == body
        assert banded["clusters"]["available"] is True and banded["clusters"]["clusters"]
        # Every contract expires in 10 days: the 7-day scope has none, and the bands say why.
        weekly = client.get("/api/options/exposure/levels", params={"underlyer": "QQQ", "scope": "7d",
                                                                    "clusters": "true"}).json()
        assert weekly["scope"] == "7d" and weekly["available"] is False and weekly["reason"] == "NO_CONTRACTS_IN_SCOPE"
        assert weekly["clusters"]["available"] is False and weekly["clusters"]["reason"] == "NO_CONTRACTS_IN_SCOPE"
        assert client.get("/api/options/exposure/levels", params={"underlyer": "QQQ", "scope": "month"}).status_code == 422
        missing = client.get("/api/options/exposure/levels", params={"underlyer": "AAPL", "clusters": "true"}).json()
        assert missing["available"] is False and missing["reason"] == "NO_CHAIN_CAPTURE"
        assert missing["clusters"]["available"] is False and missing["clusters"]["reason"] == "NO_CHAIN_CAPTURE"


def test_names_route_lists_complete_captures_of_the_newest_session():
    """Permanent like the exposure read (its switch was retired in r189): no switch, always answers."""
    store = Store(chain_rows(), CAPTURES)
    with TestClient(_app(store)) as client:
        response = client.get("/api/options/exposure/names")
        assert response.status_code == 200
        body = response.json()
    assert body == {"contract": "options-exposure-names-v1", "available": True, "reason": None,
                    "session_date": "2026-11-25", "underlyers": ["QQQ", "SPY"]}
    assert not any("option_breadth_current" in sql for sql in store.statements)


def test_names_before_any_capture():
    body = exposure.exposure_names_cursor(Store([], []), available_by=NOW)
    assert body["available"] is False and body["underlyers"] == [] and body["reason"] == "NO_CHAIN_CAPTURE"
