"""Dec 5 2026 (user): SPY / QQQ / IWM 30-day IV with IV rank and percentile (`index_volatility`)."""
from datetime import date, datetime, timezone

from realtime import index_volatility as vol


def _summary(iv, session="2026-12-07", provider=True):
    tenor = {"days": 30, "atm_iv": iv + 0.002, "provider_atm_iv": iv if provider else None}
    return {"available": True, "session_date": session, "tenors": [{"days": 7, "atm_iv": 0.5, "provider_atm_iv": 0.5}, tenor]}


def test_fixed_file_has_a_year_of_each_index_with_the_unbracketed_days_empty():
    history = vol.reconstructed_history()
    for name in vol.NAMES:
        rows = history[name]
        assert len(rows) == 252 and rows[0]["session"] == "2025-11-26" and rows[-1]["session"] == "2026-11-27"
        empty = [row for row in rows if row["iv"] is None]
        assert len(empty) == 19 and all(row["flags"] == "UNBRACKETED" for row in empty)   # G102 IV2
    assert history["SPY"][-1]["iv"] == 0.20174


def test_tenor_iv_takes_the_providers_30_day_value_else_ours():
    assert vol.tenor_iv(_summary(0.17)) == 0.17
    assert abs(vol.tenor_iv(_summary(0.17, provider=False)) - 0.172) < 1e-12
    assert vol.tenor_iv({"available": False}) is None and vol.tenor_iv(None) is None


def test_chain_replaces_the_file_from_its_first_session_and_live_comes_last():
    file = [{"session": "2026-11-05", "iv": 0.10, "flags": None}, {"session": "2026-11-09", "iv": 0.11, "flags": None},
            {"session": "2026-11-10", "iv": 0.12, "flags": None}]
    chain = [{"session": "2026-11-09", "iv": 0.20}, {"session": "2026-11-10", "iv": None}, {"session": "2026-11-11", "iv": 0.22}]
    series = vol.merge(file, chain, ("2026-11-12", 0.25))
    assert [(point["session"], point["iv"], point["source"]) for point in series] == [
        ("2026-11-05", 0.10, "RECONSTRUCTED"), ("2026-11-09", 0.20, "CHAIN"), ("2026-11-10", 0.12, "RECONSTRUCTED"),
        ("2026-11-11", 0.22, "CHAIN"), ("2026-11-12", 0.25, "LIVE")]
    # A live value for a session already closed in the chain is not added twice.
    assert vol.merge(file, chain, ("2026-11-11", 0.3))[-1]["source"] == "CHAIN"


def test_rank_and_percentile_over_the_last_252_sessions_skip_gaps():
    series = [{"session": f"s{index:03}", "iv": None if index % 10 == 0 else 0.10 + index / 1000, "source": "X"} for index in range(300)]
    series[-1]["iv"] = 0.20
    result = vol.rank(series)
    window = series[-252:]
    values = [point["iv"] for point in window if point["iv"] is not None]
    assert result["sessions"] == 252 and result["with_value"] == len(values) and result["missing"] == 252 - len(values)
    low, high = min(values), max(values)
    assert result["iv_rank"] == round((0.20 - low) / (high - low), 6)
    assert result["iv_percentile"] == round(sum(value < 0.20 for value in values) / len(values), 6)


def test_chain_history_computes_each_session_once():
    calls = []

    class Cursor:
        def execute(self, sql, params):
            assert "final_capture" in sql and params[0] == "QQQ"

        def fetchall(self):
            return [(date(2026, 11, 9),), (date(2026, 11, 10),)]

    def summarize(cursor, *, underlyer, session_date):
        calls.append(session_date)
        return _summary(0.2 if session_date.day == 9 else 0.21, session_date.isoformat())

    vol._CHAIN_CACHE.clear()
    cutoff = datetime(2026, 12, 5, tzinfo=timezone.utc)
    first = vol.chain_history_cursor(Cursor(), underlyer="QQQ", available_by=cutoff, summarize=summarize)
    second = vol.chain_history_cursor(Cursor(), underlyer="QQQ", available_by=cutoff, summarize=summarize)
    assert first == second == [{"session": "2026-11-09", "iv": 0.2}, {"session": "2026-11-10", "iv": 0.21}]
    assert calls == [date(2026, 11, 9), date(2026, 11, 10)]
    vol._CHAIN_CACHE.clear()


def test_answer_without_a_chain_still_ranks_the_file_and_names_the_reason():
    read = vol.answer("SPY", None, reason="CHAIN_UNAVAILABLE")
    assert read["available"] and read["reason"] == "CHAIN_UNAVAILABLE"
    assert read["current"] == {"session": "2026-11-27", "iv": 0.20174, "source": "RECONSTRUCTED"}
    assert read["lookback"]["sessions"] == 252 and read["lookback"]["missing"] == 19
    assert 0 <= read["lookback"]["iv_rank"] <= 1 and 0 <= read["lookback"]["iv_percentile"] <= 1
    live = vol.answer("SPY", [{"session": "2026-11-30", "iv": 0.1695}], _summary(0.17, "2026-12-07"))
    assert live["current"]["source"] == "LIVE" and live["sources"] == ["CHAIN", "LIVE", "RECONSTRUCTED"]
    assert live["reason"] is None
