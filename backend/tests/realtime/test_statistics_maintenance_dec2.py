"""r204 D (Dec 2): planner statistics for the Options tables read from the open.

Dec 1 14:37 / 14:41 the OI-change RECORD query timed out twice (20 s; 21.5 ms with fresh statistics): rt.option_breadth_daily
was last analyzed Nov 27 18:20, so the rows written after the Nov 30 close were unknown to the planner. The watch list now
holds option_breadth_current / option_breadth_daily and the session day's partitions of rt.option_rest_trades and
rt.option_breadth_observations (RANGE (session_date), `<parent>_p<YYYYMMDD>`); the previous session's partitions are
analyzed on changes only."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

from realtime.statistics_maintenance import (
    AUTOANALYZE_OPTIONS,
    WATCHED_TABLES,
    refresh_planner_statistics_cursor,
    session_day_partitions,
    watched_tables,
)
from scripts import run_realtime_v2_retention_service as script

UTC = timezone.utc
OPEN = datetime(2026, 12, 2, 14, 30, tzinfo=UTC)
CLOSE = datetime(2026, 12, 2, 21, 0, tzinfo=UTC)
ACTIVATION = OPEN - timedelta(minutes=30)
TUNED = list(AUTOANALYZE_OPTIONS)
TODAY = ("option_rest_trades_p20261202", "option_breadth_observations_p20261202")
PREVIOUS = ("option_rest_trades_p20261201", "option_breadth_observations_p20261201")


class StatsCursor:
    def __init__(self, rows):
        self.rows, self.statements, self.asked = rows, [], None

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if sql.startswith("SELECT stat.relname"):
            self.asked = list(params[0])
            self.result = [(name, *values) for name, values in self.rows.items() if name in params[0]]
        else:
            self.result = []

    def fetchall(self):
        return self.result


def refresh(rows, checked_at, *, previous_session=date(2026, 12, 1), session_open=OPEN, session_close=CLOSE):
    cursor = StatsCursor(rows)
    result = refresh_planner_statistics_cursor(cursor, checked_at=checked_at, session_open=session_open,
                                               session_close=session_close, previous_session=previous_session)
    return result, [sql for sql in cursor.statements if not sql.startswith("SELECT")], cursor.asked


def test_the_watch_list_holds_the_options_tables_and_the_session_day_partitions():
    assert {"option_breadth_current", "option_breadth_daily"} <= set(WATCHED_TABLES)
    assert session_day_partitions(date(2026, 12, 2)) == TODAY and session_day_partitions(None) == ()
    assert watched_tables(OPEN, date(2026, 12, 2)) == (
        "bar_catalog", "bar_head", "option_breadth_current", "option_breadth_daily", "bar_revisions_p20261201", *TODAY,
    )
    assert watched_tables(OPEN) == watched_tables(OPEN, None) and not set(TODAY) & set(watched_tables(OPEN))


def test_the_session_date_is_the_open_in_new_york_not_the_utc_date():
    """After 00:00 UTC (19:00 ET) the UTC date is the next day; the step still watches the session's own partitions."""
    evening = datetime(2026, 12, 3, 1, 0, tzinfo=UTC)
    _result, _writes, asked = refresh({}, evening)
    assert set(TODAY) <= set(asked) and "option_rest_trades_p20261203" not in asked


def test_dec1_case_stale_daily_statistics_are_refreshed_at_activation():
    """The Dec 1 failure: option_breadth_daily analyzed Nov 27, rows written after the previous close."""
    nov27 = datetime(2026, 11, 27, 18, 20, tzinfo=UTC)
    rows = {
        "option_breadth_daily": (28_884, nov27, []),
        "option_breadth_current": (1_000, datetime(2026, 12, 1, 14, 52, tzinfo=UTC), []),
        TODAY[0]: (0, None, []), TODAY[1]: (0, None, []),
    }
    result, writes, _asked = refresh(rows, ACTIVATION + timedelta(minutes=1))
    assert 'ANALYZE rt."option_breadth_daily"' in writes and 'ANALYZE rt."option_breadth_current"' in writes
    assert all(f'ANALYZE rt."{name}"' in writes for name in TODAY)
    assert set(result["autoanalyze_tuned"]) == {"option_breadth_daily", "option_breadth_current", *TODAY}
    assert result["state"] == "READY"


def test_before_activation_fresh_options_statistics_are_left_alone():
    fresh = ACTIVATION - timedelta(hours=2)
    rows = {name: (10, fresh, TUNED) for name in ("option_breadth_current", "option_breadth_daily", *TODAY, *PREVIOUS)}
    result, writes, _asked = refresh(rows, ACTIVATION - timedelta(minutes=30))
    assert writes == [] and result["analyzed"] == []


def test_the_previous_session_partitions_are_analyzed_on_changes_only():
    """REST enrichment writes the previous day's partitions after their day: one ANALYZE once 5,000 rows changed, tuned
    autoanalyze; never the activation rule and never an alarm."""
    yesterday = datetime(2026, 12, 1, 20, 52, tzinfo=UTC)
    rows = {PREVIOUS[0]: (151_256, yesterday, []), PREVIOUS[1]: (4_000, yesterday, TUNED)}
    result, writes, asked = refresh(rows, ACTIVATION + timedelta(minutes=20))
    assert set(PREVIOUS) <= set(asked)
    assert writes == [
        'ALTER TABLE rt."option_rest_trades_p20261201" SET '
        '(autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 5000)',
        'ANALYZE rt."option_rest_trades_p20261201"',
    ]
    assert result["alarms"] == [] and result["state"] == "READY"


def test_stale_session_day_statistics_raise_the_alarm_but_the_previous_ones_do_not():
    stale = ACTIVATION - timedelta(days=1)
    rows = {name: (0, stale, TUNED) for name in (*TODAY, *PREVIOUS, "option_breadth_daily")}
    late, _writes, _asked = refresh(rows, ACTIVATION + timedelta(minutes=15))
    assert late["alarms"] == sorted(["option_breadth_daily", *TODAY]) and late["state"] == "ALARM"


def test_without_a_session_no_day_partition_is_watched():
    result, _writes, asked = refresh({}, datetime(2026, 12, 5, 15, 0, tzinfo=UTC), previous_session=None,
                                     session_open=None, session_close=None)
    assert not any("_p2026120" in name and not name.startswith("bar_revisions") for name in asked)
    assert result["state"] == "READY"


def test_the_retention_service_passes_the_previous_session(monkeypatch, tmp_path):
    seen = []

    def recorder(cursor, **kwargs):
        seen.append(kwargs)
        return {"state": "READY"}

    class Connection:
        def cursor(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, *args):
            pass

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    calendar = SimpleNamespace(
        session_on_or_after=lambda day: day, session_open=lambda day: OPEN, session_close=lambda day: CLOSE,
        previous_session_date=lambda day: date(2026, 12, 1),
    )
    monkeypatch.setattr(script, "refresh_planner_statistics_cursor", recorder)
    script.PlannerStatistics(Connection, tmp_path / "status.statistics.json", calendar=calendar)(ACTIVATION)
    assert seen[0]["previous_session"] == date(2026, 12, 1) and seen[0]["session_open"] == OPEN
