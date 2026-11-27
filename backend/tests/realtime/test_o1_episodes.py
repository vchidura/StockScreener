"""G106 O1 episodes (Nov 19): the episode lane (REALTIME_V3_O1_EPISODES, RECORD live) is retired in switch batch 2
(Nov 27 2026). The window no longer reads the episode inputs, logs no O1_EPISODES_RECORD line and writes no
`o1_episode` block; the key is ignored whatever its value. The policy and its thresholds stay: the PKG_HORIZON record
prices the O1 stop from `invalidation_adverse_move_bp`, and the window service still reads them at start.
"""
from pathlib import Path

import pytest

import realtime.advanced_options_native_loader as loader
import realtime.advanced_options_o1_episodes as episodes
from realtime.advanced_options_native_adapters import build_advanced_o1_executor
from realtime.advanced_options_o1_debit_vertical import O1_DEBIT_VERTICAL_SETTING
from realtime.advanced_options_o1_episodes import (
    O1_EPISODE_POLICY,
    O1_EPISODES_INVALIDATION_BP_SETTING,
    O1_EPISODES_MAX_ALERTS_SETTING,
    O1_EPISODES_MIN_GAP_MINUTES_SETTING,
    O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING,
    O1EpisodePolicy,
    o1_episode_policy,
    o1_episode_policy_from,
)
from realtime.advanced_options_o1_gates import O1_ZERO_DTE_SETTING
from realtime.advanced_options_o1_liquidity_floor import O1_LIQUIDITY_FLOOR_SETTING
from test_o1_debit_vertical import LONG_CALL, LONG_PUT, SHORT_CALL, _Cursor, _flow_row, _plan
from test_o1_liquidity_floor import _context

OLD_KEY = "REALTIME_V3_O1_EPISODES"
SETTINGS = (OLD_KEY, O1_EPISODES_MIN_GAP_MINUTES_SETTING, O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING,
            O1_EPISODES_MAX_ALERTS_SETTING, O1_EPISODES_INVALIDATION_BP_SETTING, O1_ZERO_DTE_SETTING,
            O1_LIQUIDITY_FLOOR_SETTING, O1_DEBIT_VERTICAL_SETTING)
# Pinned Nov 19: the built-in policy and so its hash.
POLICY_SHA256 = "5732e27141df1ee036250db866a0c8e31453878fb4590bc514cd951cbeab1105"


@pytest.fixture(autouse=True)
def _process_start(monkeypatch):
    """Every test starts as a fresh window process: settings unset, policy not read."""
    for key in SETTINGS:
        monkeypatch.delenv(key, raising=False)
    o1_episode_policy.cache_clear()
    yield
    o1_episode_policy.cache_clear()


# --- the retired lane ----------------------------------------------------------------------------------------------------

def test_only_the_policy_is_left():
    for name in ("O1_EPISODES_SETTING", "O1EpisodesMode", "o1_episodes_mode", "O1EpisodeRun", "O1EpisodeInputs",
                 "StoredO1Alert", "load_o1_episode_inputs_guarded", "run_episodes", "pending_o1_episode_blocks",
                 "apply_pending_o1_episode_blocks_cursor", "O1_EPISODES_RECORD_EVENT", "_alert_identity"):
        assert not hasattr(episodes, name), name
    for name in ("o1_episode_policy", "o1_episode_policy_from", "O1EpisodePolicy", "O1_EPISODE_POLICY"):
        assert hasattr(episodes, name), name


def _rows():
    from datetime import timedelta
    from uuid import NAMESPACE_URL, uuid5

    from test_o1_debit_vertical import CUTOFF

    rows = []
    for name, contract, minute in (("c345-a", LONG_CALL, 8), ("p335", LONG_PUT, 7), ("c350", SHORT_CALL, 6)):
        row = _flow_row(uuid5(NAMESPACE_URL, f"o1ep:{name}"), contract)
        event_time = CUTOFF - timedelta(minutes=minute)
        row.update(event_time=event_time, created_at=event_time + timedelta(seconds=1),
                   quote_time=event_time - timedelta(seconds=1), prior_open_interest=1000,
                   cumulative_volume_after=5000, underlyer="AAPL")
        rows.append(row)
    return tuple(rows)


def _load(monkeypatch, old):
    if old is None:
        monkeypatch.delenv(OLD_KEY, raising=False)
    else:
        monkeypatch.setenv(OLD_KEY, old)
    cursor = _Cursor(list(_rows()))
    lane, identity = loader._load_o1(cursor, _plan(), [])
    return lane, identity, cursor


@pytest.mark.parametrize("old", [None, "OFF", "RECORD", "ON", "junk"])
def test_the_o1_lane_ignores_the_retired_key(monkeypatch, capsys, old):
    """No episode read, no O1_EPISODES_* line, no episode identity part, the same evaluations, whatever the key says."""
    baseline_lane, baseline_identity, baseline_cursor = _load(monkeypatch, None)
    baseline = build_advanced_o1_executor(baseline_lane)(_context())
    capsys.readouterr()
    lane, identity, cursor = _load(monkeypatch, old)
    assert identity == baseline_identity and cursor.statements == baseline_cursor.statements
    assert not hasattr(lane, "o1_episodes")
    assert not any("O1_EPISODES" in str(item) for item in identity)
    result = build_advanced_o1_executor(lane)(_context())
    assert [(row.event_id, row.selection_status) for row in result.evaluations] == [
        (row.event_id, row.selection_status) for row in baseline.evaluations]
    assert "O1_EPISODES" not in capsys.readouterr().err


def test_the_projection_writes_no_episode_block():
    import inspect

    from realtime import advanced_options_projection as projection

    assert "o1_episode" not in inspect.getsource(projection)


# --- the policy (kept for PKG_HORIZON) -------------------------------------------------------------------------------------

def test_built_in_policy_and_its_hash():
    policy = O1_EPISODE_POLICY
    assert (policy.version, policy.realert_minimum_gap_minutes, policy.realert_minimum_premium_multiple_pct,
            policy.maximum_alerts_per_key, policy.invalidation_adverse_move_bp) == ("o1_alert_episodes_v1", 60, 200, 2,
                                                                                   150)
    assert policy.execution_permission is False
    assert policy.sha256 == POLICY_SHA256
    assert o1_episode_policy_from({}) is policy
    explicit = {O1_EPISODES_MIN_GAP_MINUTES_SETTING: "60", O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING: " 200 ",
                O1_EPISODES_MAX_ALERTS_SETTING: "2", O1_EPISODES_INVALIDATION_BP_SETTING: "150"}
    assert o1_episode_policy_from(explicit) is policy
    assert O1EpisodePolicy.model_validate_json(policy.canonical_json()) == policy


def test_set_thresholds_are_stamped_into_the_policy():
    changed = o1_episode_policy_from({O1_EPISODES_MIN_GAP_MINUTES_SETTING: "90",
                                      O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING: "300",
                                      O1_EPISODES_MAX_ALERTS_SETTING: "3", O1_EPISODES_INVALIDATION_BP_SETTING: "100"})
    assert (changed.realert_minimum_gap_minutes, changed.realert_minimum_premium_multiple_pct,
            changed.maximum_alerts_per_key, changed.invalidation_adverse_move_bp) == (90, 300, 3, 100)
    assert changed.sha256 != POLICY_SHA256


@pytest.mark.parametrize("key,bad", [
    (O1_EPISODES_MIN_GAP_MINUTES_SETTING, "-1"), (O1_EPISODES_MIN_GAP_MINUTES_SETTING, "1.5"),
    (O1_EPISODES_PREMIUM_MULTIPLE_PCT_SETTING, "2x"), (O1_EPISODES_MAX_ALERTS_SETTING, "0"),
    (O1_EPISODES_MAX_ALERTS_SETTING, "two"), (O1_EPISODES_INVALIDATION_BP_SETTING, "0"),
    (O1_EPISODES_INVALIDATION_BP_SETTING, "1.5%"),
])
def test_invalid_thresholds_fail_loudly(key, bad):
    with pytest.raises(ValueError, match=key):
        o1_episode_policy_from({key: bad})


def test_policy_is_read_once_per_process(monkeypatch):
    monkeypatch.setenv(O1_EPISODES_MIN_GAP_MINUTES_SETTING, "30")
    first = o1_episode_policy()
    monkeypatch.setenv(O1_EPISODES_MIN_GAP_MINUTES_SETTING, "5")
    assert o1_episode_policy() is first and first.realert_minimum_gap_minutes == 30


def test_window_service_start_reads_the_policy_but_not_the_retired_key():
    source = (Path(loader.__file__).parents[1] / "scripts" / "run_advanced_options_v3_production.py").read_text(
        encoding="utf-8")
    start = source.index("kind = AdvancedOptionsProcessKind(")
    block = source[start:source.index("provider = None", start)]
    assert "o1_episodes_mode()" not in block and "o1_episode_policy()" in block


def test_pkg_horizon_prices_the_o1_stop_from_the_policy(monkeypatch):
    from realtime import advanced_options_pkg_horizon as horizon

    assert horizon._o1_levels()[0] == O1_EPISODE_POLICY.invalidation_adverse_move_bp == 150
    o1_episode_policy.cache_clear()
    monkeypatch.setenv(O1_EPISODES_INVALIDATION_BP_SETTING, "120")
    assert horizon._o1_levels()[0] == 120
