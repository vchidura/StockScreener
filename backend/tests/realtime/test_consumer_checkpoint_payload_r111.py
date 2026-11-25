"""G102 R111 (Nov 20): migration 056 widens rt.consumer_checkpoints' payload CHECK to 16 MiB and the flow role's
REALTIME_V3_FLOW_MAX_CHECKPOINT_BYTES may go up to that cap (default unchanged)."""
import pytest

from realtime.advanced_options_p8_roles import (
    FLOW_MAX_CHECKPOINT_BYTES_CEILING,
    flow_max_checkpoint_bytes,
)
from realtime.migrations import (
    EXPECTED_V2_DATABASE_NAME,
    V2_MIGRATIONS_DIR,
    load_realtime_migrations,
    plan_realtime_migrations,
)
from realtime.option_flow.checkpoint_state import DEFAULT_MAX_STATE_BYTES


def test_migration_056_only_widens_the_payload_check():
    migrations = load_realtime_migrations(V2_MIGRATIONS_DIR)
    last = next(item for item in migrations if item.sequence == 56)  # 057 (G106 RB) follows it
    assert last.version == "056_g102_consumer_checkpoint_payload_16mib" and last.sequence == 56
    sql = last.sql
    assert "DROP CONSTRAINT consumer_checkpoints_state_payload_check" in sql
    assert "octet_length(state_payload) <= 16777216" in sql
    assert "octet_length(state_payload) >= 1" in sql
    statements = [line.strip().upper() for line in sql.splitlines() if line.strip() and not line.strip().startswith("--")]
    assert not [line for line in statements if line.startswith(("GRANT", "REVOKE", "CREATE", "DROP TABLE", "UPDATE", "DELETE"))]


def test_live_plan_from_055_has_056_pending_first():
    migrations = load_realtime_migrations(V2_MIGRATIONS_DIR)
    applied = {item.version: item.checksum_sha256 for item in migrations if item.sequence <= 55}
    plan = plan_realtime_migrations(EXPECTED_V2_DATABASE_NAME, applied, migrations)
    assert [item.version for item in plan.pending][:1] == ["056_g102_consumer_checkpoint_payload_16mib"]


def test_flow_bound_default_and_ceiling_match_the_database():
    assert DEFAULT_MAX_STATE_BYTES == 1_000_000
    assert flow_max_checkpoint_bytes({}) == 1_000_000
    assert FLOW_MAX_CHECKPOINT_BYTES_CEILING == 16_777_216
    assert flow_max_checkpoint_bytes({"REALTIME_V3_FLOW_MAX_CHECKPOINT_BYTES": "16000000"}) == 16_000_000
    with pytest.raises(ValueError):
        flow_max_checkpoint_bytes({"REALTIME_V3_FLOW_MAX_CHECKPOINT_BYTES": "16777217"})
