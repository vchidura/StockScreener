"""G102 R84c (Nov 22): a split re-sent with fields added (new payload hash, same effective date / from / to) does not mark
the bars adjusted before it as stale. Same rule as R84b's drift content."""
from __future__ import annotations

import inspect
import re

from realtime import equity_history


def _lineage_sql() -> str:
    source = inspect.getsource(equity_history)
    start = source.index('"EXISTS (SELECT 1 FROM ref.corporate_action_revisions AS action "')
    end = source.index('"AS stale_adjustment_lineage "', start)
    return " ".join(re.findall(r'"((?:[^"\\]|\\.)*)"', source[start:end]))


def test_a_known_revision_matches_by_hash_or_by_split_content():
    sql = _lineage_sql()
    assert "prior.payload_sha256=action.payload_sha256" in sql
    assert "prior.effective_date=action.effective_date" in sql
    assert "prior.split_from IS NOT DISTINCT FROM action.split_from" in sql
    assert "prior.split_to IS NOT DISTINCT FROM action.split_to" in sql
    # Both alternatives sit inside one group, still bounded by the same identity and by what was known at the bar.
    group = sql[sql.index("AND (prior.payload_sha256"):]
    assert group.index(" OR (prior.action_type='SPLIT'") < group.index("AND prior.received_at<=revision.observed_at")
    assert "prior.source=action.source AND prior.source_key=action.source_key" in sql
    assert sql.count("(") == sql.count(")")


def test_a_different_ratio_or_date_is_still_a_new_split():
    # The content alternative names all three split fields: a changed ratio or date cannot match through it.
    sql = _lineage_sql()
    alternative = sql[sql.index("OR (prior.action_type='SPLIT'"):sql.index("AND prior.received_at<=revision.observed_at")]
    for field in ("effective_date", "split_from", "split_to"):
        assert f"prior.{field}" in alternative and f"action.{field}" in alternative
    assert " OR " not in alternative[3:]
