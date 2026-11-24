"""Options tide (Nov 24, user): net option premium and volume through the session, from the stored prints.

For one underlying and one Options cohort (one session), every stored single-leg print that traded at or above the
ask adds its premium and contracts, and every one at or below the bid subtracts them, separately for calls and for
puts, in 5-minute buckets. The answer carries the per-bucket values and their running totals.

Coverage is what `rt.option_flow_events` holds: prints that passed the stream's size or premium filter, on the
contracts the stream follows. Prints inside the spread, multi-leg prints and prints without a usable quote are not
in the net and are reported beside it. Canceled or corrected prints are left out by reading first revisions marked
INCLUDED, as the Options research reads do. Read-only; nothing is stored.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from threading import Lock

CONTRACT = "options-tide-v1"
BUCKET_SECONDS = 300
CACHE_SECONDS = 60
CACHE_ENTRIES = 32
ASK, BID, INSIDE = "AT_OR_ABOVE_ASK", "AT_OR_BELOW_BID", "INSIDE_SPREAD"
DEFINITION = (
    "Premium (and contracts) of stored single-leg option prints traded at or above the ask, minus those traded at "
    "or below the bid, for calls and for puts, summed through the session in 5-minute steps. Stored prints are the "
    "ones that passed the stream's size or premium filter on the contracts it follows, so totals are smaller than a "
    "whole-market figure."
)

_SESSION_SQL = (
    "SELECT session_date FROM rt.option_flow_events WHERE cohort_id=%s AND underlyer=%s AND event_time<=%s "
    "ORDER BY event_time DESC LIMIT 1"
)
# The distinct underlyings of the cohort through its (cohort_id, underlyer, event_time) index, one probe each.
_UNDERLYERS_SQL = (
    "WITH RECURSIVE names AS ("
    "(SELECT underlyer FROM rt.option_flow_events WHERE cohort_id=%s ORDER BY underlyer LIMIT 1) "
    "UNION ALL SELECT (SELECT underlyer FROM rt.option_flow_events WHERE cohort_id=%s AND underlyer>names.underlyer "
    "ORDER BY underlyer LIMIT 1) FROM names WHERE names.underlyer IS NOT NULL) "
    "SELECT underlyer FROM names WHERE underlyer IS NOT NULL"
)
_BUCKETS_SQL = (
    "SELECT (floor(extract(epoch FROM event_time)/%s)*%s)::bigint AS bucket,"
    "substring(contract_ticker from '([CP])[0-9]{8}$') AS option_right,"
    "CASE WHEN is_multi_leg THEN 'MULTI_LEG' ELSE side_class END AS side,"
    "sum(premium) AS premium,sum(size) AS contracts,count(*) AS prints,max(event_time) AS newest "
    "FROM rt.option_flow_events "
    "WHERE cohort_id=%s AND underlyer=%s AND event_time>=%s AND event_time<=%s AND session_date=%s "
    "AND provider_tier='MASSIVE_ADVANCED' AND trade_treatment='INCLUDED' AND revision=1 "
    "GROUP BY 1,2,3 ORDER BY 1"
)


def _value(row, index, name):
    return row[name] if hasattr(row, "keys") else row[index]


def build_tide(rows) -> dict[str, object]:
    """Buckets, running totals and coverage from the grouped rows (bucket, right, side, premium, contracts, prints,
    newest). A print whose ticker does not name a call or a put is counted in the coverage only."""
    buckets: dict[int, dict[str, float]] = {}
    coverage = {"net": 0.0, "inside_spread": 0.0, "multi_leg": 0.0, "other": 0.0}
    prints = net_prints = 0
    newest = None
    for row in rows:
        bucket, right, side = int(_value(row, 0, "bucket")), _value(row, 1, "option_right"), _value(row, 2, "side")
        premium, contracts = float(_value(row, 3, "premium")), int(_value(row, 4, "contracts"))
        count, seen = int(_value(row, 5, "prints")), _value(row, 6, "newest")
        prints += count
        newest = seen if newest is None or seen > newest else newest
        if right in ("C", "P") and side in (ASK, BID):
            sign = 1 if side == ASK else -1
            entry = buckets.setdefault(bucket, {
                "call_ask_premium": 0.0, "call_bid_premium": 0.0, "put_ask_premium": 0.0, "put_bid_premium": 0.0,
                "call_net_contracts": 0, "put_net_contracts": 0,
            })
            entry[f"{'call' if right == 'C' else 'put'}_{'ask' if side == ASK else 'bid'}_premium"] += premium
            entry[f"{'call' if right == 'C' else 'put'}_net_contracts"] += sign * contracts
            coverage["net"] += premium
            net_prints += count
        else:
            coverage["inside_spread" if side == INSIDE else "multi_leg" if side == "MULTI_LEG" else "other"] += premium
    series, call_total, put_total, volume_total = [], 0.0, 0.0, 0
    for bucket in sorted(buckets):
        entry = buckets[bucket]
        call_net = entry["call_ask_premium"] - entry["call_bid_premium"]
        put_net = entry["put_ask_premium"] - entry["put_bid_premium"]
        call_total += call_net
        put_total += put_net
        volume_total += entry["call_net_contracts"] - entry["put_net_contracts"]
        series.append({
            "time": bucket,
            "call_net_premium": round(call_net, 2), "put_net_premium": round(put_net, 2),
            "call_ask_premium": round(entry["call_ask_premium"], 2), "call_bid_premium": round(entry["call_bid_premium"], 2),
            "put_ask_premium": round(entry["put_ask_premium"], 2), "put_bid_premium": round(entry["put_bid_premium"], 2),
            "cumulative_call_net_premium": round(call_total, 2), "cumulative_put_net_premium": round(put_total, 2),
            "cumulative_net_volume": volume_total,
        })
    stored = sum(coverage.values())
    return {
        "buckets": series,
        "totals": {
            "call_net_premium": round(call_total, 2), "put_net_premium": round(put_total, 2), "net_volume": volume_total,
            "prints": prints, "prints_in_net": net_prints,
            "premium_in_net": round(coverage["net"], 2),
            "premium_inside_spread": round(coverage["inside_spread"], 2),
            "premium_multi_leg": round(coverage["multi_leg"], 2),
            "premium_other": round(coverage["other"], 2),
            "premium_in_net_fraction": round(coverage["net"] / stored, 4) if stored > 0 else None,
        },
        "observed_through": newest.isoformat() if newest is not None else None,
    }


def tide_from_events_cursor(cursor, *, cohort_id, underlyer: str, available_by: datetime) -> dict[str, object]:
    """Three bounded reads on the cohort's own index: its underlyings, the session of the newest print of this
    underlying, and that session's grouped prints."""
    base = {
        "contract": CONTRACT, "underlyer": underlyer, "cohort_id": str(cohort_id), "bucket_seconds": BUCKET_SECONDS,
        "definition": DEFINITION, "provider_fetch_performed": False,
    }
    cursor.execute(_UNDERLYERS_SQL, (str(cohort_id), str(cohort_id)))
    base["underlyers"] = [_value(row, 0, "underlyer") for row in cursor.fetchall()]
    cursor.execute(_SESSION_SQL, (str(cohort_id), underlyer, available_by))
    row = cursor.fetchone()
    if row is None:
        return dict(base, available=False, reason="NO_STORED_PRINTS", session_date=None, buckets=[], totals=None,
                    observed_through=None)
    session_date = _value(row, 0, "session_date")
    day_start = datetime.combine(session_date, datetime.min.time(), tzinfo=timezone.utc)
    cursor.execute(_BUCKETS_SQL, (BUCKET_SECONDS, BUCKET_SECONDS, str(cohort_id), underlyer, day_start, available_by,
                                  session_date))
    tide = build_tide(cursor.fetchall())
    return dict(base, available=bool(tide["buckets"]), reason=None if tide["buckets"] else "NO_CLASSIFIED_PRINTS",
                session_date=session_date.isoformat(), **tide)


class TideCache:
    """Keeps an answer per (cohort, underlying) for `CACHE_SECONDS`, so several open pages cost one read a minute."""

    def __init__(self, *, clock=time.monotonic, seconds=CACHE_SECONDS, entries=CACHE_ENTRIES):
        self._clock, self._seconds, self._entries = clock, seconds, entries
        self._lock = Lock()
        self._values: dict[tuple[str, str], tuple[float, dict[str, object]]] = {}

    def get(self, key, load):
        now = self._clock()
        with self._lock:
            kept = self._values.get(key)
            if kept is not None and now - kept[0] <= self._seconds:
                return kept[1]
        value = load()
        with self._lock:
            if len(self._values) >= self._entries and key not in self._values:
                self._values.pop(min(self._values, key=lambda item: self._values[item][0]))
            self._values[key] = (now, value)
        return value
