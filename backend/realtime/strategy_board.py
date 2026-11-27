"""Strategy pages (Nov 26, user): one strategy's rows for one page, without the whole release on every read.

Each strategy page used to ask `/api/strategies/daily?strategy=...`, which read the retained strategies release (the
six scanners' output for every member, several MB), verified it and returned one scanner. This reader keeps the
release's scanners in memory, per interval, and looks up which release is current at most every `RECHECK_SECONDS`
(one small release lookup); the release itself is read again only when that changes, which is once a day for 1d and
once an hour for 1h. The hourly release is read only when a page asks for 1h.

A page's answer is its scanners' native rows, the coverage of each scanner (who could not be evaluated, and why), and
a `context` row per ticker taken from the Stocks Research board (sector, trend, direction, strength against SPY, the
strategy's last sessions) so the page needs no second request. Context and outcomes are daily facts; an hourly read
carries the context without the strategy history.
"""
from __future__ import annotations

import time
from threading import Lock

from .dashboard_projection import DAILY_SCANNER_CONTRACTS
from equity.portal_scanners import HOURLY_SCANNER_CONTRACTS

CONTRACT = "strategy-board-v1"
RECHECK_SECONDS = 30.0
# How long a page's research context (the Stocks Research board) is reused before it is asked for again. Asking costs
# the retained summary read (about half a second on the Nov 25 copy), which a held strategy page should not pay each time.
CONTEXT_SECONDS = 30.0
INTERVALS = ("1d", "1h")
# page -> ((scanner name in the answer, release contract name, Stocks Research strategy key), ...)
PAGES = {
    "gaps": (("gaps", "gaps", "gaps"), ("fvg", "fvg", "fvg")),
    "ma-crossover": (("ma", "ma-crossover", "ma"),),
    "momentum-pullback": (("momentum", "momentum-pullback", "momentum"),),
    "bearish-bounce": (("bearish", "bearish-bounce", "bearish"),),
    "fibonacci": (("fibonacci", "fibonacci", "fibonacci"),),
}
EVALUATED = ("COMPLETE", "COMPLETE_EMPTY")
_SCANNER_FIELDS = ("interval", "scan_datetime", "total_scanned", "total_signals", "lookback", "short_period",
                   "long_period", "min_swing_pct", "swing_policy")
_CONTEXT_FIELDS = ("sector", "kind", "close", "change", "trend", "trend_label", "net", "direction", "rank_60",
                   "volatility_state", "relative_volume", "live", "session")


# Nov 27 (first read of real data: Fibonacci 1.1 MB, gaps 750 KB): what a page does not show is left out of its
# answer. A Fibonacci row carries every confirmed leg and five scenarios (5 KB of its 8 KB); the page uses two prices.
_DROPPED = {
    "gaps": ("current_open", "current_high", "current_low", "gap_diff", "gap_index"),
    "fvg": ("current_open", "current_high", "current_low", "bull_unmitigated", "bear_unmitigated", "total_fvgs",
            "streak_count", "streak_direction", "fvg_size", "fvg_pct", "trend"),
    "fibonacci": ("confirmed_legs", "target_levels", "retracement_levels", "extension_levels", "upside_extensions",
                  "downside_extensions", "support_fibs", "resistance_fibs", "nearest_support", "nearest_resistance",
                  "developing_pivot", "swing_basis", "scope_bars"),
}


# Nov 27 (user): a fair value gap more than 10% from the last close is not sent to the page at all, open or filled.
# On the Nov 25 close that was most of what "Spent and far" listed. The stored release still holds every row.
FVG_FAR_PCT = 10.0


def _kept(name, row):
    if name != "fvg":
        return True
    close, low, high = row.get("last_close"), row.get("fvg_low"), row.get("fvg_high")
    if not close or low is None or high is None or low <= close <= high:
        return True
    return min(abs(close - low), abs(close - high)) / close * 100 <= FVG_FAR_PCT


def _row(name, row):
    dropped = _DROPPED.get(name)
    if not dropped:
        return row
    kept = {key: value for key, value in row.items() if key not in dropped}
    if name == "fibonacci" and isinstance(row.get("active_leg"), dict):
        leg = row["active_leg"]
        kept["active_leg"] = {"status": leg.get("status"), "confirmation": {"price": (leg.get("confirmation") or {}).get("price")},
                              "start": {"price": (leg.get("start") or {}).get("price")}}
    return kept


class StrategyBoardUnavailable(LookupError):
    pass


def contract_key(name: str, interval: str) -> str:
    daily = DAILY_SCANNER_CONTRACTS[name]
    return daily if interval == "1d" else HOURLY_SCANNER_CONTRACTS[daily]


def _coverage(analysis):
    members = analysis.get("members", ())
    return {
        "status": analysis.get("status"), "evaluated": analysis.get("total_evaluated"),
        "unavailable": analysis.get("total_unavailable"),
        "not_evaluated": [
            {"ticker": member["ticker"], "status": member.get("status"), "reason": member.get("reason"),
             "available_bars": member.get("available_bars"), "required_bars": member.get("required_bars")}
            for member in members if member.get("status") not in EVALUATED
        ],
    }


def _run(lane):
    """Trailing sessions with an active setup on the same side (0 when the last session has none)."""
    if not lane or lane[-1][1] != 2:
        return 0
    side, count = lane[-1][0], 0
    for direction, strength in reversed(lane):
        if strength != 2 or direction != side:
            break
        count += 1
    return count


def page_slices(release: dict, interval: str) -> dict:
    """page -> the part of a release (`read(view="evaluations")`'s answer) that page shows."""
    publication = release["publication"]
    head = {
        "interval": interval, "session": publication.get("session"), "market_time": publication.get("market_time"),
        "generated_at": publication.get("generated_at"), "status": publication.get("status"),
        "snapshot_id": publication.get("snapshot_id"), "cohort_id": publication.get("cohort_id"),
        "release_type": publication.get("release_type"), "staleness_sessions": publication.get("staleness_sessions"),
        "members": len(release.get("members", ())), "scanner_basis": release.get("scanner_basis"),
    }
    pages = {}
    for page, parts in PAGES.items():
        scanners, coverage = {}, {}
        for name, contract, _fact in parts:
            key = contract_key(contract, interval)
            scanner = release["scanners"][key]
            scanners[name] = {field: scanner[field] for field in _SCANNER_FIELDS if field in scanner} | {
                "results": [_row(name, row) for row in scanner["results"] if _kept(name, row)]}
            coverage[name] = _coverage(release.get("analysis", {}).get(key, {}))
        pages[page] = {"contract": CONTRACT, "strategy": page, **head, "scanners": scanners, "coverage": coverage,
                       "provider_fetch_performed": False}
    return pages


def page_context(page: str, slice_: dict, board: dict | None, *, history: bool) -> dict:
    """The research context of the tickers on a page: {"context": ticker -> row, "sessions", "outcomes", "facts"}."""
    if not board:
        return {"context": {}, "sessions": [], "outcomes": {}, "facts": None, "live": None}
    wanted = {row["ticker"] for scanner in slice_["scanners"].values() for row in scanner["results"]}
    facts = [fact for _name, _contract, fact in PAGES[page]]
    context = {}
    for row in board.get("rows", ()):
        if row["ticker"] not in wanted:
            continue
        item = {field: row.get(field) for field in _CONTEXT_FIELDS}
        item["relative_spy"] = (row.get("relative") or {}).get("SPY")
        if history:
            lanes = {fact: (row.get("lanes") or {}).get(fact) or [] for fact in facts}
            item["lanes"] = lanes
            item["run"] = {fact: _run(lane) for fact, lane in lanes.items()}
        context[row["ticker"]] = item
    outcomes = board.get("outcomes") or {}
    return {
        "context": context, "sessions": board.get("sessions", []) if history else [],
        "outcomes": {fact: outcomes[fact] for fact in facts if fact in outcomes} if history else {},
        "facts": board.get("facts") if history else None, "live": board.get("live"),
    }


class StrategyBoardReader:
    """`latest(interval)` returns the id of the release a retained read would choose (None when there is none);
    `load(interval, snapshot_id)` returns that release's evaluations view."""

    def __init__(self, *, clock=time.monotonic, recheck=RECHECK_SECONDS):
        self._clock, self._recheck = clock, recheck
        self._lock = Lock()
        self._releases: dict = {}   # (cohort, interval) -> {"snapshot_id", "checked", "pages"}
        self._joined: dict = {}     # (cohort, interval, page) -> ((snapshot_id, board identity), answer)
        self._boards: dict = {}     # cohort -> (read at, research board)

    def context(self, cohort_id, load_board):
        """The research board of a cohort, asked for at most every `CONTEXT_SECONDS` (`load_board()` returns it, or
        None when it cannot be read; None is not held, so the next request asks again)."""
        key = str(cohort_id)
        with self._lock:
            held = self._boards.get(key)
            if held is not None and self._clock() - held[0] <= CONTEXT_SECONDS:
                return held[1]
        board = load_board()
        if board is not None:
            with self._lock:
                self._boards[key] = (self._clock(), board)
        return board

    def read(self, page, interval, cohort_id, latest, load, board=None):
        if page not in PAGES:
            raise KeyError(page)
        if interval not in INTERVALS:
            raise ValueError(interval)
        scope = (str(cohort_id), interval)
        with self._lock:
            held = self._releases.get(scope)
            now = self._clock()
            if held is None or now - held["checked"] > self._recheck:
                snapshot_id = latest(interval)
                if snapshot_id is None:
                    self._releases.pop(scope, None)
                    raise StrategyBoardUnavailable(f"No retained {interval} strategy release for this cohort")
                if held is None or held["snapshot_id"] != str(snapshot_id):
                    held = {"snapshot_id": str(snapshot_id), "pages": page_slices(load(interval, snapshot_id), interval)}
                    self._releases[scope] = held
                held["checked"] = now
            slice_ = held["pages"][page]
            identity = (held["snapshot_id"], id(board))
            joined = self._joined.get((*scope, page))
            if joined is None or joined[0] != identity:
                joined = (identity, {**slice_, **page_context(page, slice_, board, history=interval == "1d")})
                self._joined[(*scope, page)] = joined
            return joined[1]
