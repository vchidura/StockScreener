"""Nov 28 2026 (fix session, item P1-3): the Dashboard's batch reads as set-based reads in one transaction.

`/api/stocks/quotes` and `/api/stocks/session-bars` (Nov 24, serving S3) answer every member's quote / one-day 5m chart.
They read member after member through `RealtimeTickerWorkspaceRepository.read`: two transactions per member on a warm
snapshot cache (the identity check, then the stored quote or the chart's head read - the chart cache holds 128 charts,
fewer than the 147 members, so every batch read loads them all again), about six more statements per member on a
cold one, and inside every identity check the source-manifest identity validates the cohort's history scope chain
again (21 statements). Nov 27 at 147 names: 291 / 295 transactions and 22-30 s per response-cache miss (live);
11.9 / 41.9 s warm and 86 / 157 s cold on the idle copy, growing with the universe.

REALTIME_V2_API_BATCH_SET_READS (API role; read at every batch request):
- unset / blank / OFF: today's per-member reads, unchanged.
- RECORD: today's answer is served; the set-based read then runs as well and one `API_BATCH_SET_READS_RECORD` line
  says whether its values and failures are the same, byte for byte, with both timings and the members that differ.
- ON: the set-based read answers.
Anything else raises (the batch request answers 503).

The set-based read (`read_members`) holds one transaction (one read slot) for the whole cohort:
- the release pointer once, each member's entry from it (an older release only for a retained member the current
  one lacks, through `_latest_release_entries` as before);
- one identity statement for all members (`_snapshot_identity_statement(many=True)`), then each member's checks in
  `_snapshot_identity`'s order with its messages and exception types;
- the source-manifest identity once per distinct input (the members of one window share it), also for the cold
  payload loads (`_manifest_identity`);
- one statement each for the security revisions at the members' reference cutoffs, at the read cutoff (retained
  reads) and for the corporate-action drift (`corporate_action_drift_member_sql`, the single form per row);
- each payload from the snapshot cache, a cold one loaded by `_load_snapshot` on the same transaction;
- quotes: one LATERAL statement holding `_store_quote`'s statement per member; charts: one head read
  (`load_bar_heads_cursor`) per CHART_HEAD_CHUNK_MEMBERS members whose chart is not cached, composed per member as
  `_load_chart` does.
Each member's value and failure (exception type name) equals its per-ticker read at the same instant, and `values` /
`unavailable` keep the catalog's order. By design all members are read from one database snapshot instead of one per
member, and a statement that fails fails every member it was for (as their own statements would have). Covered:
`quote` and `chart` with read_mode current / retained and an explicit cohort; anything else returns None and the
caller reads per member.
"""
from __future__ import annotations

import json
import logging
import os
from contextlib import contextmanager
from datetime import datetime
from uuid import UUID

import exchange_calendars

from .corporate_action_drift import corporate_action_drift_member_sql
from .equity_bar_repository import load_bar_heads_cursor
from .portal_compatibility_repository import _TICKER_PATTERN, _utc, action_evidence_until
from .reference_continuity import source_manifest_identity_cursor
from .ticker_chart_gaps import label_chart_gaps
from .ticker_projection import TICKER_WORKSPACE_VERSION
from .ticker_reconstruction import publication_source_cutoff
from .ticker_references import chart_group_ranges

BATCH_SET_READS_SWITCH = "REALTIME_V2_API_BATCH_SET_READS"
# Members per chart head read: one statement for 147 cold 5m heads took 20 s on the idle-but-contended copy, and every
# API statement has a 30 s limit; chunks keep each statement well inside it (a failing chunk fails only its members).
CHART_HEAD_CHUNK_MEMBERS = 50
_REPOSITORY_LOGGER = "realtime.ticker_repository"  # the per-ticker read's own messages keep its logger

_REVISIONS_SQL = (
    "SELECT member.position, revision.revision_id, revision.payload_sha256 "
    "FROM unnest(%s::uuid[], %s::text[], %s::timestamptz[]) WITH ORDINALITY "
    "AS member(security_id, ticker, cutoff, position) "
    "JOIN ref.security_revisions AS revision ON revision.security_id=member.security_id "
    "AND revision.ticker=member.ticker AND revision.effective_from<=member.cutoff "
    "AND (revision.effective_to IS NULL OR revision.effective_to>member.cutoff) AND revision.observed_at<=member.cutoff "
    "ORDER BY member.position, revision.effective_from DESC, revision.observed_at DESC, revision.revision_id"
)
_DRIFT_SQL = (
    "SELECT member.position, (" + corporate_action_drift_member_sql("member.security_id", "member.since", "member.until")
    + ") AS action_drift FROM unnest(%s::uuid[], %s::timestamptz[], %s::timestamptz[]) WITH ORDINALITY "
    "AS member(security_id, since, until, position)"
)


def batch_set_reads_mode(environ=None) -> str:
    raw = (os.environ if environ is None else environ).get(BATCH_SET_READS_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "RECORD", "ON"):
        raise ValueError(f"{BATCH_SET_READS_SWITCH} must be OFF, RECORD or ON, not {raw!r}")
    return value


def _store_quote_lateral_sql(by_instrument: bool) -> str:
    """`_store_quote`'s statement for every member of `unnest(tickers)`; its parameters after the ticker array are
    the single statement's without the ticker(s)."""
    from .ticker_repository import STORE_QUOTE_BY_INSTRUMENT_SQL, STORE_QUOTE_SQL

    inner = STORE_QUOTE_BY_INSTRUMENT_SQL if by_instrument else STORE_QUOTE_SQL
    replacements = (("s.ticker=%s", "s.ticker=member.member_ticker"), ("AND ticker=%s", "AND ticker=member.member_ticker")) \
        if by_instrument else (("WHERE ticker=%s", "WHERE ticker=member.member_ticker"),)
    for old, new in replacements:
        if inner.count(old) != 1:
            raise AssertionError("stored quote statement changed")
        inner = inner.replace(old, new)
    return ("SELECT member.position, store.close_price, store.bar_end FROM unnest(%s::text[]) WITH ORDINALITY "
            "AS member(member_ticker, position) CROSS JOIN LATERAL (" + inner + ") AS store")


@contextmanager
def _savepoint(cursor):
    cursor.execute("SAVEPOINT ticker_batch")
    try:
        yield
    except BaseException:
        cursor.execute("ROLLBACK TO SAVEPOINT ticker_batch")
        cursor.execute("RELEASE SAVEPOINT ticker_batch")
        raise
    cursor.execute("RELEASE SAVEPOINT ticker_batch")


def _field(mapping, name):
    present = name in mapping
    value = mapping.get(name)
    return [present, type(value).__name__, value]


class _ManifestIdentity:
    """`source_manifest_identity_cursor` once per distinct input of one batch (its answer or its exception). Only
    the four manifest fields the function reads enter the key, with their presence and type."""

    def __init__(self):
        self._answers = {}

    def __call__(self, cursor, manifest, *, manifest_id, cohort_manifest_sha256, history_binding_sha256, cutoff):
        key = json.dumps([
            [_field(manifest, name) for name in ("cohort_id", "history_scope_chain", "identity_continuity_sha256",
                                                 "known_by")],
            str(manifest_id), cohort_manifest_sha256, history_binding_sha256, cutoff.isoformat(),
        ], sort_keys=True, default=str)
        answer = self._answers.get(key)
        if answer is None:
            try:
                with _savepoint(cursor):
                    answer = (True, source_manifest_identity_cursor(
                        cursor, manifest, manifest_id=manifest_id, cohort_manifest_sha256=cohort_manifest_sha256,
                        history_binding_sha256=history_binding_sha256, cutoff=cutoff,
                    ))
            except Exception as error:  # noqa: BLE001 - every member with this input fails the same way
                answer = (False, error)
            self._answers[key] = answer
        if not answer[0]:
            raise answer[1]
        return answer[1]


class _Batch:
    def __init__(self, repository, cursor, tickers, *, cutoff, cohort_id, read_mode):
        self.repository, self.cursor, self.cutoff, self.read_mode = repository, cursor, cutoff, read_mode
        self.cohort_id = cohort_id
        self.values, self.failed, self.pending = {}, {}, {}
        for ticker in tickers:
            symbol = ticker.strip().upper()
            if not _TICKER_PATTERN.fullmatch(symbol):
                self.failed[ticker] = "ValueError"  # `_snapshot`: "Invalid ticker workspace symbol"
            else:
                self.pending[ticker] = {"symbol": symbol}

    def fail(self, ticker, error):
        self.failed[ticker] = type(error).__name__
        self.pending.pop(ticker, None)

    def each(self, step):
        """`step(ticker, member)` for every pending member; an exception fails that member only."""
        for ticker, member in list(self.pending.items()):
            try:
                step(ticker, member)
            except Exception as error:  # noqa: BLE001 - one member never fails the others
                self.fail(ticker, error)

    def rows(self, statement, parameters, tickers):
        """One statement of the set; rows by position (1-based, the members' order). A failing statement fails
        every member it was for, and the transaction stays usable."""
        try:
            with _savepoint(self.cursor):
                self.cursor.execute(statement, parameters)
                fetched = self.cursor.fetchall()
        except Exception as error:  # noqa: BLE001
            for ticker in tickers:
                self.fail(ticker, error)
            return None
        grouped = {}
        for row in fetched:
            grouped.setdefault(int(row["position"]), []).append(row)
        return grouped

    # ---- `_snapshot_identity` for every member

    def identities(self):
        from .ticker_repository import TickerPublicationUnavailable, _snapshot_identity_statement

        repository, cursor, cutoff, cohort_id = self.repository, self.cursor, self.cutoff, self.cohort_id
        try:
            with _savepoint(cursor):
                release = repository._release(cursor, cohort_id)
        except Exception as error:  # noqa: BLE001 - each member's own read would meet the same error
            for ticker in list(self.pending):
                self.fail(ticker, error)
            return

        def entry(ticker, member):
            found = release.entry(TICKER_WORKSPACE_VERSION, member["symbol"]) if release is not None else None
            if found is None and self.read_mode == "retained":
                with _savepoint(cursor):
                    entries = repository._latest_release_entries(
                        cursor, cohort_id, (TICKER_WORKSPACE_VERSION,), member["symbol"], cutoff)
                found = entries[0] if entries else None
            if found is None:
                raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
            member["selected"] = str(found["snapshot_id"])

        self.each(entry)
        if not self.pending:
            return
        parameters = (str(cohort_id), TICKER_WORKSPACE_VERSION, sorted({m["symbol"] for m in self.pending.values()}),
                      cutoff, cutoff, cutoff, cutoff)
        if self.read_mode == "current":
            parameters += (cutoff,)
        parameters += (sorted({m["selected"] for m in self.pending.values()}),)
        try:
            with _savepoint(cursor):
                cursor.execute(_snapshot_identity_statement(self.read_mode, many=True), parameters)
                fetched = cursor.fetchall()
        except Exception as error:  # noqa: BLE001
            for ticker in list(self.pending):
                self.fail(ticker, error)
            return
        by_snapshot = {}
        for row in fetched:
            by_snapshot.setdefault(str(row["snapshot_id"]), row)
        self.each(lambda ticker, member: self._identity_checks(member, by_snapshot.get(member["selected"])))
        self._references()

    def _identity_checks(self, member, row):
        from .ticker_repository import TickerPublicationUnavailable

        symbol, cohort_id = member["symbol"], self.cohort_id
        if row is None or row["batch_snapshot_key"] != symbol:
            raise TickerPublicationUnavailable("Ticker Workspace has no stored publication for this cohort")
        if str(row["snapshot_id"]) != member["selected"]:
            raise ValueError("Ticker publication does not match the requested snapshot")
        reference = row["reference"]
        source_cutoff = publication_source_cutoff(row["generated_at"], row.get("reconstruction"),
            session_date=row.get("session_date"), market_time=row.get("market_time"))
        continuity_manifest = {
            "cohort_id": str(cohort_id),
            "identity_continuity_sha256": row.get("manifest_identity_continuity_sha256"),
            "known_by": row.get("manifest_known_by"),
            "history_scope_chain": row.get("manifest_history_scope_chain") or (),
        }
        expected_source_manifest_sha256, continuity_rows = self.repository._manifest_identity(
            self.cursor, continuity_manifest, manifest_id=row.get("cohort_manifest_id"),
            cohort_manifest_sha256=row["cohort_manifest_sha256"],
            history_binding_sha256=row["history_binding_sha256"], cutoff=source_cutoff,
        )
        if (
            row["manifest_version"] != TICKER_WORKSPACE_VERSION
            or reference["ticker"] != symbol
            or row["manifest_cohort_sha256"] != expected_source_manifest_sha256
            or row["manifest_history_binding_sha256"] != row["history_binding_sha256"]
            or str(row["manifest_cohort_id"]) != str(cohort_id)
            or row["manifest_provider_tier"] != row["provider_tier"]
            or row["manifest_source_generation"] != row["source_generation"]
        ):
            raise ValueError("Ticker stored publication identity drift")
        member.update(row=row, reference=reference, source_cutoff=source_cutoff, continuity_rows=continuity_rows,
                      reference_cutoff=source_cutoff if self.read_mode == "retained" else self.cutoff)

    def _revision_rows(self, members, cutoff_of):
        """Security revision rows per member (by ticker), as `_snapshot_identity`'s revision statement gives them."""
        order = list(members)
        arrays = ([], [], [])
        for ticker in order:
            member = self.pending[ticker]
            arrays[0].append(str(UUID(str(member["reference"]["security_id"]))))
            arrays[1].append(member["symbol"])
            arrays[2].append(cutoff_of(member))
        grouped = self.rows(_REVISIONS_SQL, arrays, order)
        if grouped is None:
            return None
        return {ticker: grouped.get(position, []) for position, ticker in enumerate(order, start=1)}

    def _references(self):
        from .ticker_repository import (
            TickerPublicationUnavailable, _reference_matches, _retained_read_state,
        )

        def security(ticker, member):
            str(UUID(str(member["reference"]["security_id"])))  # the set statements take it as a uuid

        self.each(security)
        own = [ticker for ticker, member in self.pending.items() if member["continuity_rows"] is None]
        loaded = self._revision_rows(own, lambda member: member["reference_cutoff"]) if own else {}
        if loaded is None:
            loaded = {}

        def check(ticker, member):
            if member["continuity_rows"] is None:
                references = loaded[ticker]
            else:
                references = tuple(row for row in member["continuity_rows"] if row["ticker"] == member["symbol"])
            if not _reference_matches(member["reference"], references):
                raise TickerPublicationUnavailable("Ticker reference identity changed; republish required")

        self.each(check)
        if self.read_mode == "retained" and self.pending:
            current = self._revision_rows(list(self.pending), lambda member: self.cutoff)
            if current is None:
                return
            for ticker, member in self.pending.items():
                member["reference_current"] = _reference_matches(member["reference"], current[ticker])

        def until(ticker, member):
            member["until"] = action_evidence_until(member["source_cutoff"], self.cutoff, self.read_mode)

        self.each(until)
        if not self.pending:
            return
        order = list(self.pending)
        grouped = self.rows(_DRIFT_SQL, (
            [str(UUID(str(self.pending[ticker]["reference"]["security_id"]))) for ticker in order],
            [self.pending[ticker]["source_cutoff"] for ticker in order],
            [self.pending[ticker]["until"] for ticker in order],
        ), order)
        if grouped is None:
            return

        positions = {ticker: position for position, ticker in enumerate(order, start=1)}

        def drift(ticker, member):
            action_drift = grouped[positions[ticker]][0]["action_drift"]
            if action_drift and self.read_mode != "retained":
                raise TickerPublicationUnavailable("Ticker action evidence changed; republish required")
            row = member["row"]
            member["identity"] = (str(row["snapshot_id"]), row["source_manifest_sha256"], row["payload_sha256"])
            member["read_state"] = (
                _retained_read_state(member["reference_current"], action_drift) if self.read_mode == "retained" else None
            )

        self.each(drift)

    # ---- `_snapshot`: the payload from the cache, or loaded on this transaction

    def payloads(self):
        repository, cohort = self.repository, UUID(str(self.cohort_id))

        def payload(ticker, member):
            identity = member["identity"]
            cache_key = (str(cohort), member["symbol"], identity[0])
            cached = repository._snapshot_cache.get(cache_key)
            if cached is None or cached[0] != identity:
                with repository._load_lock(cache_key[:2]):
                    cached = repository._snapshot_cache.get(cache_key)
                    if cached is None or cached[0] != identity:
                        with _savepoint(self.cursor):
                            loaded = repository._load_snapshot(
                                member["symbol"], self.cutoff, cohort, UUID(identity[0]), self.read_mode)
                        cached = (identity, loaded)
                        repository._snapshot_cache.put(cache_key, cached)
            member["payload"] = cached[1]
            member["provider_tier"] = cached[1]["_chart_source"]["provider_tier"]

        self.each(payload)

    # ---- the contracts

    def quotes(self):
        from .ticker_repository import _read_availability, _running_session, _store_quote_value

        logger = logging.getLogger(_REPOSITORY_LOGGER)
        running = _running_session(exchange_calendars.get_calendar("XNYS"), self.cutoff)
        wanted = []

        def available(ticker, member):
            quote = member["payload"]["quote"]
            _read_availability(quote["as_of"], self.cutoff, "5m" if quote["source"] == "5m" else "1d",
                               member["read_state"], member["provider_tier"])
            member["stored"] = None
            try:
                member["store_ticker"] = member["payload"]["ticker"]  # `_store_quote`'s argument
                if running is not None and not str(quote["trade_date"]) >= running:
                    wanted.append(ticker)
            except Exception:  # noqa: BLE001 - as `read`: degrade to the publication's own quote
                logger.warning("Equity store quote unavailable for %s", member["payload"]["ticker"])

        self.each(available)
        if wanted:
            by_instrument = self.repository._quote_by_instrument
            parameters = ([self.pending[ticker]["store_ticker"] for ticker in wanted], running, self.cutoff,
                          self.cutoff) + ((running,) if by_instrument else ())
            try:
                with _savepoint(self.cursor):
                    self.cursor.execute(_store_quote_lateral_sql(by_instrument), parameters)
                    stored = {int(row["position"]): row for row in self.cursor.fetchall()}
            except Exception:  # noqa: BLE001 - every member degrades, as each one's own failing read would
                stored = None
            for position, ticker in enumerate(wanted, start=1):
                member = self.pending[ticker]
                try:
                    if stored is None:
                        raise RuntimeError("stored quote statement failed")
                    row = stored.get(position)
                    member["stored"] = None if row is None else _store_quote_value(member["payload"]["quote"], row,
                                                                                  running)
                except Exception:  # noqa: BLE001
                    logger.warning("Equity store quote unavailable for %s", member["payload"]["ticker"])
                    member["stored"] = None
        for ticker, member in self.pending.items():
            self.values[ticker] = member["stored"] if member["stored"] is not None else member["payload"]["quote"]

    def charts(self, interval, period):
        from .ticker_repository import TickerPublicationUnavailable, _chart_period, _read_availability

        repository = self.repository
        loads = {}

        def plan(ticker, member):
            payload = member["payload"]
            by_reference = "chart_refs" in payload
            values = payload["chart_refs"] if by_reference else payload["charts"]
            gap_group = None
            if interval not in values:
                gap_group = repository._gap_fallback(payload, interval) if by_reference else None
                if gap_group is None:
                    raise TickerPublicationUnavailable(
                        payload["missing_producers"].get(f"chart:{interval}", "RETAINED_INTERVAL_UNAVAILABLE"))
            source = payload["_chart_source"]
            _read_availability(
                payload["chart_market_times"][interval] if gap_group is None
                else source["bar_lineage"]["groups"][gap_group]["last_bar_end"],
                self.cutoff, interval, member["read_state"], member["provider_tier"],
            )
            if not by_reference:
                member["points"] = values[interval]
                return
            key = (source["cohort_id"], source["ticker"], source["snapshot_id"],
                   interval if gap_group is None else interval + ":gap")
            member["chart_key"] = key
            points = repository._chart_cache.get(key)
            if points is not None:
                member["points"] = points
                return
            if gap_group is None:
                group_key, market_times = payload["chart_refs"][interval], payload["chart_market_times"]
            else:
                head = source["bar_lineage"]["groups"][gap_group]
                group_key, market_times = gap_group, {interval: head["last_bar_end"]}
            # `_load_chart`'s arguments in its order (instrument, security, ranges), and the head read's int().
            instrument = source["instrument_id"]
            security = str(UUID(source["security_id"]))
            ranges = chart_group_ranges(dict(bar_lineage=source["bar_lineage"]), {interval: group_key})
            int(instrument)
            loads[ticker] = (source, group_key, market_times, ranges, security, gap_group is not None)

        self.each(plan)
        owners = {}
        for ticker, (_source, _group, _times, ranges, security, _gap) in loads.items():
            if ticker in self.pending:
                for group in ranges:
                    owners.setdefault((security, group), []).append(ticker)
        shared = {ticker for tickers in owners.values() if len(tickers) > 1 for ticker in tickers}
        together = [ticker for ticker in loads if ticker in self.pending and ticker not in shared]
        loaded = {}
        for start in range(0, len(together), CHART_HEAD_CHUNK_MEMBERS):
            chunk = together[start:start + CHART_HEAD_CHUNK_MEMBERS]
            targets = tuple(
                (loads[ticker][0]["instrument_id"], loads[ticker][4], "", group, first, last)
                for ticker in chunk for group, (first, last) in loads[ticker][3].items()
            )
            try:
                with _savepoint(self.cursor):
                    loaded.update(load_bar_heads_cursor(self.cursor, targets=targets))
            except Exception as error:  # noqa: BLE001 - each member's own head read would meet the same error
                for ticker in chunk:
                    self.fail(ticker, error)

        def compose(ticker, member):
            if ticker not in loads:
                return
            source, group_key, market_times, ranges, security, gap = loads[ticker]
            key = member["chart_key"]
            with repository._load_lock(key[:2] + key[3:]):
                points = repository._chart_cache.get(key)
                if points is None:
                    if ticker in shared:  # two members on one security's head: read on its own, as before
                        with _savepoint(self.cursor):
                            points = repository._load_chart(source, group_key, market_times, interval)
                    else:
                        points = repository._compose_chart(
                            source, group_key, market_times, interval,
                            {group: loaded[(security, group)] for group in ranges})
                    if gap:
                        points = label_chart_gaps(points, interval)
                    repository._chart_cache.put(key, points)
            member["points"] = points

        self.each(compose)

        def periodic(ticker, member):
            self.values[ticker] = _chart_period(member["points"], period, self.cutoff)

        self.each(periodic)


def read_members(repository, tickers, contract, *, available_by, cohort_id, read_mode, interval="1d", period="1y",
                 **other):
    """(values, failed) for `tickers` as `[repository.read(ticker, contract, ...) for ticker in tickers]` gives them,
    or None for a read this module does not cover."""
    if (other or contract not in ("quote", "chart") or read_mode not in ("current", "retained") or cohort_id is None
            or getattr(repository, "_batch", None) is None):
        return None
    cutoff = _utc(available_by, "available_by")
    context = repository._batch
    with repository._cursor() as cursor:
        repository._begin(cursor)
        batch = _Batch(repository, cursor, tickers, cutoff=cutoff, cohort_id=cohort_id, read_mode=read_mode)
        context.cursor, context.manifest_identity = cursor, _ManifestIdentity()
        try:
            if batch.pending:
                batch.identities()
            if batch.pending:
                batch.payloads()
            if batch.pending:
                batch.quotes() if contract == "quote" else batch.charts(interval, period)
        finally:
            context.cursor, context.manifest_identity = None, None
    values, failed = {}, {}
    for ticker in tickers:  # the catalog's order, as the per-member reads fill them
        if ticker in batch.values and ticker not in values:
            values[ticker] = batch.values[ticker]
        elif ticker in batch.failed and ticker not in failed:
            failed[ticker] = batch.failed[ticker]
    return values, failed


def record_line(contract, read_mode, tickers, today, set_based, today_seconds, set_seconds) -> str:
    """The RECORD line: whether the set-based answer equals today's, byte for byte, and where it differs."""
    same = json.dumps(list(today), default=str) == json.dumps(list(set_based), default=str)
    members = list(dict.fromkeys(tickers))
    differing = [ticker for ticker in members
                 if (today[0].get(ticker), today[1].get(ticker)) != (set_based[0].get(ticker), set_based[1].get(ticker))]
    return "API_BATCH_SET_READS_RECORD " + json.dumps(dict(
        contract=contract, read_mode=read_mode, members=len(members), equal=same, differing=len(differing),
        differing_members=differing[:20], today_ms=round(today_seconds * 1000, 1),
        set_ms=round(set_seconds * 1000, 1), at=datetime.now().astimezone().isoformat(),
    ), separators=(",", ":"))
