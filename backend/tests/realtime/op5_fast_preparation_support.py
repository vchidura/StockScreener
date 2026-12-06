"""G106 OP5 test support: an in-memory stand-in for the preparation tables and a scripted provider.

The lifecycle's own completion, failure, budget-wait, refresh and reservation code runs unchanged against `Store`;
only the claim statement, the expiry / stale-ledger statements and the two ledger writers are replaced by in-memory
equivalents (`install`). Nothing here imports the OP5 code, so the same module drives the base tree: the digests the
tests pin for the switch OFF were produced by running `off_digests()` against the untouched tree (ea66c43)."""
from __future__ import annotations

from contextlib import contextmanager
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import threading
import time
from uuid import NAMESPACE_URL, UUID, uuid5

from realtime.acquisition_ledger import ProviderRequestLane
from realtime.provider_budget import (
    MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
    MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
    ProviderBudgetExceeded,
    ProviderBudgetScope,
)


UTC = timezone.utc
# Nov 19 2026 14:31:30 UTC: the capture floor (open + 90 s) has passed, so retry schedules are plain backoffs.
START = datetime(2026, 11, 19, 14, 31, 30, tzinfo=UTC)
REVISION_ID = UUID("11111111-1111-1111-1111-111111111111")
OWNER_ID = UUID("33333333-3333-3333-3333-333333333333")
COHORT_ID = UUID("44444444-4444-4444-4444-444444444444")
STAGES = (
    ("CATALOG_QUOTE", 10),
    ("REFERENCE_OI", 20),
    ("HISTORY", 30),
    ("CAPACITY_SHARDS", 40),
    ("SESSION_ACTIVATION", 50),
)
TICKERS = ("AAPL", "AMD", "IWM", "MSTR", "QQQ", "SPY")
REQUEST_SLOTS = 3


def _intent(ticker: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"op5-test-intent:{ticker}")


def _sha(document) -> str:
    return hashlib.sha256(
        json.dumps(document, sort_keys=True, default=str, separators=(",", ":")).encode()
    ).hexdigest()


def _plain(value):
    return getattr(value, "adapted", value)


class Store:
    """The preparation work, evidence, ledger and session rows of one revision."""

    def __init__(self, tickers=TICKERS, *, request_ceiling=None):
        self.tickers = tuple(tickers)
        self.request_ceiling = request_ceiling
        self.completion_order = []
        work = {}
        for ticker in self.tickers:
            for stage, order in STAGES:
                if stage == "SESSION_ACTIVATION" and ticker != self.tickers[0]:
                    continue
                work[f"{ticker}:{stage}"] = {
                    "ticker": ticker, "stage": stage, "stage_order": order,
                    "intent_id": str(_intent(ticker)), "status": "PENDING",
                    "attempts": 0, "lease_epoch": 0, "lease_owner": None,
                    "lease_until": None, "next_retry_at": START - timedelta(hours=1),
                    "watermark": {}, "evidence": {}, "provider_request_count": 0,
                    "response_bytes": 0, "failure_streak": 0, "completed_at": None,
                    "retry_reason": None, "terminal_reason": None,
                }
        self.state = {
            "work": work, "evidence": {}, "evidence_history": {}, "ledger": {},
            "refresh_requests": [],
            "session": {
                "status": "PREPARING", "current_stage": "CATALOG_QUOTE",
                "activated_session_binding_id": None, "last_error": None,
                "next_retry_at": None,
            },
        }
        self.provider = _Provider(self)

    @property
    def work(self):
        return self.state["work"]

    def row(self, intent_id, stage):
        for row in self.work.values():
            if row["intent_id"] == str(intent_id) and row["stage"] == stage:
                return row
        raise KeyError((intent_id, stage))

    def digest(self) -> str:
        return _sha(self.state)

    def summary(self):
        return {
            key: (row["status"], row["attempts"], row["retry_reason"], row["provider_request_count"])
            for key, row in sorted(self.work.items())
        }


class _Unit:
    def __init__(self, cursor):
        self.cursor = cursor


class _Provider:
    def __init__(self, store):
        self.store = store
        self.transactions = 0
        self._lock = threading.RLock()

    @contextmanager
    def transaction(self, *_args, **_kwargs):
        # A failed unit of work leaves no rows behind, as the database's rollback does.
        with self._lock:
            self.transactions += 1
            snapshot = copy.deepcopy(self.store.state)
            order = list(self.store.completion_order)
            try:
                yield _Unit(_Cursor(self.store))
            except BaseException:
                self.store.state = snapshot
                self.store.completion_order = order
                raise


class _Cursor:
    def __init__(self, store):
        self.store = store
        self.rowcount = 0
        self._result = None

    def execute(self, sql, params=()):
        store = self.store
        state = store.state
        self._result = None
        self.rowcount = 0
        if sql.startswith("SELECT count(*) FROM rt.provider_request_ledger"):
            scope_sha256, request_sha256s = params
            self._result = (sum(
                1 for row in state["ledger"].values()
                if row["budget_scope_sha256"] == scope_sha256
                and row["request_sha256"] in request_sha256s
                and row["failure_code"] != "RESERVATION_NOT_USED"
            ),)
        elif sql.startswith("INSERT INTO rt.advanced_options_preparation_evidence ("):
            state["evidence"].setdefault(
                f"{params[1]}:{params[2]}", [_plain(value) for value in params]
            )
        elif sql.startswith("INSERT INTO rt.advanced_options_preparation_evidence_history ("):
            state["evidence_history"].setdefault(
                f"{params[1]}:{params[2]}:{params[3]}", [_plain(value) for value in params]
            )
        elif sql.startswith("SELECT evidence_sha256 FROM"):
            stored = state["evidence_history"].get(f"{params[1]}:{params[2]}:{params[3]}")
            self._result = None if stored is None else (stored[9],)
        elif sql.startswith("UPDATE rt.advanced_options_preparation_work SET status='COMPLETE'"):
            (watermark, evidence, requests, response_bytes, _retry, completed,
             _revision, intent_id, stage, owner, epoch, checked) = params
            row = store.row(intent_id, stage)
            if (row["status"] == "RUNNING" and row["lease_owner"] == owner
                    and row["lease_epoch"] == epoch and row["lease_until"] > checked):
                row.update(
                    status="COMPLETE", watermark=_plain(watermark), evidence=_plain(evidence),
                    provider_request_count=row["provider_request_count"] + requests,
                    response_bytes=row["response_bytes"] + response_bytes,
                    lease_owner=None, lease_until=None, failure_streak=0,
                    next_retry_at=completed, completed_at=completed, retry_reason=None,
                    terminal_reason=None,
                )
                store.completion_order.append(f"{row['ticker']}:{stage}")
                self.rowcount = 1
        elif sql.startswith("UPDATE rt.advanced_options_preparation_sessions SET status='ACTIVE'"):
            state["session"].update(
                status="ACTIVE", current_stage="COMPLETE",
                activated_session_binding_id=params[0], last_error=None,
            )
            self.rowcount = 1
        elif sql.startswith("UPDATE rt.advanced_options_preparation_work SET status=%s,failure_streak"):
            # r209: the evidence parameter is present only when the iso2 open set-aside tracks own failures (ON);
            # otherwise the statement is r208's.
            tracked = "evidence=%s," in sql
            if tracked:
                (status, evidence, retry_at, terminal, retry_reason, requests, response_bytes, completed,
                 _revision, intent_id, stage, owner, epoch) = params
            else:
                (status, retry_at, terminal, retry_reason, requests, response_bytes, completed,
                 _revision, intent_id, stage, owner, epoch) = params
            row = store.row(intent_id, stage)
            if (row["status"] == "RUNNING" and row["lease_owner"] == owner
                    and row["lease_epoch"] == epoch):
                if tracked:
                    row["evidence"] = _plain(evidence)
                row.update(
                    status=status, failure_streak=row["failure_streak"] + 1,
                    next_retry_at=retry_at, lease_owner=None, lease_until=None,
                    terminal_reason=terminal, retry_reason=retry_reason,
                    provider_request_count=row["provider_request_count"] + requests,
                    response_bytes=row["response_bytes"] + response_bytes,
                    completed_at=completed,
                )
                self.rowcount = 1
        elif sql.startswith("UPDATE rt.advanced_options_preparation_work SET status='RETRY',failure_streak"):
            retry_at, reason, _revision, intent_id, stage, owner, epoch = params
            row = store.row(intent_id, stage)
            if (row["status"] == "RUNNING" and row["lease_owner"] == owner
                    and row["lease_epoch"] == epoch):
                row.update(
                    status="RETRY", failure_streak=row["failure_streak"] + 1,
                    next_retry_at=retry_at, lease_owner=None, lease_until=None,
                    terminal_reason=None, completed_at=None, retry_reason=reason,
                )
                self.rowcount = 1
        elif sql.startswith("UPDATE rt.advanced_options_preparation_sessions SET status='DEGRADED',current_stage"):
            state["session"].update(
                status="DEGRADED", current_stage=params[0], next_retry_at=params[1],
                last_error=params[3],
            )
            self.rowcount = 1
        elif sql.startswith("SELECT activated_session_binding_id FROM"):
            self._result = (state["session"]["activated_session_binding_id"],)
        elif sql.startswith("SELECT count(*) FROM rt.advanced_options_preparation_work"):
            self._result = (sum(
                1 for row in state["work"].values()
                if row["stage"] == "CAPACITY_SHARDS" and row["status"] == "COMPLETE"
            ),)
        elif sql.startswith("SELECT 1 FROM rt.advanced_options_preparation_work"):
            _revision, intent_id, stage, owner, epoch = params
            row = store.row(intent_id, stage)
            self._result = (
                (1,) if row["status"] == "RUNNING" and row["lease_owner"] == owner
                and row["lease_epoch"] == epoch else None
            )
        elif sql.startswith("INSERT INTO rt.advanced_options_preparation_refresh_requests"):
            state["refresh_requests"].append([_plain(value) for value in params])
        elif sql.startswith("UPDATE rt.advanced_options_preparation_work SET status='RETRY',watermark"):
            retry_at, reason, _revision, underlyings = params
            for row in state["work"].values():
                if (row["ticker"] in underlyings and row["stage"] in ("CATALOG_QUOTE", "REFERENCE_OI")
                        or row["stage"] == "CAPACITY_SHARDS"):
                    row.update(
                        status="RETRY", watermark={}, evidence={}, next_retry_at=retry_at,
                        lease_owner=None, lease_until=None, completed_at=None,
                        terminal_reason=None, retry_reason=reason,
                    )
        elif sql.startswith("UPDATE rt.advanced_options_preparation_sessions SET status='PREPARING'"):
            state["session"].update(
                status="PREPARING", current_stage="CATALOG_QUOTE", next_retry_at=params[0],
                last_error=params[2],
            )
            self.rowcount = 1
        else:
            raise AssertionError(f"unexpected statement: {sql[:90]}")

    def fetchone(self):
        return self._result

    def fetchall(self):
        return ()


def install(monkeypatch, lifecycle):
    """Replace the statements the in-memory store does not parse. `lifecycle` is the lifecycle module under test."""

    def claim(cursor, *, owner_id, checked_at, lease_seconds, stage=None, revision_id=None):
        store = cursor.store
        work = store.work

        def claimable(row):
            if row["next_retry_at"] > checked_at:
                return False
            if not (row["status"] in ("PENDING", "RETRY")
                    or row["status"] == "RUNNING" and row["lease_until"] <= checked_at):
                return False
            if stage is not None and row["stage"] != stage:
                return False
            for prior in work.values():
                if prior["stage_order"] >= row["stage_order"] or prior["status"] == "COMPLETE":
                    continue
                if row["stage"] == "SESSION_ACTIVATION" or prior["intent_id"] == row["intent_id"]:
                    return False
            return True

        candidates = sorted(
            (row for row in work.values() if claimable(row)),
            key=lambda row: (row["stage_order"], row["ticker"]),
        )
        if not candidates:
            return None
        row = candidates[0]
        row.update(
            status="RUNNING", attempts=row["attempts"] + 1, lease_owner=str(owner_id),
            lease_epoch=row["lease_epoch"] + 1,
            lease_until=checked_at + timedelta(seconds=lease_seconds),
            next_retry_at=checked_at, retry_reason=None, terminal_reason=None,
        )
        return lifecycle.AdvancedOptionsPreparationClaim(
            revision_id=REVISION_ID, intent_id=UUID(row["intent_id"]),
            session_date=START.date(), ticker=row["ticker"], stage=row["stage"],
            stage_order=row["stage_order"], attempt=row["attempts"], owner_id=owner_id,
            owner_epoch=row["lease_epoch"], lease_until=row["lease_until"],
            watermark=dict(row["watermark"]), prior_evidence=dict(row["evidence"]),
            option_underlyings=store.tickers, desired_snapshot_sha256="a" * 64,
            desired_cohort_id=COHORT_ID, source_equity_cohort_id=COHORT_ID,
        )

    def reserve(cursor, scope, reservation, *, reserved_response_bytes, account_wide):
        store = cursor.store
        ledger = store.state["ledger"]
        if store.request_ceiling is not None and len(ledger) + 1 > store.request_ceiling:
            raise ProviderBudgetExceeded("provider scope request ceiling is exhausted")
        ledger[str(reservation.request_id)] = {
            "budget_scope_sha256": scope.sha256, "request_sha256": reservation.request_sha256,
            "lane": reservation.lane.value, "endpoint_class": reservation.endpoint_class,
            "attempt": reservation.attempt, "reserved_at": reservation.reserved_at,
            "reserved_response_bytes": reserved_response_bytes, "state": "RESERVED",
            "outcome": None, "failure_code": None, "http_status": None,
            "response_bytes": None, "row_count": None, "pages_fetched": None,
            "completed_at": None, "sequence": len(ledger) + 1,
        }

    def finish(cursor, request_id, completion):
        row = cursor.store.state["ledger"][str(request_id)]
        assert row["state"] == "RESERVED", row
        row.update(
            state=completion.state.value,
            outcome=None if completion.outcome is None else completion.outcome.value,
            failure_code=completion.failure_code, http_status=completion.http_status,
            response_bytes=completion.response_bytes, row_count=completion.row_count,
            pages_fetched=completion.pages_fetched, completed_at=completion.completed_at,
        )

    monkeypatch.setattr(lifecycle, "claim_advanced_options_preparation_cursor", claim)
    monkeypatch.setattr(
        lifecycle, "expire_obsolete_advanced_options_preparation_cursor",
        lambda cursor, **_kwargs: (),
    )
    monkeypatch.setattr(
        lifecycle, "mark_stale_provider_requests_ambiguous_cursor",
        lambda cursor, **_kwargs: 0,
    )
    monkeypatch.setattr(lifecycle, "reserve_coordinated_provider_request_cursor", reserve)
    monkeypatch.setattr(lifecycle, "finish_provider_request_cursor", finish)


class ScriptedExecutor:
    """A provider with scripted responses per underlying, shaped like the automatic executor: the catalog read is
    the only provider work, every later stage derives from the stored evidence of the stages before it.

    `script[ticker]`: `pages` (requests of one capture), `fail_attempts` (attempt -> reason of a provider failure),
    `stale_attempts` (catalog attempts whose quotes are stale: found by the capacity stage), `delay` (seconds the
    read takes; it only changes the order in which concurrent reads finish)."""

    def __init__(self, lifecycle, store, script=None, *, fast=False):
        self._lifecycle = lifecycle
        self._store = store
        self._script = script or {}
        self._prepared = {}
        self._failed = {}
        self._lock = threading.Lock()
        self.reads = []
        self.concurrent = 0
        self.maximum_concurrent = 0
        self.executed = []
        if fast:
            self.prepare_fast_batch = self._prepare_fast_batch
            self.discard_fast_batch = self._prepared.clear

    def _entry(self, ticker):
        return {"pages": 1, "fail_attempts": {}, "stale_attempts": (), "delay": 0.0,
                **self._script.get(ticker, {})}

    def provider_budget(self, claim):
        if claim.stage != "CATALOG_QUOTE":
            return None
        lifecycle = self._lifecycle
        scope = ProviderBudgetScope(
            account_alias="MASSIVE_ADVANCED", session_date=claim.session_date,
            authorization_reference=f"advanced-realtime-v3-options:{claim.revision_id}",
            provider_authorization_reference="advanced-realtime-v3-options-preparation",
            expected_cost="bounded Options catalog/quote preparation",
            request_ceiling=REQUEST_SLOTS * len(claim.option_underlyings) * 3,
            decoded_byte_ceiling=3_000_000 * len(claim.option_underlyings),
            account_request_ceiling=MASSIVE_ADVANCED_ACCOUNT_REQUEST_CEILING,
            account_decoded_byte_ceiling=MASSIVE_ADVANCED_ACCOUNT_DECODED_BYTE_CEILING,
            lanes=frozenset({ProviderRequestLane.OPTIONS_CHAIN}),
            authorized_until=START + timedelta(minutes=10),
        )
        return lifecycle.AdvancedOptionsStageProviderBudget(
            scope,
            tuple(
                lifecycle.AdvancedOptionsProviderRequestPlan(
                    ProviderRequestLane.OPTIONS_CHAIN, "OPTIONS_CHAIN_SNAPSHOT",
                    _sha({"ticker": claim.ticker, "slot": index}), 1000,
                )
                for index in range(1, REQUEST_SLOTS + 1)
            ),
            underlying_request_ceiling=REQUEST_SLOTS * 3,
        )

    def _read(self, claim):
        entry = self._entry(claim.ticker)
        with self._lock:
            self.concurrent += 1
            self.maximum_concurrent = max(self.maximum_concurrent, self.concurrent)
            self.reads.append((claim.ticker, claim.attempt))
        try:
            if entry["delay"]:
                time.sleep(entry["delay"])
            reason = entry["fail_attempts"].get(claim.attempt)
            if reason is not None:
                raise ValueError(reason)
            return {
                "underlyer": claim.ticker, "pages": entry["pages"],
                "stale": claim.attempt in entry["stale_attempts"],
                "contracts": [f"O:{claim.ticker}:{index}" for index in range(entry["pages"] * 2)],
            }
        finally:
            with self._lock:
                self.concurrent -= 1

    def _prepare_fast_batch(self, items, *, workers):
        from concurrent.futures import ThreadPoolExecutor

        self._prepared.clear()
        jobs = [
            (claim, ids) for claim, ids in items
            if claim.stage == "CATALOG_QUOTE" and ids
        ]
        if not jobs:
            return
        with ThreadPoolExecutor(max_workers=min(workers, len(jobs))) as pool:
            futures = [(claim, pool.submit(self._read, claim)) for claim, _ids in jobs]
            for claim, future in futures:
                try:
                    self._prepared[id(claim)] = (claim, future.result(), None)
                except Exception as error:  # noqa: BLE001
                    self._prepared[id(claim)] = (claim, None, error)

    def provider_attempts(self, claim):
        if self._failed.get("claim") is not claim:
            return None
        return (self._lifecycle.AdvancedOptionsProviderRequestAttempt(503, 17),)

    def _evidence(self, ticker, stage):
        row = self._store.work[f"{ticker}:{stage}"]
        if row["status"] != "COMPLETE":
            raise self._lifecycle.AdvancedOptionsPreparationRetryable(
                f"{stage} evidence is unavailable"
            )
        return row["evidence"]

    def execute(self, claim, *, provider_request_ids):
        lifecycle = self._lifecycle
        self.executed.append((claim.ticker, claim.stage, claim.attempt))
        if claim.stage == "CATALOG_QUOTE":
            prepared = self._prepared.pop(id(claim), None)
            try:
                if prepared is None:
                    capture = self._read(claim)
                elif prepared[2] is not None:
                    raise prepared[2]
                else:
                    capture = prepared[1]
            except Exception as error:
                self._failed["claim"] = claim
                raise lifecycle.AdvancedOptionsPreparationProviderFailed(
                    f"{type(error).__name__}:{error}"
                ) from error
            used = provider_request_ids[:capture["pages"]]
            return lifecycle.AdvancedOptionsStageResult(
                watermark={"capture_sha256": _sha(capture)},
                evidence={"capture": capture},
                provider_results=tuple(
                    lifecycle.AdvancedOptionsProviderRequestResult(request_id, 100 + index, 2)
                    for index, request_id in enumerate(used)
                ),
            )
        if claim.stage == "REFERENCE_OI":
            capture = self._evidence(claim.ticker, "CATALOG_QUOTE")["capture"]
            return lifecycle.AdvancedOptionsStageResult(
                watermark={"capture_sha256": _sha(capture)},
                evidence={"contracts": sorted(capture["contracts"]), "status": "READY"},
            )
        if claim.stage == "HISTORY":
            return lifecycle.AdvancedOptionsStageResult(
                watermark={"latest_session": "2026-11-18"},
                evidence={"status": "READY", "ticker": claim.ticker},
            )
        if claim.stage == "CAPACITY_SHARDS":
            first = claim.option_underlyings[0]
            if claim.ticker != first:
                frozen = self._evidence(first, "CAPACITY_SHARDS")
                return lifecycle.AdvancedOptionsStageResult(
                    watermark={"contract_count": frozen["contract_count"]},
                    evidence={"status": "READY", "allocation_sha256": frozen["allocation_sha256"]},
                )
            captures = [
                self._evidence(ticker, "CATALOG_QUOTE")["capture"]
                for ticker in claim.option_underlyings
            ]
            stale = tuple(row["underlyer"] for row in captures if row["stale"])
            if stale:
                raise lifecycle.AdvancedOptionsPreparationRefreshRequired(
                    "CATALOG_QUOTE_CAPTURE_STALE", stale,
                )
            slot_set = sorted(contract for row in captures for contract in row["contracts"])
            return lifecycle.AdvancedOptionsStageResult(
                watermark={"contract_count": len(slot_set)},
                evidence={
                    "status": "READY", "contract_count": len(slot_set), "contracts": slot_set,
                    "allocation_sha256": _sha(captures),
                },
            )
        capacity = self._evidence(claim.option_underlyings[0], "CAPACITY_SHARDS")
        binding = uuid5(NAMESPACE_URL, f"op5-test-binding:{capacity['allocation_sha256']}")
        return lifecycle.AdvancedOptionsStageResult(
            watermark={"session_binding_id": str(binding)},
            evidence={"slot_set_sha256": _sha(capacity["contracts"]), "status": "ACTIVE"},
            session_binding_id=binding,
        )


def drive(cycle, store, executor, *, limit=timedelta(minutes=20), maximum_cycles=2000):
    """Run cycles on one frozen clock; when nothing is claimable, move the clock to the next retry time. Stops when
    the session is ACTIVE, nothing can ever be claimed, or the clock passes `limit`. Returns the cycle reports."""
    now = [START]
    reports = []
    for _ in range(maximum_cycles):
        report = cycle(
            store.provider, executor, owner_id=OWNER_ID, checked_at=now[0], clock=lambda: now[0],
        )
        reports.append(report)
        if store.state["session"]["status"] == "ACTIVE":
            return reports
        if report["status"] != "IDLE":
            continue
        later = [
            row["next_retry_at"] for row in store.work.values()
            if row["status"] in ("PENDING", "RETRY") and row["next_retry_at"] > now[0]
        ]
        if not later or min(later) > START + limit:
            return reports
        now[0] = min(later)
    raise AssertionError("the preparation did not settle")


SCENARIOS = {
    "clean": ({ticker: {"pages": pages} for ticker, pages in zip(TICKERS, (1, 2, 3, 1, 3, 3))}, None),
    "one_read_fails": ({"IWM": {"fail_attempts": {1: "HTTP 503"}}, "SPY": {"pages": 3}}, None),
    "one_capture_stale": ({"MSTR": {"stale_attempts": (1,)}, "QQQ": {"pages": 2}}, None),
    # Three names' reservations (3 slots each) fit; the fourth name's second slot does not.
    "budget_exhausted": ({}, 10),
}


def run_scenario(lifecycle, cycle, name, *, fast=False, script_overrides=None):
    script, ceiling = SCENARIOS[name]
    script = {ticker: dict(entry) for ticker, entry in script.items()}
    for ticker, entry in (script_overrides or {}).items():
        script.setdefault(ticker, {}).update(entry)
    store = Store(request_ceiling=ceiling)
    executor = ScriptedExecutor(lifecycle, store, script, fast=fast)
    reports = drive(cycle, store, executor)
    return store, executor, reports


def off_digests(lifecycle):
    """The store digest and the cycle count of every scenario with the single-claim cycle (the switch OFF)."""
    return {
        name: (
            lambda result: (result[0].digest(), len(result[2]))
        )(run_scenario(lifecycle, lifecycle.run_advanced_options_preparation_cycle, name))
        for name in SCENARIOS
    }
