"""r205 iso (Dec 3 2026): one ticker's bad reference value no longer stops every Options name.

Why (Wed Dec 2 live, OPS evidence/session-binding-20261202): BAC's $0.32 dividend (ex-date Dec 4) on the BAC Dec 4 expiry
gave an equivalent continuous dividend yield above one; `AdvancedOptionsValuationReference` refused it with ValueError
inside the per-ticker, per-expiry loop of `advanced_options_reference_producer._load_valuations`, which both roles share:
- the lifecycle (SESSION_ACTIVATION, `load_opening_reference_inputs_cursor`) turned it into a Retryable for the whole
  session (14:33-14:50: no name activated);
- the P8 window (`PostgresAdvancedOptionsReferenceProducer.produce`) raised it out of `run_p8_docker_service`: 36 role
  restarts, every Options window 14:50-15:09 lost for all 25 names.

What this does (switch `REALTIME_V3_REFERENCE_SET_ASIDE`, read per pass of the reference loader):
| ON (unset, blank, ON) | the standard. A ValueError / TypeError / ArithmeticError while valuing ONE (ticker, expiry) sets
                          that expiry aside for this pass: no valuation input for it (the reference state still holds
                          every other expiry and every other name), one UNAVAILABLE `VALUATION_MODEL_INPUT` evidence row
                          `<ticker>:<expiry>` with the accepted code VALUATION_INPUT_SET_ASIDE (payload: the error type
                          and text), one `OPTIONS_REFERENCE_SET_ASIDE {json}` line and one MEMBER_SET_ASIDE fault. The
                          next pass (the next window or attempt) values it again; when it values cleanly one RECOVERED
                          line and one MEMBER_RECOVERED fault say so. |
| OFF                   | kill switch: today's behaviour exactly (the first error raises out of the loader; a name
                          without dividend coverage is missing and every name waits). |
| anything else         | ON, with one OPTIONS_REFERENCE_SET_ASIDE_SETTING line naming the refused value (a typo in a
                          kill switch never stops a role). |

The smallest unit: the (ticker, expiry) valuation input. A name that cannot be valued at all (every expiry failed, its
dividend window / coverage raised, or its dividend coverage is not available - which today makes every name wait) has its
valuation inputs set aside whole for the pass: one UNAVAILABLE row with VALUATION_INPUT_SET_ASIDE (`<ticker>:ALL`, or its
DIVIDEND_COVERAGE row with the code added), a `whole_names` entry in the line, a MEMBER_SET_ASIDE fault. The name stays
in the session, the reference state's underlyings and every manifest (the rolling plan requires them equal); only its
valuation inputs are absent, which every consumer reads per (ticker, expiry) as unavailable: its packages are recorded
unmarked (degraded code VALUATION_INPUT_SET_ASIDE), O3 skips it, its Greeks show VALUATION_INPUT_UNAVAILABLE. The state
accepts an underlying without a valuation input since r205 (`AdvancedOptionsReferenceState`; it still needs one overall).

Safety valve (systemic): if more than `systemic_limit(n)` = max(1, n // 5) of the n underlyings (5 of 25) fail in one
pass, or every name would be left without a valuation input, the cause is not one ticker's data (a Treasury curve, a
code change, a policy, a dividend refresh that did not run): nothing is set aside, the first error raises exactly as OFF
would (or, when nothing raised, the names block exactly as before), after one SYSTEMIC_REFUSED line. 20 %: a near-dated
dividend cluster (banks often go ex-dividend the same week) can touch several names at once and must not stop the day,
while a shared-code fault touches every name with a near expiry, far above five of 25.

With no failing item nothing here runs beyond reading the switch: evidence, the state and its hash are byte-identical.

The same switch also covers (all OFF = today):
- the P8 window loop (`advanced_options_p8_roles`): a BLOCKED reference (systemic without an error, or any other blocking
  member: OI, HV, Treasury curve) defers the attempt like a blocked rolling check (`window_reference_blocked`: DEFERRED,
  one line and one REFERENCE_BLOCKED fault per window) instead of ending the role; a systemic error still raises;
- the OS1 / OS2 stock signals (`advanced_options_native_loader._load_os`): a name whose stored bar or stock signal raises
  is left out of the lane for the window (`lane_item_set_aside`: OPTIONS_ITEM_SET_ASIDE line, ITEM_REJECTED fault, the
  lane evidence names it), with the same systemic limit;
- a package recorded unmarked because a leg's expiry (or its name) was set aside names VALUATION_INPUT_SET_ASIDE in its
  degraded codes (`package_set_aside_codes`, `advanced_options_p8_window`).
"""
from __future__ import annotations

import json
import os
import sys
from typing import Iterable, Mapping

REFERENCE_SET_ASIDE_SETTING = "REALTIME_V3_REFERENCE_SET_ASIDE"
REFERENCE_SET_ASIDE_EVENT = "OPTIONS_REFERENCE_SET_ASIDE"
REFERENCE_SET_ASIDE_SETTING_EVENT = "OPTIONS_REFERENCE_SET_ASIDE_SETTING"
# The accepted (non-blocking) code of one expiry set aside, and the blocking code of a name that cannot be valued at all.
VALUATION_INPUT_SET_ASIDE = "VALUATION_INPUT_SET_ASIDE"
VALUATION_INPUT_INVALID = "VALUATION_INPUT_INVALID"
VALUATION_EVIDENCE_KIND = "VALUATION_MODEL_INPUT"
ALL_EXPIRIES = "ALL"
MEMBER_SET_ASIDE = "MEMBER_SET_ASIDE"
MEMBER_RECOVERED = "MEMBER_RECOVERED"
# What one bad item may raise. A database error (psycopg2.Error) is not one of these: it aborts the transaction and
# always raises as today.
ITEM_ERRORS = (ValueError, TypeError, ArithmeticError)
_DETAIL_LENGTH = 200
_SETTING_LOGGED: set[str] = set()
_LAST_SET_ASIDE: dict[str, set[tuple[str, str]]] = {}  # stage -> {(ticker, expiry)} still aside (RECOVERED lines)
_PASS_SET_ASIDE: dict[str, frozenset[tuple[str, str]]] = {}  # stage -> {(ticker, expiry)} its newest pass set aside


def reference_set_aside_mode(environ: Mapping[str, str] | None = None) -> str:
    """`REALTIME_V3_REFERENCE_SET_ASIDE`: ON when unset, blank or ON; OFF only for OFF (any case). Another value is ON
    with one line (logged once per value and process). Never raises."""
    raw = (os.environ if environ is None else environ).get(REFERENCE_SET_ASIDE_SETTING)
    value = (raw or "").strip().upper() or "ON"
    if value in ("ON", "OFF"):
        return value
    if value not in _SETTING_LOGGED:
        _SETTING_LOGGED.add(value)
        _emit(REFERENCE_SET_ASIDE_SETTING_EVENT, {"setting": REFERENCE_SET_ASIDE_SETTING, "refused": str(raw)[:40],
                                                  "mode": "ON"})
    return "ON"


def systemic_limit(underlying_count: int) -> int:
    """How many names one pass may set expiries aside for: max(1, n // 5) (module doc)."""
    return max(1, int(underlying_count) // 5)


def _emit(prefix: str, document: Mapping[str, object]) -> None:
    try:
        print(f"{prefix} {json.dumps(document, sort_keys=True, default=str)}", file=sys.stdout, flush=True)
    except Exception:  # noqa: BLE001 - a log line never changes the work
        pass


def _fault(**fields) -> None:
    try:
        from .fault_journal import emit_fault

        emit_fault(**fields)
    except Exception:  # noqa: BLE001 - a fault record never changes the work
        pass


def error_detail(error: BaseException) -> dict[str, str]:
    """The stored detail of one failure: its type and (bounded) text. Deterministic for the same input."""
    return {"error_type": type(error).__name__, "error": str(error)[:_DETAIL_LENGTH]}


class ReferenceSetAsidePass:
    """One pass of the valuation loop: collects the failures, decides (set aside / systemic) and reports.

    Usage (`_load_valuations`): `failed(ticker, expiry, error)` per failing (ticker, expiry); `ticker_failed(ticker,
    error, cause=...)` for a name that cannot be valued at all (its dividend window or coverage raised, or every expiry
    failed); `coverage_unavailable(ticker, codes)` for a name whose dividend coverage is not available. Each returns
    False when OFF (the caller does what it did before). `finish(...)` after the loop: True = what was collected is set
    aside (accepted); False = systemic without an error (the names block as before); raises the first error when the
    pass is systemic and something raised."""

    def __init__(self, *, stage: str, session_date, known_at, underlyings: Iterable[str],
                 environ: Mapping[str, str] | None = None) -> None:
        self.mode = reference_set_aside_mode(environ)
        self.stage = str(stage)
        self.session_date = session_date
        self.known_at = known_at
        self.underlyings = tuple(sorted({str(name) for name in underlyings}))
        self.items: list[dict[str, str]] = []   # (ticker, expiry) set aside
        self.names: list[dict[str, str]] = []   # whole names without a valuation input this pass
        self.first_error: BaseException | None = None

    @property
    def enabled(self) -> bool:
        return self.mode == "ON"

    def _note(self, error: BaseException) -> None:
        if self.first_error is None:
            self.first_error = error

    def failed(self, ticker: str, expiration, error: BaseException) -> bool:
        """One (ticker, expiry) failed. False when OFF (the caller raises the error as today)."""
        if not self.enabled:
            return False
        self._note(error)
        expiry = expiration.isoformat() if hasattr(expiration, "isoformat") else str(expiration)
        self.items.append({"ticker": str(ticker), "expiration": expiry, "reason_code": VALUATION_INPUT_SET_ASIDE,
                           **error_detail(error)})
        return True

    def ticker_failed(self, ticker: str, error: BaseException | None, *, cause: str) -> bool:
        """A name that cannot be valued at all. False when OFF (the caller raises as today)."""
        if not self.enabled:
            return False
        if error is not None:
            self._note(error)
        detail = {"error_type": "", "error": ""} if error is None else error_detail(error)
        self.names.append({"ticker": str(ticker), "expiration": ALL_EXPIRIES, "reason_code": VALUATION_INPUT_SET_ASIDE,
                           "cause": cause, **detail})
        return True

    def coverage_unavailable(self, ticker: str, codes: Iterable[str]) -> bool:
        """A name whose dividend coverage is not available (today: the name is missing and every name waits). False
        when OFF (the caller blocks as today)."""
        if not self.enabled:
            return False
        self.names.append({"ticker": str(ticker), "expiration": ALL_EXPIRIES, "reason_code": VALUATION_INPUT_SET_ASIDE,
                           "cause": "DIVIDEND_COVERAGE_UNAVAILABLE", "error_type": "",
                           "error": ",".join(str(code) for code in codes)[:_DETAIL_LENGTH]})
        return True

    def failed_names(self) -> tuple[str, ...]:
        return tuple(sorted({row["ticker"] for row in (*self.items, *self.names)}))

    def systemic(self) -> bool:
        """More names than `systemic_limit`, or every name left without a valuation input: not one ticker's data."""
        whole = len({row["ticker"] for row in self.names})
        return len(self.failed_names()) > systemic_limit(len(self.underlyings)) or (
            whole > 0 and whole >= len(self.underlyings))

    def _document(self, action: str) -> dict[str, object]:
        return {
            "event": "REFERENCE_SET_ASIDE",
            "contract": "options-reference-set-aside-v1",
            "mode": self.mode,
            "stage": self.stage,
            "action": action,
            "session_date": None if self.session_date is None else str(self.session_date),
            "known_at": None if self.known_at is None else (
                self.known_at.isoformat() if hasattr(self.known_at, "isoformat") else str(self.known_at)),
            "items": list(self.items),
            "whole_names": list(self.names),
            "names": list(self.failed_names()),
            "underlyings": len(self.underlyings),
            "systemic_limit": systemic_limit(len(self.underlyings)),
        }

    def finish(self, *, valued: Iterable[tuple[str, str]] = ()) -> bool:
        """After the loop (class doc). Never raises except to re-raise the first error of a systemic pass."""
        if not self.enabled:
            return True
        _PASS_SET_ASIDE[self.stage] = frozenset()
        if (self.items or self.names) and self.systemic():
            raised = self.first_error is not None
            _emit(REFERENCE_SET_ASIDE_EVENT, self._document("SYSTEMIC_REFUSED"))
            _fault(kind="REFERENCE_SET_ASIDE_SYSTEMIC", severity="ERROR", recoverable=True,
                   action="RAISED_AS_BEFORE" if raised else "BLOCKED_AS_BEFORE",
                   service=_service(self.stage), key=f"reference-set-aside-systemic|{self.stage}",
                   message=(f"{len(self.failed_names())} of {len(self.underlyings)} Options names failed their "
                            f"reference valuation in one pass (limit {systemic_limit(len(self.underlyings))}): "
                            f"not one ticker's data; "
                            + (f"raised as before: {self.first_error!r}" if raised else "they block as before"))[:300],
                   context={"names": list(self.failed_names()), "stage": self.stage})
            if raised:
                raise self.first_error
            return False
        try:
            current = {(row["ticker"], row["expiration"]) for row in (*self.items, *self.names)}
            _PASS_SET_ASIDE[self.stage] = frozenset(current)
            earlier = _LAST_SET_ASIDE.get(self.stage, set())
            valued_now = {(str(ticker), str(expiry)) for ticker, expiry in valued}
            valued_names = {ticker for ticker, _expiry in valued_now}
            back = sorted(
                (ticker, expiry) for ticker, expiry in earlier
                if (ticker, expiry) in valued_now or (expiry == ALL_EXPIRIES and ticker in valued_names)
            )
            _LAST_SET_ASIDE[self.stage] = (earlier - set(back)) | current
            if self.items or self.names:
                _emit(REFERENCE_SET_ASIDE_EVENT, self._document("SET_ASIDE"))
                for row in (*self.items, *self.names):
                    whole = row["expiration"] == ALL_EXPIRIES
                    _fault(kind=MEMBER_SET_ASIDE, severity="DEGRADED", recoverable=True,
                           action="NAME_SET_ASIDE_FOR_PASS" if whole else "SET_ASIDE_FOR_PASS",
                           service=_service(self.stage),
                           key=f"reference-set-aside|{row['ticker']}:{row['expiration']}",
                           message=(f"{row['ticker']} {row['expiration']} reference valuation refused "
                                    f"({row.get('cause', row['reason_code'])}: {row['error_type']}: {row['error']}); "
                                    + ("the name has no valuation input this pass, the other names continue" if whole
                                       else "the other expiries and names continue"))[:300],
                           context={"stage": self.stage, **row})
            if back:
                _emit(REFERENCE_SET_ASIDE_EVENT, {
                    "event": "REFERENCE_SET_ASIDE", "contract": "options-reference-set-aside-v1", "mode": self.mode,
                    "stage": self.stage, "action": "RECOVERED",
                    "session_date": None if self.session_date is None else str(self.session_date),
                    "items": [{"ticker": ticker, "expiration": expiry} for ticker, expiry in back],
                })
                for ticker, expiry in back:
                    _fault(kind=MEMBER_RECOVERED, severity="RECOVERED", recoverable=True, action="VALUED_AGAIN",
                           service=_service(self.stage), key=f"reference-set-aside|{ticker}:{expiry}",
                           message=f"{ticker} {expiry} reference valuation is valid again and included",
                           context={"stage": self.stage, "ticker": ticker, "expiration": expiry})
        except Exception:  # noqa: BLE001 - reporting never changes the work
            pass
        return True


def pass_set_aside(stage: str = "WINDOW") -> frozenset[tuple[str, str]]:
    """The (ticker, expiry ISO date or "ALL") pairs the stage's newest pass in this process set aside; empty on a clean
    pass."""
    return _PASS_SET_ASIDE.get(str(stage), frozenset())


def package_set_aside_codes(underlyer, legs, *, stage: str = "WINDOW") -> tuple[str, ...]:
    """(VALUATION_INPUT_SET_ASIDE,) when a package leg's expiry (or its whole name) was set aside by the newest pass,
    else (). Lane
    evidence code for a package recorded unmarked because of it (`advanced_options_p8_window`). Never raises."""
    try:
        aside = pass_set_aside(stage)
        if not aside:
            return ()
        if (str(underlyer), ALL_EXPIRIES) in aside:
            return (VALUATION_INPUT_SET_ASIDE,)
        for leg in legs or ():
            expiry = getattr(leg, "expiration_date", None)
            if expiry is not None and (str(underlyer), expiry.isoformat()) in aside:
                return (VALUATION_INPUT_SET_ASIDE,)
        return ()
    except Exception:  # noqa: BLE001
        return ()


ITEM_SET_ASIDE_EVENT = "OPTIONS_ITEM_SET_ASIDE"
OS_STOCK_SIGNAL_INPUT_INVALID = "OS_STOCK_SIGNAL_INPUT_INVALID"


def lane_item_set_aside(lane: str, ticker: str, error: BaseException, *, reason_code: str, cutoff=None,
                        environ: Mapping[str, str] | None = None) -> bool:
    """r205 iso, the same rule outside the reference: one ticker's input that raises in a per-ticker step of a lane
    (e.g. the OS stock signal) is left out of that lane for this window, with one OPTIONS_ITEM_SET_ASIDE line and one
    ITEM_REJECTED fault. Returns False when the kill switch is OFF (the caller raises as before). The next window
    evaluates the ticker again. Never raises otherwise."""
    if reference_set_aside_mode(environ) == "OFF":
        return False
    try:
        document = {
            "event": "ITEM_SET_ASIDE", "contract": "options-item-set-aside-v1", "mode": "ON", "lane": str(lane),
            "ticker": str(ticker), "reason_code": str(reason_code),
            "cutoff": None if cutoff is None else (cutoff.isoformat() if hasattr(cutoff, "isoformat") else str(cutoff)),
            **error_detail(error),
        }
        _emit(ITEM_SET_ASIDE_EVENT, document)
        _fault(kind="ITEM_REJECTED", severity="DEGRADED", recoverable=True, action="TICKER_SET_ASIDE_FOR_WINDOW",
               service="options-window", key=f"item-set-aside|{lane}|{ticker}",
               message=(f"{lane} {ticker} left out of this window ({reason_code}: {document['error_type']}: "
                        f"{document['error']}); the other names continue")[:300],
               context={key: document[key] for key in ("lane", "ticker", "reason_code", "cutoff", "error_type")})
    except Exception:  # noqa: BLE001 - reporting never changes the work
        pass
    return True


def _service(stage: str) -> str:
    return "options-lifecycle" if stage == "SESSION_ACTIVATION" else "options-window"


_WINDOWS_REPORTED: set[str] = set()


def window_reference_blocked(window_key, error, *, environ: Mapping[str, str] | None = None) -> dict[str, object] | None:
    """The P8 window loop's hook for `AdvancedOptionsReferencePreflightBlocked` (a reference input missing for a name:
    its dividend coverage, or every expiry refused). OFF: None (the loop raises as before: role restart). ON: the
    attempt's result (DEFERRED with the blocking codes, as a blocked rolling check); one line and one fault per window
    naming the unavailable members. Never raises (a failure returns None and the loop raises as before)."""
    try:
        if reference_set_aside_mode(environ) == "OFF":
            return None
        result = error.result
        codes = [str(code) for code in result.reason_codes]
        unavailable = sorted(
            f"{row.member_kind}:{row.member_key}:{'+'.join(row.reason_codes)}"
            for row in result.evidence
            if getattr(row.availability, "value", row.availability) == "UNAVAILABLE"
            and VALUATION_INPUT_SET_ASIDE not in row.reason_codes
        )
        key = str(window_key)
        if key not in _WINDOWS_REPORTED:
            if len(_WINDOWS_REPORTED) > 256:
                _WINDOWS_REPORTED.clear()
            _WINDOWS_REPORTED.add(key)
            _emit(REFERENCE_SET_ASIDE_EVENT, {
                "event": "REFERENCE_SET_ASIDE", "contract": "options-reference-set-aside-v1", "mode": "ON",
                "stage": "WINDOW", "action": "WINDOW_DEFERRED", "window_id": key, "reason_codes": codes,
                "unavailable": unavailable[:64],
            })
            _fault(kind="REFERENCE_BLOCKED", severity="DEGRADED", recoverable=True, action="WINDOW_DEFERRED",
                   service="options-window", key="reference-blocked|" + ",".join(codes),
                   message=(f"window {key}: reference inputs unavailable ({','.join(codes)}: "
                            f"{'; '.join(unavailable[:8])}); the attempt defers and the role goes on")[:300],
                   context={"window_id": key, "reason_codes": codes, "unavailable": unavailable[:16]})
        return {"status": "DEFERRED", "reason_codes": codes}
    except Exception:  # noqa: BLE001 - not proven: the loop raises as before
        return None


__all__ = [
    "ALL_EXPIRIES", "ITEM_ERRORS", "ITEM_SET_ASIDE_EVENT", "OS_STOCK_SIGNAL_INPUT_INVALID", "lane_item_set_aside", "MEMBER_RECOVERED", "MEMBER_SET_ASIDE", "REFERENCE_SET_ASIDE_EVENT",
    "REFERENCE_SET_ASIDE_SETTING", "REFERENCE_SET_ASIDE_SETTING_EVENT", "ReferenceSetAsidePass",
    "VALUATION_EVIDENCE_KIND", "VALUATION_INPUT_INVALID", "VALUATION_INPUT_SET_ASIDE", "error_detail",
    "package_set_aside_codes", "pass_set_aside", "reference_set_aside_mode", "systemic_limit",
    "window_reference_blocked",
]
