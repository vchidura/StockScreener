from __future__ import annotations

import os
from collections.abc import Mapping
from datetime import datetime, timezone
from uuid import UUID

from .contracts import canonical_sha256

# r204 item B (Dec 2): REALTIME_V2_MANIFEST_CHAIN_DIGEST (unset, blank or OFF = r204-base: a chained manifest carries
# `history_scope_chain` as the list of every scope payload; ON = the digest form under the same key, an object
# {version, depth, head, sha256} (`equity_history.history_scope_chain_digest`), about 390 bytes however deep the chain;
# a chain the digest cannot carry exactly keeps the list). The identity is the same in both forms. Readers accept both
# forms whatever the switch says. Read per call by every process that builds a portal or screening manifest; any other
# value raises.
MANIFEST_CHAIN_DIGEST_SWITCH = "REALTIME_V2_MANIFEST_CHAIN_DIGEST"


def manifest_chain_digest(environ=None) -> bool:
    """True when REALTIME_V2_MANIFEST_CHAIN_DIGEST is ON; False when unset, blank or OFF; raises otherwise."""
    raw = (os.environ if environ is None else environ).get(MANIFEST_CHAIN_DIGEST_SWITCH)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{MANIFEST_CHAIN_DIGEST_SWITCH} must be OFF or ON, not {raw!r}")
    return value == "ON"


def classify_reference_identity_continuity(prior, latest, cutoff):
    direct = (
        prior["effective_from"] <= cutoff
        and (
            prior["effective_to"] is None
            or prior["effective_to"] > cutoff
        )
        and prior["observed_at"] <= cutoff
    )
    if direct:
        return "DIRECT_AT_CUTOFF"
    if (
        latest["revision_id"] == prior["revision_id"]
        or latest["observed_at"] <= cutoff
        or not latest["active"]
        or str(latest["security_id"]) != str(prior["security_id"])
        or latest["ticker"] != prior["ticker"]
    ):
        raise ValueError(
            "late identity continuity lacks distinct matching post-cutoff evidence"
        )
    return "LATE_OBSERVED_CONTINUITY"


def load_reference_continuity_rows_cursor(
    cursor,
    *,
    manifest_id,
    cutoff,
    known_by,
):
    cursor.execute(
        "SELECT instrument.instrument_id,instrument.security_id "
        "FROM rt.subscription_members AS member "
        "JOIN rt.instruments AS instrument USING(instrument_id) "
        "WHERE member.manifest_id=%s AND member.channel='AM' "
        "AND instrument.asset_class='EQUITY' "
        "ORDER BY instrument.instrument_id",
        (str(manifest_id),),
    )
    members = tuple(cursor.fetchall())
    selected_rows = []
    evidence = []
    for member in members:
        instrument_id = int(member["instrument_id"])
        security_id = member["security_id"]
        cursor.execute(
            "SELECT revision.*,revision.revision_id "
            "AS security_revision_id "
            "FROM ref.security_revisions AS revision "
            "WHERE revision.security_id=%s "
            "AND revision.observed_at<=%s "
            "ORDER BY revision.observed_at DESC,"
            "revision.revision_id DESC LIMIT 1",
            (str(security_id), cutoff),
        )
        prior = cursor.fetchone()
        cursor.execute(
            "SELECT revision.*,revision.revision_id "
            "AS security_revision_id "
            "FROM ref.security_revisions AS revision "
            "WHERE revision.security_id=%s "
            "AND revision.observed_at<=%s "
            "ORDER BY revision.observed_at DESC,"
            "revision.revision_id DESC LIMIT 1",
            (str(security_id), known_by),
        )
        latest = cursor.fetchone()
        if prior is None or latest is None:
            raise ValueError(
                "late identity continuity requires pre/post revisions"
            )
        mode = classify_reference_identity_continuity(
            prior,
            latest,
            cutoff,
        )
        cursor.execute(
            "SELECT count(*) AS count FROM ref.security_revisions "
            "WHERE security_id=%s AND observed_at>%s "
            "AND observed_at<%s AND ticker<>%s",
            (
                str(security_id),
                prior["observed_at"],
                latest["observed_at"],
                latest["ticker"],
            ),
        )
        if int(cursor.fetchone()["count"]) != 0:
            raise ValueError(
                "late identity continuity contains conflicting ticker evidence"
            )
        selected = dict(
            prior if mode == "DIRECT_AT_CUTOFF" else latest
        )
        selected["instrument_id"] = instrument_id
        selected_rows.append(selected)
        evidence.append((
            instrument_id,
            selected["ticker"],
            mode,
            str(prior["revision_id"]),
            prior["payload_sha256"],
            prior["observed_at"],
            prior["effective_from"],
            prior["effective_to"],
            str(latest["revision_id"]),
            latest["payload_sha256"],
            latest["observed_at"],
            latest["effective_from"],
            latest["effective_to"],
        ))
    return tuple(selected_rows), tuple(sorted(evidence))


def reference_continuity_manifest_fields(inputs):
    if inputs.identity_continuity_sha256 is None:
        return {}
    return {
        "identity_continuity_sha256": inputs.identity_continuity_sha256,
        "known_by": inputs.recorded_by.isoformat(),
    }


def source_manifest_continuity_fields(inputs, environ=None):
    fields = reference_continuity_manifest_fields(inputs)
    if len(inputs.history_scopes) > 1:
        fields["history_scope_chain"] = [
            scope.payload() for scope in inputs.history_scopes
        ]
        if manifest_chain_digest(environ):
            from .equity_history import history_scope_chain_digest

            try:
                fields["history_scope_chain"] = history_scope_chain_digest(fields["history_scope_chain"])
            except ValueError:
                pass  # r204 B: a chain the digest cannot carry exactly keeps the list form
    return fields


def source_manifest_identity(
    *,
    cohort_manifest_sha256,
    history_binding_sha256,
    identity_continuity=(),
):
    if identity_continuity:
        return canonical_sha256({
            "manifest_sha256": cohort_manifest_sha256,
            "history_binding_sha256": history_binding_sha256,
            "identity_continuity": identity_continuity,
        })
    if history_binding_sha256 is not None:
        return canonical_sha256({
            "manifest_sha256": cohort_manifest_sha256,
            "history_binding_sha256": history_binding_sha256,
        })
    return cohort_manifest_sha256


def source_manifest_identity_cursor(
    cursor,
    manifest,
    *,
    manifest_id,
    cohort_manifest_sha256,
    history_binding_sha256,
    cutoff,
):
    history_chain = manifest.get("history_scope_chain", ())
    if isinstance(history_chain, Mapping):
        # r204 B: the digest form; the chain is resolved from the database and proven equal to the digest, whose
        # sha256 is the list form's canonical_sha256 (the same identity input).
        from .equity_history import validate_equity_history_scope_digest_cursor

        chain_known_by = manifest.get("known_by") or cutoff
        if isinstance(chain_known_by, str):
            chain_known_by = datetime.fromisoformat(chain_known_by)
        scopes = validate_equity_history_scope_digest_cursor(
            cursor,
            cohort_id=UUID(str(manifest["cohort_id"])),
            checked_at=chain_known_by,
            expected_digest=history_chain,
        )
        if scopes[0].binding_sha256 != history_binding_sha256:
            raise ValueError("publication history scope chain changed")
        history_binding_sha256 = history_chain["sha256"]
    elif history_chain:
        from .equity_history import validate_equity_history_scope_chain_cursor

        # Readers pass the key with no value when the release recorded no known_by.
        chain_known_by = manifest.get("known_by") or cutoff
        if isinstance(chain_known_by, str):
            chain_known_by = datetime.fromisoformat(chain_known_by)
        scopes = validate_equity_history_scope_chain_cursor(
            cursor,
            cohort_id=UUID(str(manifest["cohort_id"])),
            checked_at=chain_known_by,
            expected_chain=history_chain,
        )
        if scopes[0].binding_sha256 != history_binding_sha256:
            raise ValueError("publication history scope chain changed")
        history_binding_sha256 = canonical_sha256(history_chain)
    continuity_sha256 = manifest.get("identity_continuity_sha256")
    known_by_value = manifest.get("known_by")
    if continuity_sha256 is None and known_by_value is None:
        return source_manifest_identity(
            cohort_manifest_sha256=cohort_manifest_sha256,
            history_binding_sha256=history_binding_sha256,
        ), None
    if continuity_sha256 is None or known_by_value is None:
        raise ValueError("late identity continuity manifest is incomplete")
    known_by = (
        known_by_value
        if isinstance(known_by_value, datetime)
        else datetime.fromisoformat(known_by_value)
    )
    if (
        known_by.tzinfo is None
        or known_by.utcoffset() is None
        or known_by.astimezone(timezone.utc) < cutoff
    ):
        raise ValueError("late identity continuity known-by is invalid")
    rows, evidence = load_reference_continuity_rows_cursor(
        cursor,
        manifest_id=manifest_id,
        cutoff=cutoff,
        known_by=known_by.astimezone(timezone.utc),
    )
    if canonical_sha256(evidence) != continuity_sha256:
        raise ValueError("late identity continuity digest changed")
    return source_manifest_identity(
        cohort_manifest_sha256=cohort_manifest_sha256,
        history_binding_sha256=history_binding_sha256,
        identity_continuity=evidence,
    ), rows
