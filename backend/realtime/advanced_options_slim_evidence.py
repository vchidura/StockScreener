"""G102 R109 (Nov 21): REALTIME_V3_SLIM_REJECTED_EVIDENCE on the Options window (OFF default = today, byte for byte).

The window builds and stores the full evidence document for every evaluation, although most O1 evaluations are
NOT_SELECTED (the lane funnel's REJECTED, PARTICIPATION_BELOW_BASELINE) and never get a package. E:14:50 Nov 20: 1,500
O1 events, 1,486 rejected, 8 packaged, 3 published. Building and storing those documents (canonical JSON about four
times, then INSERT and read-back per evaluation) is most of the silent part of OPTIONS_CYCLE.

ON: a NOT_SELECTED evaluation without a package stores a slim document (contract
`advanced-options-flow-package-evidence-slim-v1`) instead of the full one:
  - the evaluation's identity: dataset, evaluation, event, payload SHA, detector, underlyer, selection status;
  - the threshold evidence, reference / rolling state identities and degraded reason codes, as in the full document;
  - the print of its own event when that event is one of the prints the full document would carry (else none);
  - the count of those prints and a digest of their observation SHAs (in the full document's order), not the prints.
Every other evaluation (SELECTED, OBSERVATION, REPEAT, anything with a package) keeps the full document, byte for byte.

The slim document is hashed like the full one (evidence SHA = canonical SHA of the stored document, evidence ID from
that SHA), so the cycle loader's checks hold. Its row keeps evidence_version `advanced-options-flow-package-evidence-v1`
(the table's CHECK allows no other); the document's own `contract` names the slim form. Readers (R109 GATES.md): the
cycle loader (SHA, dataset_id, evaluation_id), the projection and options alert history (`package_mark` of SELECTED
rows only) and ops SQL (`underlyer`, `selection_status`); none reads a NOT_SELECTED document's prints.

The slim path refuses the same evaluations as the full one (blank reason codes, no print to carry, a print from
another state), with the same messages, so the window drops the same evaluations (r146) under ON and OFF.
An invalid value of the switch makes the window service refuse to start.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from uuid import NAMESPACE_URL, UUID, uuid5

from .advanced_options_package_evidence import (
    FLOW_PACKAGE_EVIDENCE_VERSION,
    AdvancedOptionsFlowObservation,
    AdvancedOptionsThresholdEvidence,
    _reasons,
    _sha256,
)
from .contracts import canonical_sha256


SLIM_REJECTED_EVIDENCE_SETTING = "REALTIME_V3_SLIM_REJECTED_EVIDENCE"
SLIM_EVIDENCE_CONTRACT = "advanced-options-flow-package-evidence-slim-v1"
FLOW_OBSERVATIONS_DIGEST_CONTRACT = "advanced-options-flow-observations-digest-v1"
SLIM_SELECTION_STATUSES = frozenset({"NOT_SELECTED"})


def slim_rejected_evidence_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """`REALTIME_V3_SLIM_REJECTED_EVIDENCE`; unset or blank is OFF. Anything but OFF or ON raises."""
    import os

    raw = (os.environ if environ is None else environ).get(SLIM_REJECTED_EVIDENCE_SETTING)
    value = (raw or "").strip().upper() or "OFF"
    if value not in ("OFF", "ON"):
        raise ValueError(f"{SLIM_REJECTED_EVIDENCE_SETTING} must be OFF or ON, not {raw!r}")
    return value == "ON"


def takes_slim_evidence(evaluation) -> bool:
    """ON only: a NOT_SELECTED evaluation without a package (the funnel's REJECTED and the gates' NOT_SELECTED)."""
    return (
        evaluation.package is None
        and str(evaluation.selection_status).strip().upper() in SLIM_SELECTION_STATUSES
    )


def flow_observations_digest(observation_sha256s) -> str:
    """The digest of the prints a full document would carry: their observation SHAs, in the full document's order
    (event time, then event ID). A replay that rebuilds the full document can check it against the slim one."""
    return canonical_sha256({
        "contract": FLOW_OBSERVATIONS_DIGEST_CONTRACT,
        "observation_sha256": tuple(observation_sha256s),
    })


def slim_evidence_identity(
    *,
    dataset_id,
    evaluation_id,
    event_id,
    evaluation_payload_sha256,
    selection_status,
    detector,
    underlyer,
    flow_observations,
    flow_observation_count,
    flow_observations_sha256,
    threshold_evidence,
    reference_state_id,
    reference_state_sha256,
    rolling_state_id,
    rolling_state_sha256,
    degraded_reason_codes,
) -> dict[str, object]:
    """The slim document. The full document's keys with the same values, except `contract` and `flow_observations`
    (the own event's print only), plus `event_id`, `evaluation_payload_sha256`, `flow_observation_count` and
    `flow_observations_sha256`. Plain JSON values give the same canonical form as the objects (the R109 gate builds
    slim documents from stored full ones this way)."""
    return {
        "contract": SLIM_EVIDENCE_CONTRACT,
        "dataset_id": dataset_id,
        "evaluation_id": evaluation_id,
        "event_id": event_id,
        "evaluation_payload_sha256": evaluation_payload_sha256,
        "selection_status": selection_status,
        "detector": detector,
        "underlyer": underlyer,
        "flow_observations": flow_observations,
        "flow_observation_count": flow_observation_count,
        "flow_observations_sha256": flow_observations_sha256,
        "cluster_observations": (),
        "threshold_evidence": threshold_evidence,
        "reference_state_id": reference_state_id,
        "reference_state_sha256": reference_state_sha256,
        "rolling_state_id": rolling_state_id,
        "rolling_state_sha256": rolling_state_sha256,
        "package": None,
        "package_mark": None,
        "package_leg_evidence": (),
        "equity_spot_sha256": None,
        "model_version": None,
        "model_bundle_sha256": None,
        "valuation_policy_sha256": None,
        "degraded_reason_codes": degraded_reason_codes,
        "publication_authorized": False,
        "delivery_authorized": False,
        "paper_fill_authorized": False,
        "execution_authorized": False,
    }


@dataclass(frozen=True, slots=True)
class AdvancedOptionsSlimFlowPackageEvidence:
    """What the cycle writer needs of an evidence (as AdvancedOptionsFlowPackageEvidence): IDs, SHA, version,
    status, package (None), state IDs and `identity` (the stored document)."""

    evidence_id: UUID
    evidence_sha256: str
    version: str
    dataset_id: UUID
    evaluation_id: UUID
    event_id: UUID
    evaluation_payload_sha256: str
    selection_status: str
    detector: str
    underlyer: str
    flow_observations: tuple[AdvancedOptionsFlowObservation, ...]
    flow_observation_count: int
    flow_observations_sha256: str
    threshold_evidence: AdvancedOptionsThresholdEvidence
    reference_state_id: UUID
    reference_state_sha256: str
    rolling_state_id: UUID
    rolling_state_sha256: str
    degraded_reason_codes: tuple[str, ...]
    cluster_observations: tuple = ()
    package: None = None
    package_mark: None = None
    package_leg_evidence: tuple = ()
    equity_spot_sha256: None = None
    model_version: None = None
    model_bundle_sha256: None = None
    valuation_policy_sha256: None = None
    publication_authorized: bool = False
    delivery_authorized: bool = False
    paper_fill_authorized: bool = False
    execution_authorized: bool = False

    def __post_init__(self) -> None:
        if (
            self.version != FLOW_PACKAGE_EVIDENCE_VERSION
            or self.selection_status not in SLIM_SELECTION_STATUSES
            or any(value is not None for value in (
                self.package,
                self.package_mark,
                self.equity_spot_sha256,
                self.model_version,
                self.model_bundle_sha256,
                self.valuation_policy_sha256,
            ))
            or self.cluster_observations
            or self.package_leg_evidence
            or type(self.flow_observation_count) is not int
            or self.flow_observation_count < max(1, len(self.flow_observations))
            or any(row.event_id != self.event_id for row in self.flow_observations)
            or any(row.reference_state_id != self.reference_state_id for row in self.flow_observations)
            or any(row.rolling_state_id != self.rolling_state_id for row in self.flow_observations)
            or any((
                self.publication_authorized,
                self.delivery_authorized,
                self.paper_fill_authorized,
                self.execution_authorized,
            ))
        ):
            raise ValueError("slim flow-package evidence scope or authority is invalid")
        for name in ("flow_observations_sha256", "reference_state_sha256", "rolling_state_sha256"):
            _sha256(getattr(self, name), name)
        expected_sha256 = canonical_sha256(self.identity)
        expected_id = uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-flow-package:{expected_sha256}",
        )
        if self.evidence_sha256 != expected_sha256 or self.evidence_id != expected_id:
            raise ValueError("flow-package evidence ID or SHA changed")

    @property
    def identity(self) -> dict[str, object]:
        return slim_evidence_identity(
            dataset_id=self.dataset_id,
            evaluation_id=self.evaluation_id,
            event_id=self.event_id,
            evaluation_payload_sha256=self.evaluation_payload_sha256,
            selection_status=self.selection_status,
            detector=self.detector,
            underlyer=self.underlyer,
            flow_observations=self.flow_observations,
            flow_observation_count=self.flow_observation_count,
            flow_observations_sha256=self.flow_observations_sha256,
            threshold_evidence=self.threshold_evidence,
            reference_state_id=self.reference_state_id,
            reference_state_sha256=self.reference_state_sha256,
            rolling_state_id=self.rolling_state_id,
            rolling_state_sha256=self.rolling_state_sha256,
            degraded_reason_codes=self.degraded_reason_codes,
        )


def build_slim_flow_package_evidence(
    evaluation,
    *,
    flow_observations: tuple[AdvancedOptionsFlowObservation, ...],
    threshold_evidence: AdvancedOptionsThresholdEvidence,
    reference_state,
    rolling_state,
    degraded_reason_codes: tuple[str, ...] = (),
) -> AdvancedOptionsSlimFlowPackageEvidence:
    """`flow_observations`: the prints the full document would carry (the window's `observations_for`, R110 cap
    included). Refuses what `build_flow_package_evidence` refuses for such an evaluation, in the same order and with
    the same messages: blank reason codes, then no print / a repeated print / a print from another state, then a state
    SHA that is not a digest."""
    if not takes_slim_evidence(evaluation):
        raise ValueError("slim evidence is for a NOT_SELECTED evaluation without a package")
    reasons = _reasons(tuple(degraded_reason_codes))
    flows = tuple(sorted(
        flow_observations,
        key=lambda row: (row.event_time, str(row.event_id)),
    ))
    if (
        not flows
        or len({row.observation_id for row in flows}) != len(flows)
        or any(row.reference_state_id != reference_state.state_id for row in flows)
        or any(row.rolling_state_id != rolling_state.state_id for row in flows)
    ):
        raise ValueError("flow-package evidence scope or authority is invalid")
    reference_sha256 = _sha256(reference_state.state_sha256, "reference_state_sha256")
    rolling_sha256 = _sha256(rolling_state.state_sha256, "rolling_state_sha256")
    values = {
        "dataset_id": evaluation.dataset_id,
        "evaluation_id": evaluation.evaluation_id,
        "event_id": evaluation.event_id,
        "evaluation_payload_sha256": str(evaluation.payload_sha256),
        "selection_status": str(evaluation.selection_status).strip().upper(),
        "detector": evaluation.detector.value,
        "underlyer": evaluation.underlyer,
        "flow_observations": tuple(row for row in flows if row.event_id == evaluation.event_id),
        "flow_observation_count": len(flows),
        "flow_observations_sha256": flow_observations_digest(row.observation_sha256 for row in flows),
        "threshold_evidence": threshold_evidence,
        "reference_state_id": reference_state.state_id,
        "reference_state_sha256": reference_sha256,
        "rolling_state_id": rolling_state.state_id,
        "rolling_state_sha256": rolling_sha256,
        "degraded_reason_codes": reasons,
    }
    digest = canonical_sha256(slim_evidence_identity(**values))
    return AdvancedOptionsSlimFlowPackageEvidence(
        evidence_id=uuid5(
            NAMESPACE_URL,
            f"stockscreener:advanced-options-flow-package:{digest}",
        ),
        evidence_sha256=digest,
        version=FLOW_PACKAGE_EVIDENCE_VERSION,
        **values,
    )
