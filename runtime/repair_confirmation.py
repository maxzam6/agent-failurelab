"""Version-bound repair confirmation records. They confer no execution authority."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from runtime.read_receipt import Digest, source_digest

BATCH_EVENT = "REPAIR_CONFIRMATION_BATCH"
TURN_EVENT = "REPAIR_CONFIRMATION_STARTED"
ATTESTED_EVENT = "REPAIR_CONFIRMATION_ATTESTED"
FAILED_EVENT = "REPAIR_CONFIRMATION_FAILED"
CONFIRMATION_OBSERVATION_SOURCE = "repair_confirmation_observation"

Rationale = Annotated[str, Field(min_length=1, max_length=2000, pattern=r"\S")]
Revision = Annotated[int, Field(ge=0, strict=True)]
Disposition = Literal["RESOLVED", "ACKNOWLEDGED_RESIDUAL_RISK"]


class ConfirmationRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ConfirmationItem(ConfirmationRecord):
    item_id: UUID
    finding_id: UUID
    reason_code: Literal["ACTION_FINDING_UNRESOLVED"] = "ACTION_FINDING_UNRESOLVED"
    original_status: str
    related_evidence_refs: tuple[UUID, ...]
    required_disposition: Literal["RESOLVED", "RESOLVED_OR_ACKNOWLEDGED_RESIDUAL_RISK"]


class ConfirmationBatch(ConfirmationRecord):
    batch_id: UUID
    task_id: UUID
    action_node_id: UUID
    execution_id: UUID
    report_artifact_id: UUID
    source_ledger_revision: Revision
    operation_fingerprint: Digest
    source_digest: Digest
    items: Annotated[tuple[ConfirmationItem, ...], Field(min_length=1)]
    batch_digest: Digest
    created_at: AwareDatetime

    def digest_valid(self) -> bool:
        return self.batch_digest == source_digest(
            self.model_dump(mode="json", exclude={"batch_digest"})
        )


class ResidualRisk(ConfirmationRecord):
    known_facts: Rationale
    unknowns: Rationale
    impact_boundary: Rationale
    why_not_contract_precondition: Rationale


class AttestationProposal(ConfirmationRecord):
    batch_id: UUID
    item_id: UUID
    finding_id: UUID
    disposition: Disposition
    rationale: Rationale
    evidence_refs: Annotated[tuple[UUID, ...], Field(min_length=1, max_length=24)]
    source_ledger_revision: Revision
    current_ledger_revision: Revision
    operation_fingerprint: Digest
    residual_risk: ResidualRisk | None = None


class ConfirmationAttestation(AttestationProposal):
    agent_execution_id: UUID
    attestation_digest: Digest

    def digest_valid(self) -> bool:
        return self.attestation_digest == source_digest(
            self.model_dump(mode="json", exclude={"attestation_digest"})
        )


class ConfirmationTurn(ConfirmationRecord):
    """Issued by Runtime. Its execution identity is absent from the model schema."""

    batch_id: UUID
    agent_execution_id: UUID
    actor_id: str
    expires_at: AwareDatetime


class ConfirmationObservation(ConfirmationRecord):
    """One observation accepted from the host's read-only Gateway, outside model input."""

    artifact_id: UUID
    tool_name: str
    producer_id: str
    observed_at: AwareDatetime
    payload: JsonValue
