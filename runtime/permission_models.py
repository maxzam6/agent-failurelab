"""Stage 2.2 request, trusted inputs and durable permission state."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue

from runtime.authority import (
    AuthorityDecision,
    Effect,
    OperationProposal,
    Principal,
    Risk,
)
from runtime.investigation_finding import Attestation, EvidenceRequest, Finding
from runtime.preflight_capture import PreflightCapture

Text = Annotated[str, Field(min_length=1, max_length=3000)]
Refs = Annotated[list[UUID], Field(max_length=24)]
Count = Annotated[int, Field(strict=True, ge=1, le=100)]
Seconds = Annotated[int, Field(strict=True, ge=1, le=3600)]
Outcome = Literal[
    "APPROVED",
    "REJECTED",
    "NEED_MORE_EVIDENCE",
    "INVESTIGATION_REQUIRED",
    "HUMAN_ESCALATION",
]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Scope(Record):
    proposal: OperationProposal
    max_uses: Count
    ttl_seconds: Seconds


class Ceiling(Scope):
    max_risk: Risk = "R2"
    allow_irreversible: bool = False


class AutonomyPolicy(Record):
    version: Text
    ceilings: Annotated[tuple[Ceiling, ...], Field(max_length=16)] = ()
    allow_r3: bool = False
    evidence_max_age: Seconds = 300
    snapshot_max_age: Seconds = 90
    challenge_ttl: Seconds = 120
    trusted_sources: tuple[tuple[str, str], ...] = ()


class InitialDemand(Record):
    repair_plan_id: UUID
    target_environment: Text
    requested_operations: Annotated[list[Scope], Field(max_length=16)]
    incident: Text
    diagnosis: Text
    repair_plan: Text
    key_claims: Annotated[list[Text], Field(max_length=10)]
    direct_changes: Annotated[list[Effect], Field(max_length=32)]
    expected_downstream_effects: Annotated[list[Effect], Field(max_length=32)]
    allowed_side_effects: Annotated[list[Effect], Field(max_length=32)]
    required_preconditions: Annotated[list[Text], Field(max_length=16)]
    expected_outcomes: Annotated[list[Text], Field(max_length=16)]
    risk_rationale: Text
    evidence_refs: Refs
    alternatives: Annotated[list[Text], Field(max_length=10)]


class SnapshotInput(Record):
    capture: PreflightCapture | None = None
    capture_artifact_id: UUID | None = None
    environment_id: Text
    reference: Text
    # Produced by trusted Runtime preflight, never copied from an agent proposal.
    preflight_fingerprints: Annotated[list[str], Field(max_length=32)]
    recoverable: bool
    pending_operations: Annotated[list[UUID], Field(max_length=32)] = Field(
        default_factory=list
    )
    conflicts: Annotated[list[Text], Field(max_length=10)] = Field(default_factory=list)
    revoked_evidence: Refs = Field(default_factory=list)
    # Trusted read-side projection from existing execution records.
    execution: dict[str, JsonValue] = Field(default_factory=dict)


class Snapshot(SnapshotInput):
    clock_epoch: int | None = None
    snapshot_id: UUID
    recorded_at: AwareDatetime


class Attempt(Record):
    attempt_id: UUID
    proposal: OperationProposal
    rationale: Text | None = None
    evidence_refs: Refs = Field(default_factory=list)


class InvestigationRequest(Record):
    checks: Annotated[list[Text], Field(min_length=1, max_length=10)]
    evidence_refs: Refs = Field(default_factory=list)


class Review(Record):
    event_finding: Finding | None = None
    request_id: UUID
    challenge_id: UUID
    technical_assessment: Literal["SUPPORTED", "NOT_SUPPORTED", "INSUFFICIENT"]
    original_diagnosis_still_valid: bool | None
    necessity_rationale: Text
    evidence_refs: Refs = Field(default_factory=list)
    counter_evidence_refs: Refs = Field(default_factory=list)
    contradictions: Annotated[list[Text], Field(max_length=10)] = Field(
        default_factory=list
    )
    missing_evidence: Annotated[list[Text], Field(max_length=10)] = Field(
        default_factory=list
    )
    safer_alternatives: Annotated[list[Text], Field(max_length=10)] = Field(
        default_factory=list
    )
    minimum_scope: Scope | None = None
    expected_effects: Annotated[list[Text], Field(max_length=16)] = Field(
        default_factory=list
    )
    recommended_preconditions: Annotated[list[Text], Field(max_length=16)] = Field(
        default_factory=list
    )
    investigation_request: InvestigationRequest | None = None
    limitations: Annotated[list[Text], Field(max_length=10)] = Field(
        default_factory=list
    )


class Result(Record):
    clock_sample_id: UUID | None = None
    outcome: Outcome
    reason: str
    boundary_version: int
    request_id: UUID | None = None
    challenge_id: UUID | None = None
    grant_id: UUID | None = None
    replayed: bool = False
    event_investigation_request: EvidenceRequest | None = None
    investigation_request: InvestigationRequest | None = None


class Challenge(Record):
    request_id: UUID
    challenge_id: UUID
    task_id: UUID
    repair_principal: Principal
    boundary_version: int
    snapshot_id: UUID
    snapshot_reference: str
    policy_version: str
    configuration_hash: str
    authority: AuthorityDecision
    fingerprint: str
    expires_at: AwareDatetime
    attempt: Attempt
    violation: str
    routed_event_review_ref: UUID | None = None
    finding_artifacts: dict[UUID, str] = Field(default_factory=dict)
    status: Literal["PENDING", "REVIEWING", "FINAL"] = "PENDING"
    result: Result | None = None


class Grant(Record):
    snapshot_id: UUID | None = None
    clock_epoch: int | None = None
    grant_id: UUID
    task_id: UUID
    repair_principal: Principal
    request_id: UUID | None
    challenge_id: UUID | None
    scope: Scope
    fingerprint: str
    policy_version: str
    configuration_hash: str
    effect_contract_version: str
    authority_hash: str
    evidence_refs: Annotated[list[UUID], Field(max_length=72)]
    review_ref: UUID | None
    decision_ref: UUID
    boundary_version: int
    valid_from: AwareDatetime
    expires_at: AwareDatetime
    used: int = 0
    status: Literal["ACTIVE", "EXPIRED", "REVOKED"] = "ACTIVE"


class AttemptRecord(Record):
    fingerprint: str
    result: Result


class PermissionState(Record):
    investigator: Principal
    repair: Principal
    snapshot: Snapshot | None = None
    invalidated_snapshot_id: UUID | None = None
    finding_attestation: Attestation | None = None
    reinvestigate_fingerprint: str | None = None
    initial: InitialDemand | None = None
    initial_result: Result | None = None
    initial_snapshot_id: UUID | None = None
    boundary_version: int = 0
    sequence: int = 0
    challenges: dict[UUID, Challenge] = Field(default_factory=dict)
    grants: dict[UUID, Grant] = Field(default_factory=dict)
    attempts: dict[UUID, AttemptRecord] = Field(default_factory=dict)
