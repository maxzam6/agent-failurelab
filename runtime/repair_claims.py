"""Claim-scoped input and audit records for deterministic Repair adjudication."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    model_validator,
)

from runtime.read_receipt import Digest, source_digest

CLAIM_RECEIPT_PURPOSE = "REPAIR_CLAIM"
CLAIM_ADJUDICATION_EVENT = "REPAIR_CLAIMS_ADJUDICATED"
CLAIM_POLICY = "consumer-rollback-claims-v1"
Verdict = Literal["SUPPORTED", "CONTRADICTED", "INSUFFICIENT", "UNRESOLVED"]
Predicate = Literal[
    "BROKER_SCHEMA_VALID", "V1_ACCEPTS_V2_REJECTS", "V2_SOLE_ROOT_CAUSE", "OTHER"
]
REQUIRED_PREDICATES: tuple[Predicate, ...] = (
    "BROKER_SCHEMA_VALID",
    "V1_ACCEPTS_V2_REJECTS",
)
CLAIM_STATEMENTS: dict[Predicate, str] = {
    "BROKER_SCHEMA_VALID": "The scoped Broker record satisfies the common Broker schema.",
    "V1_ACCEPTS_V2_REJECTS": "Consumer v1 accepts and v2 rejects the scoped Broker record.",
    "V2_SOLE_ROOT_CAUSE": "The v2 parser is the sole root cause of the stalled record.",
}


class ClaimRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class RepairClaim(ClaimRecord):
    claim_id: UUID
    finding_id: UUID
    predicate: Predicate
    statement: Annotated[
        str,
        Field(
            min_length=1,
            max_length=800,
            pattern=r"\S",
            description="For a registered predicate use its exact statement. "
            + repr(CLAIM_STATEMENTS),
        ),
    ]

    @model_validator(mode="after")
    def registered_statement(self) -> "RepairClaim":
        registered = CLAIM_STATEMENTS.get(self.predicate)
        if registered is not None and self.statement != registered:
            raise ValueError(
                "Use the registered statement for a deterministic predicate"
            )
        return self

    @property
    def version(self) -> str:
        return source_digest(self.model_dump(mode="json", exclude={"claim_id"}))


class ClaimCitation(ClaimRecord):
    claim_id: UUID
    artifact_id: UUID
    receipt_id: UUID
    pointer: Annotated[str, Field(min_length=1, max_length=180, pattern=r"^/")]


class UsedCitation(ClaimRecord):
    citation: ClaimCitation
    artifact_digest: Digest
    provenance_artifact_id: UUID
    provenance_digest: Digest
    record_digest: Digest
    evidence_version: str
    receipt_projection_version: str


class ClaimVerdict(ClaimRecord):
    claim: RepairClaim
    claim_version: Digest
    verdict: Verdict
    reason: str
    used: list[UsedCitation] = Field(default_factory=list)


class ClaimAdjudication(ClaimRecord):
    adjudicator: Literal["DETERMINISTIC"] = "DETERMINISTIC"
    policy_version: Literal["consumer-rollback-claims-v1"] = CLAIM_POLICY
    report_artifact_id: UUID
    investigation_execution_id: UUID
    operation_fingerprint: Digest
    ledger_revision: Annotated[int, Field(ge=0, strict=True)]
    results: list[ClaimVerdict]


class ClaimAuditEvent(ClaimRecord):
    event_id: UUID
    occurred_at: AwareDatetime
    data: dict[str, JsonValue]
