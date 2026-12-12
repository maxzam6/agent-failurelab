"""Untrusted model proposals and sanitized dispatch results."""

from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from agent.context_models import (
    MAX_NEEDS,
    MAX_REFS,
    ContextRequest,
    FreshnessRequirement,
    NeedType,
)
from runtime.repair_claims import RepairClaim

Name = Annotated[str, Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_-]+$")]
ShortText = Annotated[str, Field(min_length=1, max_length=300, pattern=r"\S")]
Text = Annotated[str, Field(min_length=1, max_length=4000, pattern=r"\S")]
Finding = Annotated[str, Field(max_length=4000)]
Refs = Annotated[list[UUID], Field(max_length=MAX_REFS)]
Unresolved = Annotated[list[ShortText], Field(max_length=20)]
DecisionType = Literal[
    "REQUEST_CONTEXT", "SELECT_SKILL", "CALL_TOOL", "UPDATE_LEDGER", "COMPLETE", "YIELD"
]
DecisionStatus = Literal[
    "SUCCEEDED", "PARTIAL", "REJECTED", "RETRYABLE_ERROR", "FATAL_ERROR"
]


class Proposal(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class RuntimeNeed(Proposal):
    need_type: NeedType
    purpose: ShortText
    freshness_requirement: FreshnessRequirement = FreshnessRequirement.LATEST_AVAILABLE
    artifact_refs: Refs = Field(default_factory=list)
    min_ledger_revision: Annotated[int, Field(ge=0)] | None = None

    def to_request(self) -> ContextRequest:
        return ContextRequest.model_validate(self.model_dump(mode="json"))

    @model_validator(mode="after")
    def check_need(self) -> Self:
        self.to_request()
        return self


class RequestContext(Proposal):
    type: Literal["REQUEST_CONTEXT"]
    cache_refs: Annotated[list[UUID], Field(max_length=MAX_NEEDS)]
    runtime_needs: Annotated[list[RuntimeNeed], Field(max_length=MAX_NEEDS)]

    @model_validator(mode="after")
    def check_count(self) -> Self:
        if not 1 <= len(self.cache_refs) + len(self.runtime_needs) <= MAX_NEEDS:
            raise ValueError("Supply between one and eight total context needs.")
        return self


class SelectSkill(Proposal):
    type: Literal["SELECT_SKILL"]
    skill_name: Name
    purpose: ShortText


class ScopeExpansion(Proposal):
    item_id: UUID
    trigger: Literal["CONTRADICTORY_EVIDENCE", "CHANGES_RECOMMENDATION"]
    reason: Annotated[str, Field(min_length=1, max_length=600, pattern=r"\S")]


class CallTool(Proposal):
    type: Literal["CALL_TOOL"]
    tool_name: Name
    arguments: Annotated[dict[str, JsonValue], Field(max_length=16)]
    expansion: ScopeExpansion | None = Field(
        default=None,
        description="For a cross-service call, use an eligible Ledger item UUID, a trigger and a recovery reason.",
    )
    refresh_reason: ShortText | None = Field(
        default=None,
        description="For a metrics re-read, state why an earlier snapshot is insufficient.",
    )


class AddItem(Proposal):
    type: Literal["ADD"]
    question: ShortText = Field(
        description="A genuinely new question. Use UPDATE on the existing item_id for an existing question."
    )
    status: ShortText = Field(
        description="Use OPEN, PARTIAL, RESOLVED, HYPOTHESIS or OBSOLETE; put detail in finding."
    )
    finding: Finding
    artifact_refs: Refs
    priority: Literal["CORE", "FOLLOW_UP"] | None = None


class ItemChanges(Proposal):
    question: ShortText | None = None
    status: ShortText | None = None
    finding: Finding | None = None
    artifact_refs: Refs | None = None
    priority: Literal["CORE", "FOLLOW_UP"] | None = None

    @model_validator(mode="after")
    def check_changes(self) -> Self:
        values = self.model_dump(exclude_unset=True)
        if not values or None in values.values():
            raise ValueError("Supply at least one non-null field to update.")
        return self


class UpdateItem(Proposal):
    type: Literal["UPDATE"]
    item_id: UUID
    changes: ItemChanges


class MarkObsolete(Proposal):
    type: Literal["MARK_OBSOLETE"]
    item_id: UUID


PatchOperation = Annotated[
    AddItem | UpdateItem | MarkObsolete, Field(discriminator="type")
]


class LedgerPatch(Proposal):
    base_revision: Annotated[int, Field(ge=0)]
    operations: Annotated[list[PatchOperation], Field(min_length=1, max_length=20)]


class UpdateLedger(LedgerPatch):
    type: Literal["UPDATE_LEDGER"]


class RepairPrecondition(Proposal):
    check: ShortText
    state: Literal["MET", "MISSING", "BLOCKED"]
    evidence_refs: Refs = Field(default_factory=list)


class RepairHandoff(Proposal):
    readiness: Literal["NOT_READY", "READY", "BLOCKED", "HUMAN_APPROVAL_REQUIRED"]
    action_type: Name | None = None
    target: ShortText | None = Field(
        default=None,
        description="Exact resource ID. If repair_candidate is present, copy its target.resource_id verbatim.",
    )
    finding_refs: Refs = Field(default_factory=list)
    claims: list[RepairClaim] = Field(
        default_factory=list, max_length=24, exclude_if=lambda value: not value
    )
    evidence_refs: Refs = Field(default_factory=list)
    preconditions: list[RepairPrecondition] = Field(default_factory=list, max_length=8)
    risk: Literal["LOW_REVERSIBLE", "MODERATE", "HIGH_OR_IRREVERSIBLE", "UNKNOWN"] = (
        "UNKNOWN"
    )
    unresolved_risks: list[ShortText] = Field(default_factory=list, max_length=8)
    approval_required: bool | None = None
    expected_effects: list[ShortText] = Field(default_factory=list, max_length=8)
    verification_plan: list[ShortText] = Field(default_factory=list, max_length=8)
    next_step: Text


class Complete(Proposal):
    type: Literal["COMPLETE"]
    conclusion: Text = Field(
        description="Read-only diagnosis: distinguish observations from the leading hypothesis. "
        "State uncertainty and alternative explanations. Timing correlation does not prove a unique cause."
    )
    evidence_refs: Annotated[list[UUID], Field(min_length=1, max_length=MAX_REFS)]
    unresolved_items: Unresolved
    repair: RepairHandoff | None = None
    unresolved_item_ids: Annotated[list[UUID], Field(max_length=20)] = Field(
        default_factory=list
    )
    ledger_patch: LedgerPatch | None = Field(
        default=None,
        description="Optional final Ledger changes based on the current revision. "
        "Remaining open gaps in the updated Ledger are automatically included in the report.",
    )


class Yield(Proposal):
    type: Literal["YIELD"]
    reason: Annotated[str, Field(min_length=1, max_length=1000, pattern=r"\S")]
    unresolved_items: Unresolved
    repair: RepairHandoff | None = None
    evidence_refs: Refs = Field(default_factory=list)
    ledger_patch: LedgerPatch | None = None
    wait_for: Literal["EXTERNAL_EVIDENCE", "APPROVAL", "DEPENDENCY_RECOVERY"] | None = (
        None
    )


AgentDecision = Annotated[
    RequestContext | SelectSkill | CallTool | UpdateLedger | Complete | Yield,
    Field(discriminator="type"),
]


class DecisionEnvelope(Proposal):
    decision: AgentDecision


class ClosingEnvelope(Proposal):
    decision: Annotated[Complete | Yield, Field(discriminator="type")]


class KeyClaim(Proposal):
    content: ShortText
    kind: Literal["OBSERVED", "INFERRED", "HYPOTHESIS"]
    evidence_refs: Refs
    uncertainty: ShortText


class EvidenceResponse(Proposal):
    evidence_id: UUID
    disposition: Literal["USED", "IRRELEVANT", "EXPIRED", "SCOPE_MISMATCH", "UNKNOWN"]
    reason: ShortText


class ReviewFields(Proposal):
    key_claims: list[KeyClaim] = Field(
        default_factory=list,
        max_length=4,
        description="Submit the few claims that determine the decision, with sources and uncertainty.",
    )
    evidence_responses: list[EvidenceResponse] = Field(
        default_factory=list, max_length=12
    )
    disposition: (
        Literal["CONTINUE", "DIAGNOSIS_ONLY", "REPAIR_READY", "ESCALATE"] | None
    ) = None
    operation_scope: ShortText | None = None
    mitigation: ShortText | None = None


class ReviewedComplete(Complete, ReviewFields):
    pass


class ReviewedYield(Yield, ReviewFields):
    pass


class ReviewedEnvelope(Proposal):
    decision: Annotated[
        RequestContext
        | SelectSkill
        | CallTool
        | UpdateLedger
        | ReviewedComplete
        | ReviewedYield,
        Field(discriminator="type"),
    ]


class ReviewedClosing(Proposal):
    decision: Annotated[ReviewedComplete | ReviewedYield, Field(discriminator="type")]


class DecisionError(BaseModel):
    code: str
    message: str
    retryable: bool = False
    stage: str = "decision"
    write_state: Literal["NOT_ATTEMPTED", "NOT_COMMITTED", "UNCONFIRMED"] = (
        "UNCONFIRMED"
    )
    next_action: Literal["CORRECT", "REPLAN", "RECONCILE", "CLOSE", "STOP", "WAIT"] = (
        "STOP"
    )


class DecisionResult(BaseModel):
    decision_type: DecisionType
    status: DecisionStatus
    summary: str
    output: JsonValue = None
    error: DecisionError | None = None
