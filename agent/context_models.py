"""Fixed read needs and sanitized feedback for the future orchestrator."""

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from runtime.result_store import ActionLedger, ActionStatus, Artifact, ResultBlock

MAX_NEEDS = 8
MAX_REFS = 50
MAX_REQUEST_GENERATIONS = 3


class NeedType(StrEnum):
    ACTION_STATUS = "ACTION_STATUS"
    CURRENT_LEDGER = "CURRENT_LEDGER"
    EXECUTION_HISTORY = "EXECUTION_HISTORY"
    ARTIFACTS = "ARTIFACTS"


class FreshnessRequirement(StrEnum):
    CURRENT = "CURRENT"
    RECENT = "RECENT"
    HISTORICAL = "HISTORICAL"
    LATEST_AVAILABLE = "LATEST_AVAILABLE"


class FreshnessStatus(StrEnum):
    SATISFIED = "SATISFIED"
    STALE = "STALE"
    UNVERIFIED = "UNVERIFIED"


class FreshnessAssessment(BaseModel):
    effective_requirements: tuple[FreshnessRequirement, ...]
    status: FreshnessStatus
    reason: str
    data_as_of: datetime | None = None
    recent_window_seconds: float | None = None
    requires_execution_time_verification: bool = False


class ContextRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    need_type: NeedType
    purpose: Annotated[str, Field(strict=True, min_length=1, max_length=300)]
    freshness_requirement: FreshnessRequirement = FreshnessRequirement.LATEST_AVAILABLE
    execution_id: UUID | None = None
    artifact_refs: Annotated[tuple[UUID, ...], Field(max_length=MAX_REFS)] = ()
    min_ledger_revision: Annotated[int, Field(strict=True, ge=0)] | None = None

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        if not self.purpose.strip():
            raise ValueError("purpose must be nonblank")
        if self.need_type == NeedType.ARTIFACTS:
            if not self.artifact_refs or len(set(self.artifact_refs)) != len(
                self.artifact_refs
            ):
                raise ValueError("ARTIFACTS requires distinct artifact_refs")
        elif self.artifact_refs:
            raise ValueError("artifact_refs applies only to ARTIFACTS")
        if self.execution_id is not None and self.need_type not in {
            NeedType.EXECUTION_HISTORY,
            NeedType.ARTIFACTS,
        }:
            raise ValueError(
                "execution_id applies only to EXECUTION_HISTORY or ARTIFACTS"
            )
        if (
            self.min_ledger_revision is not None
            and self.need_type != NeedType.CURRENT_LEDGER
        ):
            raise ValueError("min_ledger_revision applies only to CURRENT_LEDGER")
        return self


class ContextScope(BaseModel):
    """Trusted call-site input. Keep this model out of the LLM request schema."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    execution_id: UUID | None


class ContextStatus(StrEnum):
    FOUND = "FOUND"
    NOT_FOUND = "NOT_FOUND"
    INCOMPLETE = "INCOMPLETE"


class ActionStatusView(BaseModel):
    status: ActionStatus
    status_summary: str | None
    latest_execution_id: UUID | None
    snapshot_updated_at: datetime | None


ContextContent = (
    ActionStatusView
    | ActionLedger
    | tuple[ResultBlock, ...]
    | tuple[Artifact, ...]
    | None
)


class ContextItem(BaseModel):
    need_type: NeedType
    status: ContextStatus
    content: ContextContent
    source_refs: tuple[UUID, ...]
    observed_at: datetime
    revision: int | None = None
    freshness_requirement: FreshnessRequirement
    freshness_assessment: FreshnessAssessment


class ContextBundle(BaseModel):
    """Ephemeral observations. Item timestamps are independent."""

    scope: ContextScope
    generated_at: datetime
    items: tuple[ContextItem, ...]


class ValidationIssue(BaseModel):
    field: str
    rule: str
    message: str


class ValidationFeedback(BaseModel):
    code: Literal["REQUEST_INVALID"] = "REQUEST_INVALID"
    generation: Annotated[int, Field(ge=1, le=MAX_REQUEST_GENERATIONS, strict=True)]
    remaining_corrections: Annotated[int, Field(ge=0, le=MAX_REQUEST_GENERATIONS - 1)]
    issues: tuple[ValidationIssue, ...]


class ContextError(Exception):
    code = "CONTEXT_ERROR"

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"{self.code}: {reason}")


class ContextRequestValidationError(ContextError):
    code = "REQUEST_INVALID"

    def __init__(self, feedback: ValidationFeedback) -> None:
        self.feedback = feedback
        super().__init__("schema_validation")


class ContextPermissionError(ContextError):
    code = "CONTEXT_PERMISSION_DENIED"


class ContextReferenceError(ContextError):
    code = "CONTEXT_REFERENCE_INVALID"


class ContextDataIntegrityError(ContextError):
    code = "CONTEXT_DATA_INTEGRITY"


class ContextUnavailableError(ContextError):
    code = "CONTEXT_UNAVAILABLE"

    def __init__(self, *, reason: str, attempts: int) -> None:
        self.attempts = attempts
        super().__init__(reason)


def validate_request(value: object, *, generation: int = 1) -> ContextRequest:
    """Validate once. The orchestrator owns multiple generations and the budget."""
    if type(generation) is not int or not 1 <= generation <= MAX_REQUEST_GENERATIONS:
        raise ValueError("generation outside the request correction budget")
    try:
        return ContextRequest.model_validate(value)
    except ValidationError as exc:
        issues = []
        for error in exc.errors(
            include_input=False, include_context=False, include_url=False
        ):
            location = error["loc"]
            field = (
                str(location[0])
                if location and location[0] in ContextRequest.model_fields
                else "request"
            )
            rule = error["type"]
            # Model-level validators above supply fixed, data-independent messages.
            if not location and rule == "value_error":
                message = error["msg"]
            elif rule == "extra_forbidden":
                message = "Remove undeclared fields."
            elif rule == "missing":
                message = "Supply this required field."
            elif rule == "enum" and field == "freshness_requirement":
                message = "Choose CURRENT, RECENT, HISTORICAL, or LATEST_AVAILABLE."
            elif rule == "enum":
                message = "Choose ACTION_STATUS, CURRENT_LEDGER, EXECUTION_HISTORY, or ARTIFACTS."
            elif rule.startswith("uuid"):
                message = "Use a valid UUID."
            else:
                message = "Use the declared type and constraints for this field."
            issues.append(ValidationIssue(field=field, rule=rule, message=message))
        raise ContextRequestValidationError(
            ValidationFeedback(
                generation=generation,
                remaining_corrections=MAX_REQUEST_GENERATIONS - generation,
                issues=tuple(issues[:16]),
            )
        ) from None
