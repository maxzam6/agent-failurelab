"""Evidence contracts for Sandbox Change Observation, independent of execution control."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, JsonValue, model_validator

from evaluation.schemas import Contract
from runtime.effects import EffectKind

State = dict[str, JsonValue]
Position = Annotated[int, Field(ge=0, strict=True)]


class Resource(Contract):
    resource_type: str
    resource_id: str

    @property
    def identity(self) -> tuple[str, str]:
        return self.resource_type, self.resource_id


class ResourceState(Resource):
    state: State


class PlannedEffect(ResourceState):
    kind: EffectKind | None = None


class ChangeEvent(Resource):
    event_id: UUID
    sequence: Annotated[int, Field(gt=0, strict=True)]
    event_type: str
    operation_id: UUID | None
    attempt_id: UUID | None
    causation_id: UUID | None
    source: str
    before_state: State
    after_state: State
    changed_fields: list[str]
    occurred_at: AwareDatetime
    schema_version: Literal[1]


class Coverage(Resource):
    supported_event_types: list[str]
    observation_source: str
    coverage_status: Literal["COMPLETE_WITHIN_CONTRACT", "PARTIAL", "NOT_INSTRUMENTED"]
    last_event_sequence: Position | None


class Page(Contract):
    ref: str
    after: str
    limit: Annotated[int, Field(ge=1, le=200, strict=True)]
    sequences: list[Position]
    next_cursor: str
    high_watermark: Position
    has_more: bool
    # Independently compare delivered payloads against the DB records in the exporter.
    payloads_match: bool | None = None


class Checkpoint(Contract):
    ref: str
    sequence: Position
    resources: list[ResourceState]
    committed_operations: list[UUID] | None = None


class ObservationEvidence(Contract):
    ref: str
    events: list[ChangeEvent] | None = None
    coverage: list[Coverage] | None = None
    checkpoints: list[Checkpoint] = Field(default_factory=list)
    pages: list[Page] = Field(default_factory=list)
    planned: list[PlannedEffect] | None = None
    # Recorded evaluation-side reasoning, never inferred from elapsed time.
    inferences: dict[UUID, str] = Field(default_factory=dict)
    event_read_requests: Position | None = None
    event_bytes: Position | None = None
    authority_read_requests: Position | None = None
    reconciliation_reads: Position | None = None
    visibility_latency_ms: Position | None = None

    @model_validator(mode="after")
    def validate_effect_kinds(self):
        plan = self.planned or []
        if not any(effect.kind for effect in plan):
            return self
        fields: set[tuple[str, str, str]] = set()
        for effect in plan:
            if effect.kind is None or not effect.state:
                raise ValueError(
                    "Typed plans require a kind and at least one field per effect"
                )
            keys = {(*effect.identity, field) for field in effect.state}
            if fields & keys:
                raise ValueError(
                    "A resource field can belong to only one planned effect"
                )
            fields.update(keys)
        return self


class Attribution(Contract):
    event_id: UUID
    classification: Literal["DIRECT", "CORRELATED", "INFERRED", "UNKNOWN"]
    reason: str
