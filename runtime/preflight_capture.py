"""Receipt for a trusted, consistent Sandbox observation."""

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

from runtime.authority import Coverage, ResourceIdentity

Position = Annotated[int, Field(ge=0, strict=True)]


class CaptureRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ResourceState(CaptureRecord):
    resource: ResourceIdentity
    state: dict[str, JsonValue]


class ResourceGeneration(CaptureRecord):
    resource: ResourceIdentity
    generation: Position


class ResourceCoverage(CaptureRecord):
    resource: ResourceIdentity
    coverage_status: Coverage
    supported_event_types: tuple[str, ...]
    observation_source: str
    last_event_sequence: Position | None


class ObservedOperation(CaptureRecord):
    operation_id: UUID
    resource: ResourceIdentity
    payload_hash: str | None = None
    stored_state: Literal["RESERVED", "COMMITTED", "CLOSED_NO_EFFECT"]
    status: Literal["RESERVED", "COMMITTED", "CLOSED_NO_EFFECT", "UNKNOWN"]
    accepted_at: AwareDatetime
    deadline: AwareDatetime


class CaptureTime(CaptureRecord):
    # The first and last samples come from independent Runtime Clock transactions.
    started_at: AwareDatetime
    mvcc_read_at: AwareDatetime
    finished_at: AwareDatetime

    @model_validator(mode="after")
    def check_order(self):
        if not self.started_at <= self.mvcc_read_at <= self.finished_at:
            raise ValueError("MVCC read is outside the trusted clock bracket")
        return self


class PreflightCapture(CaptureRecord):
    capture_schema_version: Literal["preflight-capture-1"] = "preflight-capture-1"
    capture_ref: UUID
    task_id: UUID
    environment_id: str
    operation_fingerprint: str
    target: ResourceIdentity
    contract_id: str
    contract_version: str
    resource_states: tuple[ResourceState, ...]
    resource_generations: tuple[ResourceGeneration, ...]
    deployment_eligible: bool
    event_cursor: Position
    observation_coverage: tuple[ResourceCoverage, ...]
    coverage_digest: str
    relevant_operations: tuple[ObservedOperation, ...]
    clock_sample_id: UUID
    clock_end_sample_id: UUID
    clock_epoch: Position
    capture_time: CaptureTime

    @property
    def unresolved_operations(self) -> list[UUID]:
        return [
            row.operation_id
            for row in self.relevant_operations
            if row.status in {"RESERVED", "UNKNOWN"}
        ]

    @property
    def target_generation(self) -> int:
        return next(
            row.generation
            for row in self.resource_generations
            if row.resource == self.target
        )
