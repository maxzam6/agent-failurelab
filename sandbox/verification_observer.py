"""Read-only evidence collection for independent recovery verification."""

from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from runtime.authority import ResourceIdentity
from runtime.preflight_capture import PreflightCapture, ResourceState
from runtime.preflight_review import Event
from runtime.read_receipt import source_digest
from sandbox.diagnostic_canary import CANARY_STATE, samples
from sandbox.events import DEPLOYMENT
from sandbox.models import (
    change_event_counter,
    deployments,
    operations,
    sandbox_fixture,
)
from sandbox.preflight import _coverage, _coverage_digest, _deployments, _resource_state
from sandbox.preflight_review import _read_window


class OperationObservation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    operation_id: UUID
    idempotency_key: str
    payload_hash: str
    request: dict[str, JsonValue]
    accepted_at: AwareDatetime
    deadline: AwareDatetime
    state: str
    receipt: dict[str, JsonValue] | None


class Observation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    environment_id: str
    event_cursor: int
    coverage_digest: str
    states: tuple[ResourceState, ...]
    active_deployments: tuple[str, ...]
    operations: tuple[OperationObservation, ...]
    events: tuple[Event, ...]
    problem: str | None = None
    canary_operation_sampled: bool | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    def digest(self) -> str:
        return source_digest(self.model_dump(mode="json"))


def observe(
    session: Session,
    capture: PreflightCapture,
    execution_id: UUID,
    params: dict[str, JsonValue],
) -> Observation:
    """Read existing Sandbox observations at a single caller-owned MVCC snapshot."""
    environment = session.execute(select(sandbox_fixture.c.environment_id)).scalar_one()
    high = session.execute(select(change_event_counter.c.last_sequence)).scalar_one()
    needed = {
        (row.resource.resource_type, row.resource.resource_id): row.resource
        for row in capture.resource_states
    }
    coverage = _coverage(session, needed)
    states = []
    for key, resource in sorted(needed.items()):
        if key == DEPLOYMENT[:2]:
            state, generation, _ = _deployments(session, params)
            value = {**state, "generation": generation}
        else:
            value, _ = _resource_state(session, key)
        states.append(ResourceState(resource=resource, state=value))
    active = session.scalars(
        select(deployments.c.deployment_id)
        .where(
            deployments.c.service_id == capture.target.resource_id,
            deployments.c.status == "ACTIVE",
        )
        .order_by(deployments.c.deployment_id)
    ).all()
    rows = (
        session.execute(
            select(operations)
            .where(
                or_(
                    operations.c.operation_id == execution_id,
                    operations.c.idempotency_key == str(execution_id),
                    operations.c.accepted_at >= capture.capture_time.mvcc_read_at,
                )
            )
            .order_by(operations.c.operation_id)
            .limit(129)
        )
        .mappings()
        .all()
    )
    events, _, read_failure = _read_window(session, capture.event_cursor, high)
    coverage_digest = _coverage_digest(coverage)
    problem = read_failure
    if environment != capture.environment_id:
        problem = "SANDBOX_ENVIRONMENT_MISMATCH"
    elif coverage_digest != capture.coverage_digest or any(
        row.coverage_status != "COMPLETE_WITHIN_CONTRACT" for row in coverage
    ):
        problem = "SANDBOX_COVERAGE_UNVERIFIED"
    elif len(rows) > 128:
        problem = "OPERATION_WINDOW_EXHAUSTED"
    canary_operation_sampled = None
    if (capture.target.resource_type, capture.target.resource_id) == CANARY_STATE[:2]:
        canary_operation_sampled = (
            session.scalar(
                select(samples.c.sample_id).where(samples.c.sample_id == execution_id)
            )
            == execution_id
        )
    return Observation(
        environment_id=environment,
        canary_operation_sampled=canary_operation_sampled,
        event_cursor=high,
        coverage_digest=coverage_digest,
        states=tuple(states),
        active_deployments=tuple(active),
        events=tuple(events),
        operations=tuple(
            OperationObservation.model_validate(dict(row)) for row in rows
        ),
        problem=problem,
    )


def resource_key(resource: ResourceIdentity) -> tuple[str, str]:
    return resource.resource_type, resource.resource_id
