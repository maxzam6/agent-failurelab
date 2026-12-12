"""Authoritative reads of the isolated Sandbox operation ledger."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, JsonValue, ValidationError
from sqlalchemy import and_, or_, select
from sqlalchemy.engine import RowMapping
from sqlalchemy.orm import Session

from runtime.read_receipt import Digest, source_digest
from sandbox.events import DEPLOYMENT
from sandbox.models import change_events, deployments, operations, services
from sandbox.operations import OperationRequest


class DeploymentState(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    deployment_id: str
    version: str
    generation: int


class CommittedReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    attempt_id: UUID
    committed_at: AwareDatetime
    effect: Literal["DEPLOYMENT_SWITCHED"]
    before: DeploymentState
    after: DeploymentState


class CanaryState(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    collection_enabled: bool
    generation: int
    pause_reason: str


class CanaryReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")
    attempt_id: UUID
    committed_at: AwareDatetime
    effect: Literal["CANARY_COLLECTION_CHANGED"]
    before: CanaryState
    after: CanaryState


class NoEffectReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    closed_at: AwareDatetime
    reason: Literal[
        "DEADLINE_EXPIRED",
        "STALE_OR_INELIGIBLE_DEPLOYMENT",
        "STALE_OR_INELIGIBLE_CANARY",
    ]


class ExecutionEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    verdict: Literal["SUCCEEDED", "FAILED", "NOT_EXECUTED", "UNKNOWN"]
    reason: str
    operation_id: UUID | None = None
    operation_state: str | None = None
    receipt_digest: Digest | None = None
    change_event_ids: tuple[UUID, ...] = ()
    observed_deployment: DeploymentState | None = None
    completed_at: AwareDatetime | None = None


def _same(left: JsonValue, right: JsonValue) -> bool:
    return source_digest(left) == source_digest(right)


def inspect_operation(
    session: Session, request: OperationRequest, *, accepted_at: datetime
) -> ExecutionEvidence:
    """Inspect while holding the same resource lock as the Sandbox writer."""
    service = (
        session.execute(
            select(services)
            .where(services.c.service_id == request.resource_id)
            .with_for_update()
        )
        .mappings()
        .one_or_none()
    )
    versions = {
        row["deployment_id"]: row
        for row in session.execute(
            select(deployments)
            .where(deployments.c.service_id == request.resource_id)
            .order_by(deployments.c.deployment_id)
            .with_for_update()
        ).mappings()
    }
    live = versions.get(service["current_deployment_id"]) if service else None
    observed = (
        DeploymentState(
            deployment_id=live["deployment_id"],
            version=live["version"],
            generation=service["generation"],
        )
        if live and service
        else None
    )
    before = DeploymentState(
        deployment_id="consumer-v2",
        version=request.expected_current_version,
        generation=request.expected_generation,
    )
    after = DeploymentState(
        deployment_id="consumer-v1",
        version=request.target_version,
        generation=request.expected_generation + 1,
    )
    active = [key for key, value in versions.items() if value["status"] == "ACTIVE"]

    rows = (
        session.execute(
            select(operations).where(
                or_(
                    operations.c.operation_id == request.operation_id,
                    operations.c.idempotency_key == request.idempotency_key,
                )
            )
        )
        .mappings()
        .all()
    )
    # Include misbound or unlinked changes since admission. Only one change can
    # account for the approved transition and there must be none for a retry.
    events = (
        session.execute(
            select(change_events)
            .where(
                or_(
                    change_events.c.operation_id == request.operation_id,
                    change_events.c.attempt_id == request.attempt_id,
                    and_(
                        change_events.c.resource_type == DEPLOYMENT[0],
                        change_events.c.resource_id == request.resource_id,
                        change_events.c.occurred_at >= accepted_at,
                    ),
                )
            )
            .order_by(change_events.c.sequence)
            .limit(2)
        )
        .mappings()
        .all()
    )
    evidence = ExecutionEvidence(
        verdict="UNKNOWN",
        reason="SANDBOX_OPERATION_UNVERIFIED",
        change_event_ids=tuple(event["event_id"] for event in events),
        observed_deployment=observed,
    )

    def initial_state() -> bool:
        return (
            observed == before
            and active == [before.deployment_id]
            and after.deployment_id in versions
            and versions[after.deployment_id]["version"] == after.version
            and versions[after.deployment_id]["status"] == "SUPERSEDED"
        )

    if not rows:
        if not events and initial_state():
            return evidence.model_copy(
                update={"verdict": "NOT_EXECUTED", "reason": "AUTHORITATIVE_NO_EFFECT"}
            )
        return evidence.model_copy(
            update={"reason": "SANDBOX_EFFECT_WITHOUT_OPERATION"}
        )
    if len(rows) != 1:
        return evidence.model_copy(
            update={"reason": "SANDBOX_OPERATION_IDENTITY_CONFLICT"}
        )
    [operation] = rows
    receipt = operation["receipt"]
    evidence = evidence.model_copy(
        update={
            "operation_id": operation["operation_id"],
            "operation_state": operation["state"],
            "receipt_digest": source_digest(receipt) if receipt is not None else None,
        }
    )
    if (
        operation["operation_id"] != request.operation_id
        or operation["idempotency_key"] != request.idempotency_key
        or operation["deadline"] != request.deadline
        or operation["payload_hash"] != request.payload_hash
        or not _same(operation["request"], request.business().model_dump(mode="json"))
        or not accepted_at <= operation["accepted_at"] < request.deadline
    ):
        return evidence.model_copy(
            update={"reason": "SANDBOX_OPERATION_BINDING_MISMATCH"}
        )
    if receipt is None:
        return evidence.model_copy(update={"reason": "SANDBOX_RECEIPT_MISSING"})
    try:
        if operation["state"] == "CLOSED_NO_EFFECT":
            closed = NoEffectReceipt.model_validate(receipt)
            if (
                not events
                and initial_state()
                and operation["accepted_at"] <= closed.closed_at
            ):
                return evidence.model_copy(
                    update={
                        "verdict": "FAILED",
                        "reason": closed.reason,
                        "completed_at": closed.closed_at,
                    }
                )
            return evidence.model_copy(
                update={"reason": "SANDBOX_NO_EFFECT_UNVERIFIED"}
            )
        if operation["state"] != "COMMITTED":
            return evidence
        committed = CommittedReceipt.model_validate(receipt)
    except ValidationError:
        return evidence.model_copy(update={"reason": "SANDBOX_RECEIPT_INVALID"})
    if (
        committed.attempt_id != request.attempt_id
        or committed.before != before
        or committed.after != after
        or operation["accepted_at"] > committed.committed_at
    ):
        return evidence.model_copy(
            update={"reason": "SANDBOX_RECEIPT_BINDING_MISMATCH"}
        )
    if len(events) != 1 or not _matches_change(events[0], request, committed):
        return evidence.model_copy(update={"reason": "SANDBOX_CHANGE_EVENT_UNVERIFIED"})
    if (
        observed != after
        or active != [after.deployment_id]
        or before.deployment_id not in versions
        or versions[before.deployment_id]["version"] != before.version
        or versions[before.deployment_id]["status"] != "SUPERSEDED"
    ):
        return evidence.model_copy(update={"reason": "SANDBOX_DEPLOYMENT_INCONSISTENT"})
    return evidence.model_copy(
        update={
            "verdict": "SUCCEEDED",
            "reason": "SANDBOX_COMMIT_VERIFIED",
            "completed_at": committed.committed_at,
        }
    )


def _matches_change(
    event: RowMapping, request: OperationRequest, receipt: CommittedReceipt
) -> bool:
    return (
        event["operation_id"] == request.operation_id
        and event["attempt_id"] == request.attempt_id
        and (event["resource_type"], event["resource_id"], event["event_type"])
        == DEPLOYMENT
        and event["source"] == "sandbox.operations"
        and event["schema_version"] == 1
        and event["causation_id"] is None
        and event["occurred_at"] >= receipt.committed_at
        and event["changed_fields"] == ["deployment_id", "generation", "version"]
        and _same(event["before_state"], receipt.before.model_dump(mode="json"))
        and _same(event["after_state"], receipt.after.model_dump(mode="json"))
    )
