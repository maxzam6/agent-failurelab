"""Private storage for authorized operations in the isolated Sandbox."""

from datetime import timedelta
from uuid import UUID

from fastapi.encoders import jsonable_encoder
from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from sandbox.diagnostic_canary import (
    CANARY_STATE,
    RESTORE_CANARY_COLLECTION,
    canary,
    canary_eligible,
    collect_sample,
    read_canary,
)
from sandbox.events import DEPLOYMENT, Change, append_changes
from sandbox.models import deployments, operations, sandbox_fixture, services
from sandbox.operations import CanaryOperationRequest, OperationRequest
from sandbox.scenario import CONSUMER

MAX_WINDOW = timedelta(minutes=15)


class OperationRejected(Exception):
    def __init__(self, status_code: int, reason: str) -> None:
        super().__init__(reason)
        self.status_code = status_code
        self.reason = reason


def _clock(session: Session):
    return session.scalar(select(func.clock_timestamp()))


def _operation(session: Session, operation_id: UUID, *, lock=False):
    query = select(operations).where(operations.c.operation_id == operation_id)
    return (
        session.execute(query.with_for_update() if lock else query)
        .mappings()
        .one_or_none()
    )


def _reserve_operation(
    session: Session, request: OperationRequest | CanaryOperationRequest
):
    if isinstance(request, CanaryOperationRequest) and (
        request.business().fingerprint() != request.payload_hash
        or session.scalar(select(sandbox_fixture.c.environment_id))
        != request.environment_id
    ):
        raise OperationRejected(409, "OPERATION_BINDING_CONFLICT")
    match = or_(
        operations.c.operation_id == request.operation_id,
        operations.c.idempotency_key == request.idempotency_key,
    )
    rows = session.execute(select(operations).where(match)).mappings().all()
    if not rows:
        now = _clock(session)
        if request.deadline <= now:
            raise OperationRejected(410, "DEADLINE_EXPIRED")
        if request.deadline > now + MAX_WINDOW:
            raise OperationRejected(422, "DEADLINE_TOO_FAR")
        inserted = session.execute(
            insert(operations)
            .values(
                operation_id=request.operation_id,
                idempotency_key=request.idempotency_key,
                payload_hash=request.payload_hash,
                request=request.business().model_dump(),
                deadline=request.deadline,
                accepted_at=now,
                state="RESERVED",
            )
            .on_conflict_do_nothing()
            .returning(operations.c.operation_id)
        ).scalar_one_or_none()
        if inserted:
            if _clock(session) >= request.deadline:
                raise OperationRejected(410, "DEADLINE_EXPIRED")
            return True
        rows = session.execute(select(operations).where(match)).mappings().all()
    if (
        len(rows) != 1
        or any(
            rows[0][key] != getattr(request, key)
            for key in (
                "operation_id",
                "idempotency_key",
                "payload_hash",
                "deadline",
            )
        )
        or rows[0]["request"] != request.business().model_dump()
    ):
        raise OperationRejected(409, "OPERATION_BINDING_CONFLICT")
    return False


def _change(session: Session, request: OperationRequest):
    service = (
        session.execute(
            select(services).where(services.c.service_id == CONSUMER).with_for_update()
        )
        .mappings()
        .one_or_none()
    )
    candidates = {
        row.deployment_id: row
        for row in session.execute(
            select(deployments)
            .where(
                deployments.c.service_id == CONSUMER,
                deployments.c.deployment_id.in_(("consumer-v1", "consumer-v2")),
            )
            .order_by(deployments.c.deployment_id)
            .with_for_update()
        )
    }
    current, target = candidates.get("consumer-v2"), candidates.get("consumer-v1")
    now = _clock(session)
    if now >= request.deadline:
        return {"reason": "DEADLINE_EXPIRED", "closed_at": now}, False
    if (
        not service
        or not current
        or not target
        or service["generation"] != request.expected_generation
        or service["current_deployment_id"] != current.deployment_id
        or current.version != request.expected_current_version
        or current.status != "ACTIVE"
        or target.version != request.target_version
        or target.status != "SUPERSEDED"
    ):
        return {"reason": "STALE_OR_INELIGIBLE_DEPLOYMENT", "closed_at": now}, False
    session.execute(
        update(deployments)
        .where(deployments.c.deployment_id == current.deployment_id)
        .values(status="SUPERSEDED")
    )
    session.execute(
        update(deployments)
        .where(deployments.c.deployment_id == target.deployment_id)
        .values(status="ACTIVE")
    )
    generation = service["generation"]
    session.execute(
        update(services)
        .where(services.c.service_id == CONSUMER)
        .values(generation=generation + 1, current_deployment_id=target.deployment_id)
    )
    return {
        "attempt_id": request.attempt_id,
        "committed_at": _clock(session),
        "effect": "DEPLOYMENT_SWITCHED",
        "before": {
            "deployment_id": current.deployment_id,
            "version": current.version,
            "generation": generation,
        },
        "after": {
            "deployment_id": target.deployment_id,
            "version": target.version,
            "generation": generation + 1,
        },
    }, True


def _change_canary(session: Session, request: CanaryOperationRequest):
    state = read_canary(session, lock=True)
    enabled = request.action == RESTORE_CANARY_COLLECTION
    now = _clock(session)
    if now >= request.deadline:
        return {"reason": "DEADLINE_EXPIRED", "closed_at": now}, False
    if state is None or not canary_eligible(
        state, operation=request.action, generation=request.expected_generation
    ):
        return {"reason": "STALE_OR_INELIGIBLE_CANARY", "closed_at": now}, False
    before = {
        "collection_enabled": state.collection_enabled,
        "generation": state.generation,
        "pause_reason": state.pause_reason,
    }
    after = {
        "collection_enabled": enabled,
        "generation": state.generation + 1,
        "pause_reason": "NONE" if enabled else "COMPENSATION",
    }
    session.execute(update(canary).where(canary.c.singleton == 1).values(**after))
    if enabled and not collect_sample(session, sample_id=request.operation_id):
        raise RuntimeError("Canary collection did not resume")
    return {
        "attempt_id": request.attempt_id,
        "committed_at": _clock(session),
        "effect": "CANARY_COLLECTION_CHANGED",
        "before": before,
        "after": after,
    }, True


def _finish_reserved(
    session: Session, request: OperationRequest | CanaryOperationRequest
):
    if isinstance(request, CanaryOperationRequest):
        resource = CANARY_STATE
        receipt, committed = _change_canary(session, request)
    else:
        resource = DEPLOYMENT
        receipt, committed = _change(session, request)
    state = "COMMITTED" if committed else "CLOSED_NO_EFFECT"
    session.execute(
        update(operations)
        .where(operations.c.operation_id == request.operation_id)
        .values(state=state, receipt=jsonable_encoder(receipt))
    )
    if committed:
        append_changes(
            session,
            "sandbox.operations",
            Change(
                resource,
                receipt["before"],
                receipt["after"],
                operation_id=request.operation_id,
                attempt_id=request.attempt_id,
            ),
        )
    return committed
