"""Private storage for the isolated rollback executor and historical fault harness."""

from datetime import timedelta
from uuid import UUID

from fastapi.encoders import jsonable_encoder
from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from sandbox.events import DEPLOYMENT, Change, append_changes
from sandbox.models import deployments, operations, services
from sandbox.operations import OperationRequest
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


def _reserve_operation(session: Session, request: OperationRequest):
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


def _finish_reserved(session: Session, request: OperationRequest):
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
                DEPLOYMENT,
                receipt["before"],
                receipt["after"],
                operation_id=request.operation_id,
                attempt_id=request.attempt_id,
            ),
        )
    return committed
