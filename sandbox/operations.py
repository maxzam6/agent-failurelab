"""Stage 1 operations on an explicitly provisioned, isolated Sandbox database."""

import re
from collections.abc import Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from hashlib import sha256
from hmac import compare_digest
from json import dumps
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from fastapi.encoders import jsonable_encoder
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import create_engine, func, make_url, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from fault_injector.sandbox import Faults
from sandbox.database import _sessions, get_db
from sandbox.events import DEPLOYMENT, Change, append_changes
from sandbox.events import router as event_router
from sandbox.models import deployments, operations, sandbox_fixture, services
from sandbox.observations import require_reader
from sandbox.observations import router as observation_router
from sandbox.scenario import CONSUMER

Identifier = Annotated[
    str, Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_.:-]+$")
]
MAX_WINDOW = timedelta(minutes=15)


class BusinessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    environment_id: Identifier
    resource_id: Identifier
    action: Literal["ROLLBACK_DEPLOYMENT"]
    expected_current_version: Identifier
    expected_generation: Annotated[int, Field(strict=True, ge=0, lt=2**53)]
    target_version: Identifier

    def fingerprint(self) -> str:
        # Restricted ASCII strings and integer fields give one canonical byte encoding.
        return sha256(
            dumps(self.model_dump(), sort_keys=True, separators=(",", ":")).encode(
                "ascii"
            )
        ).hexdigest()


class OperationRequest(BusinessRequest):
    operation_id: UUID
    attempt_id: UUID
    idempotency_key: Identifier
    payload_hash: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
    deadline: AwareDatetime

    def business(self) -> BusinessRequest:
        return BusinessRequest.model_validate(
            self.model_dump(include=set(BusinessRequest.model_fields))
        )


class InjectedFailure(Exception):
    pass


class InterruptedReceipt(Response):
    async def __call__(self, scope, receive, send):
        # Uvicorn closes the connection when an ASGI response ends with bytes pending.
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-length", b"1")],
            }
        )


def _clock(session: Session):
    return session.scalar(select(func.clock_timestamp()))


def _fixture(session: Session, environment_id: str) -> None:
    actual = session.scalar(select(sandbox_fixture.c.environment_id))
    if actual != environment_id:
        raise HTTPException(503, "SANDBOX_FIXTURE_MISMATCH")


def _operation(session: Session, operation_id: UUID, *, lock=False):
    query = select(operations).where(operations.c.operation_id == operation_id)
    return (
        session.execute(query.with_for_update() if lock else query)
        .mappings()
        .one_or_none()
    )


def _reserve(sessions: sessionmaker[Session], request: OperationRequest):
    with sessions.begin() as session:
        _fixture(session, request.environment_id)
        match = or_(
            operations.c.operation_id == request.operation_id,
            operations.c.idempotency_key == request.idempotency_key,
        )
        rows = session.execute(select(operations).where(match)).mappings().all()
        if not rows:
            now = _clock(session)
            if request.deadline <= now:
                raise HTTPException(410, "DEADLINE_EXPIRED")
            if request.deadline > now + MAX_WINDOW:
                raise HTTPException(422, "DEADLINE_TOO_FAR")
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
                    raise HTTPException(410, "DEADLINE_EXPIRED")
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
            raise HTTPException(409, "OPERATION_BINDING_CONFLICT")
        return False


def _view(session: Session, operation_id: UUID, row):
    now = _clock(session)
    if row is None:
        return {
            "operation_id": operation_id,
            "status": "UNKNOWN",
            "reason": "NOT_FOUND",
            "observed_at": now,
        }
    state = row["state"]
    if state == "COMMITTED":
        status, reason = "COMMITTED", None
    elif state == "CLOSED_NO_EFFECT":
        status, reason = "DEFINITELY_NOT_EXECUTED", row["receipt"]["reason"]
    elif now < row["deadline"]:
        status, reason = "IN_PROGRESS", None
    else:
        status, reason = "UNKNOWN", "RESERVATION_EXPIRED"
    return {
        "operation_id": operation_id,
        "status": status,
        "reason": reason,
        "observed_at": now,
        "accepted_at": row["accepted_at"],
        "deadline": row["deadline"],
        "payload_hash": row["payload_hash"],
        "idempotency_key": row["idempotency_key"],
        "request": row["request"],
        "receipt": row["receipt"],
    }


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


def create_test_app(
    database_url: str,
    *,
    environment_id: str,
    writer_token: str,
    reader_token: str,
    faults: Faults | None = None,
) -> FastAPI:
    url = make_url(database_url)
    if (
        url.drivername != "postgresql+psycopg"
        or url.host != "127.0.0.1"
        or not re.fullmatch(r"af_test_[0-9a-f]{32}", url.database or "")
        or url.query
        or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,100}", environment_id)
        or not writer_token
        or not reader_token
        or writer_token == reader_token
    ):
        raise ValueError(
            "Stage 1 requires a dedicated local test DB and distinct credentials"
        )
    engine = create_engine(
        url,
        pool_pre_ping=True,
        pool_timeout=3,
        connect_args={
            "connect_timeout": 3,
            "options": "-c statement_timeout=5000 -c lock_timeout=4000",
        },
    )
    sessions = sessionmaker(engine)
    readers = _sessions(database_url)
    hooks = faults if faults is not None else Faults()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            with readers() as session:
                _fixture(session, environment_id)
            yield
        finally:
            engine.dispose()

    app = FastAPI(
        title="Isolated Stage 1 Sandbox",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )

    def authorize(header: str | None, token: str):
        if not compare_digest((header or "").encode(), f"Bearer {token}".encode()):
            raise HTTPException(401, "SANDBOX_IDENTITY_REQUIRED")

    def writer(authorization: Annotated[str | None, Header()] = None):
        authorize(authorization, writer_token)

    def reader(authorization: Annotated[str | None, Header()] = None):
        authorize(authorization, reader_token)

    def read_session() -> Iterator[Session]:
        try:
            with readers() as session:
                yield session
        except SQLAlchemyError:
            raise HTTPException(503, "SANDBOX_UNAVAILABLE") from None

    app.include_router(observation_router)
    app.include_router(event_router)
    app.dependency_overrides[get_db] = read_session
    app.dependency_overrides[require_reader] = reader

    @app.post("/v1/operations", dependencies=[Depends(writer)])
    def submit(request: OperationRequest, response: Response):
        if (
            request.environment_id != environment_id
            or request.resource_id != CONSUMER
            or request.expected_current_version != "v2"
            or request.target_version != "v1"
        ):
            raise HTTPException(403, "OPERATION_OUT_OF_SCOPE")
        if not compare_digest(request.payload_hash, request.business().fingerprint()):
            raise HTTPException(422, "PAYLOAD_HASH_MISMATCH")
        try:
            fresh = _reserve(sessions, request)
            hooks.hit("reserved", request.operation_id)
            committed = False
            with sessions.begin() as session:
                _fixture(session, environment_id)
                row = _operation(session, request.operation_id, lock=True)
                if row is None:
                    raise HTTPException(503, "RESERVATION_UNAVAILABLE")
                if row["state"] == "RESERVED":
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
                    hooks.hit("before_commit", request.operation_id)
                    row = _operation(session, request.operation_id)
                result = _view(session, request.operation_id, row)
            if committed:
                try:
                    hooks.hit("after_commit", request.operation_id)
                except InjectedFailure:
                    return InterruptedReceipt()
            response.status_code = 201 if fresh and committed else 200
            return result
        except (SQLAlchemyError, InjectedFailure):
            raise HTTPException(503, "SANDBOX_OPERATION_UNCONFIRMED") from None

    @app.get("/v1/operations/{operation_id}", dependencies=[Depends(writer)])
    def query(operation_id: UUID):
        try:
            hooks.hit("query", operation_id)
            with readers() as session:
                _fixture(session, environment_id)
                return _view(session, operation_id, _operation(session, operation_id))
        except (SQLAlchemyError, InjectedFailure):
            raise HTTPException(503, "SANDBOX_QUERY_UNAVAILABLE") from None

    return app
