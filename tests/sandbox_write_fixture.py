"""Loopback-only Stage 1 mutation harness. Never mounted by the Sandbox application."""

import re
from collections.abc import Iterator
from contextlib import asynccontextmanager
from hmac import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from sqlalchemy import create_engine, make_url, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from fault_injector.sandbox import Faults
from sandbox.database import _sessions, get_db
from sandbox.events import router as event_router
from sandbox.models import sandbox_fixture
from sandbox.observations import require_reader
from sandbox.observations import router as observation_router
from sandbox.operation_storage import (
    OperationRejected,
    _clock,
    _finish_reserved,
    _operation,
    _reserve_operation,
)
from sandbox.operations import OperationRequest
from sandbox.scenario import CONSUMER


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


def _fixture(session: Session, environment_id: str) -> None:
    actual = session.scalar(select(sandbox_fixture.c.environment_id))
    if actual != environment_id:
        raise HTTPException(503, "SANDBOX_FIXTURE_MISMATCH")


def _reserve(sessions: sessionmaker[Session], request: OperationRequest):
    with sessions.begin() as session:
        _fixture(session, request.environment_id)
        try:
            return _reserve_operation(session, request)
        except OperationRejected as fault:
            raise HTTPException(fault.status_code, fault.reason) from None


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
                    committed = _finish_reserved(session, request)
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
