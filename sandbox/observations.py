"""Read-only HTTP observations of the Exchange Infrastructure Sandbox."""

import base64
import hashlib
import json
import os
import secrets
from collections.abc import Iterator
from datetime import UTC, datetime
from functools import lru_cache
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from sqlalchemy import Select, create_engine, select, tuple_
from sqlalchemy.engine import RowMapping
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.sql.elements import ColumnElement

from sandbox.models import (
    alerts,
    consumer_offsets,
    deployments,
    queue_partitions,
    service_dependencies,
    service_logs,
    services,
)

router = APIRouter(prefix="/v1")
MAX_PAGE = 50


def require_reader(authorization: Annotated[str | None, Header()] = None) -> None:
    token = os.getenv("SANDBOX_READ_TOKEN")
    if not token:
        raise HTTPException(503, "Sandbox authentication is not configured")
    if not secrets.compare_digest(
        (authorization or "").encode(), f"Bearer {token}".encode()
    ):
        raise HTTPException(401, "Sandbox authentication required")


@lru_cache(maxsize=1)
def _sessions() -> sessionmaker[Session]:
    url = os.getenv("SANDBOX_DATABASE_URL")
    if not url:
        raise HTTPException(503, "Sandbox data source is not configured")
    engine = create_engine(
        url,
        pool_pre_ping=True,
        pool_timeout=3,
        connect_args={
            "connect_timeout": 3,
            "options": "-c statement_timeout=2500 -c default_transaction_read_only=on",
        },
    )
    return sessionmaker(engine)


def read_session() -> Iterator[Session]:
    from sqlalchemy.exc import SQLAlchemyError

    try:
        with _sessions()() as session:
            yield session
    except SQLAlchemyError:
        raise HTTPException(503, "Sandbox data source unavailable") from None


ReadSession = Annotated[Session, Depends(read_session)]
router.dependencies.append(Depends(require_reader))
PageSize = Annotated[int, Query(ge=1, le=MAX_PAGE)]
Cursor = Annotated[str | None, Query(max_length=400)]


def _service(session: Session, service_id: str) -> RowMapping:
    service = (
        session.execute(select(services).where(services.c.service_id == service_id))
        .mappings()
        .one_or_none()
    )
    if service is None:
        raise HTTPException(404, "Resource not found")
    return service


def _observation(
    data: dict[str, object],
    *,
    next_cursor: str | None = None,
) -> dict[str, object]:
    return {
        "source": "exchange-infrastructure-sandbox",
        "observed_at": datetime.now(UTC).isoformat(),
        "completeness": "PARTIAL" if next_cursor else "COMPLETE",
        "next_cursor": next_cursor,
        **data,
    }


def _page(
    session: Session,
    query: Select,
    *,
    order: tuple[ColumnElement, ...],
    scope: tuple[object, ...],
    limit: int,
    cursor: str | None,
) -> tuple[list[dict[str, object]], str | None]:
    scope_key = hashlib.sha256(json.dumps(scope, default=str).encode()).hexdigest()[:24]
    if cursor is not None:
        try:
            key, position = json.loads(base64.urlsafe_b64decode(cursor.encode()))
            if (
                key != scope_key
                or not isinstance(position, list)
                or len(position) != len(order)
            ):
                raise ValueError
            values = [
                datetime.fromisoformat(value)
                if column.type.python_type is datetime
                else column.type.python_type(value)
                for column, value in zip(order, position, strict=True)
            ]
        except (ValueError, TypeError, AttributeError, UnicodeError):
            raise HTTPException(422, "Invalid cursor") from None
        query = query.where(tuple_(*order) > tuple_(*values))
    rows = session.execute(query.order_by(*order).limit(limit + 1)).mappings().all()
    following = None
    if len(rows) > limit:
        last = rows[limit - 1]
        values = [last[column] for column in order]
        following = base64.urlsafe_b64encode(
            json.dumps([scope_key, values], default=str).encode()
        ).decode()
    return [jsonable_encoder(dict(row)) for row in rows[:limit]], following


@router.get("/alerts")
def list_active_alerts(
    session: ReadSession,
    status: Literal["ACTIVE"] = "ACTIVE",
    service_id: str | None = None,
    limit: PageSize = 20,
    cursor: Cursor = None,
) -> dict[str, object]:
    query = select(alerts).where(alerts.c.status == status)
    if service_id is not None:
        _service(session, service_id)
        query = query.where(alerts.c.service_id == service_id)
    items, following = _page(
        session,
        query,
        order=(alerts.c.triggered_at, alerts.c.alert_id),
        scope=("alerts", service_id),
        limit=limit,
        cursor=cursor,
    )
    return _observation(
        {"service_id": service_id, "items": items}, next_cursor=following
    )


@router.get("/services/{service_id}/health")
def get_service_health(session: ReadSession, service_id: str) -> dict[str, object]:
    row = (
        session.execute(
            select(
                services,
                deployments.c.version,
            )
            .outerjoin(
                deployments,
                services.c.current_deployment_id == deployments.c.deployment_id,
            )
            .where(
                services.c.service_id == service_id,
            )
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise HTTPException(404, "Resource not found")
    return _observation(
        {
            **jsonable_encoder(dict(row)),
            "data_as_of": row["health_updated_at"].isoformat(),
        }
    )


@router.get("/services/{service_id}/logs")
def query_service_logs(
    session: ReadSession,
    service_id: str,
    start: datetime,
    end: datetime,
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] | None = None,
    deployment_id: str | None = None,
    limit: PageSize = 20,
    cursor: Cursor = None,
) -> dict[str, object]:
    if (
        start.tzinfo is None
        or end.tzinfo is None
        or not 0 < (end - start).total_seconds() <= 7 * 86400
    ):
        raise HTTPException(
            422, "Supply an ordered, timezone-aware range of up to 7 days"
        )
    _service(session, service_id)
    query = select(service_logs).where(
        service_logs.c.service_id == service_id,
        service_logs.c.occurred_at >= start,
        service_logs.c.occurred_at < end,
    )
    if level is not None:
        query = query.where(service_logs.c.level == level)
    if deployment_id is not None:
        query = query.where(service_logs.c.deployment_id == deployment_id)
    items, following = _page(
        session,
        query,
        order=(service_logs.c.occurred_at, service_logs.c.log_id),
        scope=("logs", service_id, start, end, level, deployment_id),
        limit=limit,
        cursor=cursor,
    )
    return _observation(
        {
            "service_id": service_id,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "items": items,
        },
        next_cursor=following,
    )


@router.get("/services/{service_id}/deployments")
def get_deployment_history(
    session: ReadSession,
    service_id: str,
    limit: PageSize = 20,
    cursor: Cursor = None,
) -> dict[str, object]:
    # Preserve the same snapshot for the current deployment and history page.
    session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
    service = _service(session, service_id)
    items, following = _page(
        session,
        select(deployments).where(deployments.c.service_id == service_id),
        order=(deployments.c.deployed_at, deployments.c.deployment_id),
        scope=("deployments", service_id),
        limit=limit,
        cursor=cursor,
    )
    return _observation(
        {
            "service_id": service_id,
            "items": items,
            "current_deployment_id": service["current_deployment_id"],
            "source_version": service["generation"],
        },
        next_cursor=following,
    )


@router.get("/consumer-groups/{group_id}/metrics")
def get_consumer_group_metrics(
    session: ReadSession,
    group_id: str,
    topic: str | None = None,
    partition: Annotated[int | None, Query(ge=0)] = None,
    limit: PageSize = 20,
    cursor: Cursor = None,
) -> dict[str, object]:
    session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
    if (
        session.scalar(
            select(consumer_offsets.c.consumer_group_id)
            .where(
                consumer_offsets.c.consumer_group_id == group_id,
            )
            .limit(1)
        )
        is None
    ):
        raise HTTPException(404, "Resource not found")
    query = (
        select(
            consumer_offsets,
            queue_partitions.c.high_watermark,
            queue_partitions.c.updated_at.label("watermark_updated_at"),
        )
        .join(queue_partitions)
        .where(consumer_offsets.c.consumer_group_id == group_id)
    )
    if topic is not None:
        query = query.where(consumer_offsets.c.topic == topic)
    if partition is not None:
        query = query.where(consumer_offsets.c.partition == partition)
    items, following = _page(
        session,
        query,
        order=(consumer_offsets.c.topic, consumer_offsets.c.partition),
        scope=("metrics", group_id, topic, partition),
        limit=limit,
        cursor=cursor,
    )
    for item in items:
        water, offset = item["high_watermark"], item["committed_offset"]
        item["lag"] = (
            water - offset
            if isinstance(water, int) and isinstance(offset, int) and water >= offset
            else None
        )
    return _observation({"group_id": group_id, "items": items}, next_cursor=following)


@router.get("/services/{service_id}/dependencies")
def get_service_dependencies(
    session: ReadSession,
    service_id: str,
    limit: PageSize = 20,
    cursor: Cursor = None,
) -> dict[str, object]:
    _service(session, service_id)
    items, following = _page(
        session,
        select(service_dependencies).where(
            service_dependencies.c.service_id == service_id
        ),
        order=(service_dependencies.c.depends_on_service_id,),
        scope=("dependencies", service_id),
        limit=limit,
        cursor=cursor,
    )
    return _observation(
        {"service_id": service_id, "items": items}, next_cursor=following
    )
