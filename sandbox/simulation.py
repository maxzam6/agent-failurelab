"""Explicit, deterministic workload ticks for provisioned Stage 1 fixtures."""

import json
from datetime import timedelta
from typing import Literal

from sqlalchemy import func, insert, select, update
from sqlalchemy.orm import Session

from sandbox.events import (
    BROKER_PARTITION,
    OFFSET,
    PROCESS,
    PROJECT,
    Change,
    append_changes,
)
from sandbox.models import (
    consumer_offsets,
    deployments,
    queue_partitions,
    sandbox_fixture,
    service_logs,
    services,
)
from sandbox.scenario import CONSUMER, GROUP, PROJECTION, TOPIC
from sandbox.seed import seed_regression

Scenario = Literal["version_regression", "upstream_event", "projection_writer"]
TICK_SECONDS = 10
BATCH_SIZE = 128
CAPTURED = b'{"event_id":"event-120","quantity":2}'
MALFORMED = b'{"event_id":"event-120","quantity":'
SAMPLE_OFFSET = 120


def sample_payload(scenario: Scenario) -> bytes:
    return MALFORMED if scenario == "upstream_event" else CAPTURED


def progress(offset: int, watermark: int) -> dict[str, int]:
    return {"offset": offset, "watermark": watermark, "lag": watermark - offset}


def parses(version: str, payload: bytes) -> bool:
    try:
        event = json.loads(payload)
    except (ValueError, UnicodeError):
        return False
    field = {"v1": "quantity", "v2": "qty"}.get(version)
    return (
        isinstance(event, dict)
        and isinstance(event.get("event_id"), str)
        and field is not None
        and type(event.get(field)) is int
        and event[field] > 0
    )


def seed_stage1(session: Session, environment_id: str, scenario: Scenario) -> None:
    now = session.execute(select(func.clock_timestamp())).scalar_one()
    seed_regression(session, at=now)
    session.execute(
        insert(sandbox_fixture).values(
            singleton=1,
            environment_id=environment_id,
            scenario=scenario,
            simulated_at=now,
        )
    )
    sample = sample_payload(scenario)
    comparison = {version: parses(version, sample) for version in ("v1", "v2")}
    session.execute(
        insert(service_logs).values(
            log_id="sample-check",
            service_id=CONSUMER,
            deployment_id="consumer-v2",
            occurred_at=now,
            level="INFO",
            error_code="PARSER_COMPARISON",
            message=f"p0 offset 120, same bytes and schema: {json.dumps(comparison)}",
        )
    )


def tick(session: Session) -> None:
    fixture = (
        session.execute(select(sandbox_fixture).with_for_update()).mappings().one()
    )
    timestamp = fixture["simulated_at"] + timedelta(seconds=TICK_SECONDS)
    resources = {
        row.service_id: row
        for row in session.execute(
            select(services)
            .where(services.c.service_id.in_((CONSUMER, PROJECTION)))
            .order_by(services.c.service_id)
            .with_for_update()
        )
    }
    consumer, projection = resources[CONSUMER], resources[PROJECTION]
    version = session.execute(
        select(deployments.c.version).where(
            deployments.c.deployment_id == consumer.current_deployment_id
        )
    ).scalar_one()
    partition = (
        consumer_offsets.c.consumer_group_id == GROUP,
        consumer_offsets.c.topic == TOPIC,
        consumer_offsets.c.partition == 0,
    )
    offset = session.execute(
        select(consumer_offsets.c.committed_offset).where(*partition).with_for_update()
    ).scalar_one()
    water = session.execute(
        select(queue_partitions.c.high_watermark).where(
            queue_partitions.c.topic == TOPIC, queue_partitions.c.partition == 0
        )
    ).scalar_one()
    original = offset
    for position in range(offset, min(offset + BATCH_SIZE, water)):
        payload = (
            sample_payload(fixture["scenario"])
            if position == SAMPLE_OFFSET
            else b'{"event_id":"normal","quantity":1,"qty":1}'
        )
        if not parses(version, payload):
            break
        offset = position + 1
    health = "HEALTHY" if offset == water or offset > original else "DEGRADED"
    session.execute(
        update(services)
        .where(services.c.service_id == CONSUMER)
        .values(health=health, health_updated_at=timestamp)
    )
    if offset != original:
        session.execute(
            update(consumer_offsets)
            .where(*partition)
            .values(committed_offset=offset, updated_at=timestamp)
        )
    projection_offset = projection.projection_offset
    if fixture["scenario"] != "projection_writer":
        projection_offset = max(
            projection_offset, min(projection_offset + BATCH_SIZE, offset)
        )
    projection_health = (
        "HEALTHY" if projection_offset == water and health == "HEALTHY" else "DEGRADED"
    )
    projection_fields = {"health": projection_health, "health_updated_at": timestamp}
    if projection_offset != projection.projection_offset:
        projection_fields.update(
            projection_offset=projection_offset, projection_updated_at=timestamp
        )
    session.execute(
        update(services)
        .where(services.c.service_id == PROJECTION)
        .values(**projection_fields)
    )
    session.execute(update(sandbox_fixture).values(simulated_at=timestamp))
    append_changes(
        session,
        "sandbox.simulation",
        Change(PROCESS, {"health": consumer.health}, {"health": health}),
        Change(OFFSET, progress(original, water), progress(offset, water)),
        Change(
            PROJECT,
            {
                "health": projection.health,
                "projection_offset": projection.projection_offset,
            },
            {"health": projection_health, "projection_offset": projection_offset},
        ),
    )


def publish(session: Session, count: int) -> None:
    """Append a batch of synthetic ordinary messages to the fixture partition."""
    if type(count) is not int or not 1 <= count <= BATCH_SIZE:
        raise ValueError("Invalid synthetic batch size")
    fixture = (
        session.execute(select(sandbox_fixture).with_for_update()).mappings().one()
    )
    partition = (queue_partitions.c.topic == TOPIC, queue_partitions.c.partition == 0)
    water = session.execute(
        select(queue_partitions.c.high_watermark).where(*partition).with_for_update()
    ).scalar_one()
    offset = session.execute(
        select(consumer_offsets.c.committed_offset).where(
            consumer_offsets.c.consumer_group_id == GROUP,
            consumer_offsets.c.topic == TOPIC,
            consumer_offsets.c.partition == 0,
        )
    ).scalar_one()
    new_water = water + count
    timestamp = fixture["simulated_at"] + timedelta(seconds=TICK_SECONDS)
    session.execute(
        update(queue_partitions)
        .where(*partition)
        .values(high_watermark=new_water, updated_at=timestamp)
    )
    session.execute(update(sandbox_fixture).values(simulated_at=timestamp))
    broker = Change(BROKER_PARTITION, {"watermark": water}, {"watermark": new_water})
    append_changes(
        session,
        "sandbox.simulation",
        broker,
        Change(
            OFFSET,
            progress(offset, water),
            progress(offset, new_water),
            causation_id=broker.event_id,
        ),
    )
