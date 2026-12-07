"""Authenticated read of the original record provided by the Stage 1 fixture."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select

from sandbox.authority import ROLLBACK
from sandbox.broker_provenance import BrokerRecord, BrokerSourceIdentity
from sandbox.models import deployments, queue_partitions, sandbox_fixture, services
from sandbox.observations import ReadSession, _observation, require_reader
from sandbox.operations import BusinessRequest
from sandbox.scenario import BROKER, CONSUMER, TOPIC
from sandbox.simulation import SAMPLE_OFFSET, sample_payload

router = APIRouter(prefix="/v1", dependencies=[Depends(require_reader)])


@router.get("/services/{service_id}/broker-record")
def read_stage1_broker_record(
    session: ReadSession,
    service_id: Literal["broker-simulator"],
    topic: Literal["order-events"],
    partition: int,
    offset: int,
) -> dict[str, object]:
    if partition != 0 or offset != SAMPLE_OFFSET:
        raise HTTPException(404, "Original record unavailable")
    session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
    fixture = session.execute(select(sandbox_fixture)).mappings().one_or_none()
    generation = session.scalar(
        select(services.c.generation)
        .join(
            deployments, services.c.current_deployment_id == deployments.c.deployment_id
        )
        .where(services.c.service_id == CONSUMER, deployments.c.version == "v2")
    )
    watermark = session.scalar(
        select(queue_partitions.c.high_watermark).where(
            queue_partitions.c.topic == TOPIC, queue_partitions.c.partition == partition
        )
    )
    if (
        fixture is None
        or fixture["scenario"]
        not in {"version_regression", "upstream_event", "projection_writer"}
        or generation is None
        or watermark is None
        or watermark <= offset
    ):
        raise HTTPException(404, "Original record unavailable")
    request = BusinessRequest(
        environment_id=fixture["environment_id"],
        resource_id=CONSUMER,
        action=ROLLBACK,
        expected_current_version="v2",
        expected_generation=generation,
        target_version="v1",
    )
    record = BrokerRecord.capture(
        BrokerSourceIdentity(
            system="sandbox.stage1-broker",
            environment_id=fixture["environment_id"],
            topic=topic,
            partition=partition,
            offset=offset,
        ),
        sample_payload(fixture["scenario"]),
        request.fingerprint(),
    )
    return _observation(
        {"service_id": BROKER, "broker_record": record.model_dump(mode="json")}
    )
