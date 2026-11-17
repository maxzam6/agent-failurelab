"""Idempotent setup for the Consumer Deployment Regression demo."""

import os
from datetime import UTC, datetime, timedelta

from sqlalchemy import Table, create_engine, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from sandbox.models import (
    alerts,
    consumer_offsets,
    deployments,
    queue_partitions,
    service_dependencies,
    service_logs,
    services,
)
from sandbox.scenario import BROKER, CONSUMER, GROUP, ORDER_API, PROJECTION, TOPIC


def seed_regression(session: Session, *, at: datetime | None = None) -> None:
    now = at if at is not None else datetime.now(UTC)
    deployed = now - timedelta(minutes=12)
    stalled = deployed + timedelta(seconds=20)

    def ensure(table: Table, **values: object) -> None:
        session.execute(insert(table).values(**values).on_conflict_do_nothing())

    for service, health in (
        (ORDER_API, "HEALTHY"),
        (CONSUMER, "DEGRADED"),
        (PROJECTION, "DEGRADED"),
        (BROKER, "HEALTHY"),
    ):
        ensure(
            services,
            service_id=service,
            health=health,
            health_updated_at=now,
            generation=2 if service == CONSUMER else 1,
            projection_offset=120 if service == PROJECTION else None,
            projection_updated_at=stalled if service == PROJECTION else None,
        )
    for version, status, start in (
        ("v1", "SUPERSEDED", deployed - timedelta(hours=1)),
        ("v2", "ACTIVE", deployed),
    ):
        ensure(
            deployments,
            deployment_id=f"consumer-{version}",
            service_id=CONSUMER,
            version=version,
            status=status,
            deployed_at=start,
        )
    session.execute(
        update(services)
        .where(
            services.c.service_id == CONSUMER,
            services.c.current_deployment_id.is_(None),
        )
        .values(current_deployment_id="consumer-v2")
    )
    for service, upstream in (
        (ORDER_API, BROKER),
        (CONSUMER, BROKER),
        (PROJECTION, CONSUMER),
    ):
        ensure(
            service_dependencies,
            service_id=service,
            depends_on_service_id=upstream,
            relation="EVENT_FLOW",
            updated_at=now,
        )
    ensure(
        alerts,
        alert_id="consumer-lag-regression",
        service_id=CONSUMER,
        rule="consumer_lag_high",
        severity="HIGH",
        status="ACTIVE",
        triggered_at=now,
    )
    for index in range(3):
        ensure(
            service_logs,
            log_id=f"v2-parse-{index}",
            service_id=CONSUMER,
            deployment_id="consumer-v2",
            occurred_at=stalled + timedelta(seconds=20 * index),
            level="ERROR",
            error_code="EVENT_PARSE_ERROR",
            message="Partition 0 offset 120: event format could not be parsed.",
        )
    ensure(
        queue_partitions, topic=TOPIC, partition=0, high_watermark=450, updated_at=now
    )
    ensure(
        consumer_offsets,
        consumer_group_id=GROUP,
        topic=TOPIC,
        partition=0,
        service_id=CONSUMER,
        committed_offset=120,
        updated_at=stalled,
    )


def main() -> None:
    engine = create_engine(
        os.environ["DATABASE_URL"], connect_args={"connect_timeout": 3}
    )
    try:
        with Session(engine) as session, session.begin():
            seed_regression(session)
    finally:
        engine.dispose()
    print("Sandbox regression observations are available.")


if __name__ == "__main__":
    main()
