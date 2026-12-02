"""Isolated test facts for the registered dependency-evidence producer.

The fixture changes an auxiliary service, never dispatches a Sandbox operation,
and reads the existing service dependency table as the configuration of record.
"""

from typing import Literal

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from runtime.authority import ResourceIdentity
from runtime.investigation_finding import (
    Dependency,
    DependencyEvidence,
    EvidenceBinding,
)
from sandbox.events import PROJECT, Change, append_changes
from sandbox.models import (
    change_events,
    sandbox_fixture,
    service_dependencies,
    services,
)
from sandbox.scenario import ORDER_API, PROJECTION

Case = Literal["a", "b", "c"]
SERVICE = "checkpoint-coordinator"
OBSERVATION = ("SERVICE", SERVICE, "SERVICE_AVAILABILITY_CHANGED")
PRODUCER = "sandbox.finding-fixture"
ACTIVE = "REQUIRES_HEALTHY_COORDINATOR"
INACTIVE = "LEGACY_DISABLED_ROUTE"


def provision(session: Session, case: Case) -> None:
    now = session.scalar(select(func.clock_timestamp()))
    session.execute(
        services.insert().values(
            service_id=SERVICE, health="HEALTHY", health_updated_at=now, generation=1
        )
    )
    session.execute(
        service_dependencies.insert(),
        [
            {
                "service_id": target,
                "depends_on_service_id": SERVICE,
                "relation": (
                    ACTIVE
                    if target == (ORDER_API if case == "a" else PROJECTION)
                    else INACTIVE
                ),
                "updated_at": now,
            }
            for target in (ORDER_API, PROJECTION)
        ],
    )


def change_availability(session: Session) -> Change:
    before = session.scalar(
        select(services.c.health).where(services.c.service_id == SERVICE)
    )
    assert before == "HEALTHY"
    session.execute(
        update(services)
        .where(services.c.service_id == SERVICE)
        .values(health="UNHEALTHY", health_updated_at=func.clock_timestamp())
    )
    change = Change(OBSERVATION, {"health": before}, {"health": "UNHEALTHY"})
    append_changes(session, PRODUCER, change)
    return change


def dependency_evidence(session: Session, environment: str) -> DependencyEvidence:
    actual = session.scalar(select(sandbox_fixture.c.environment_id))
    if actual != environment:
        raise ValueError("Fixture environment mismatch")
    rows = session.execute(
        select(service_dependencies.c.service_id, service_dependencies.c.relation)
        .where(service_dependencies.c.depends_on_service_id == SERVICE)
        .order_by(service_dependencies.c.service_id)
    ).all()
    active, inactive = [], []
    complete = True
    for target, relation in rows:
        if target == PROJECTION:
            kind, field = PROJECT[0], "projection_offset"
        elif target == ORDER_API:
            kind, field = "SERVICE", "health"
        else:
            complete = False
            continue
        link = Dependency(
            resource=ResourceIdentity(
                environment_id=environment, resource_type=kind, resource_id=target
            ),
            field=field,
        )
        if relation == ACTIVE:
            active.append(link)
        elif relation == INACTIVE:
            inactive.append(link)
        else:
            complete = False
    return DependencyEvidence(
        graph_complete=complete and bool(rows),
        field="health",
        required_source_value="HEALTHY",
        active_links=active,
        inactive_links=inactive,
    )


def projection_admissible(session: Session, environment: str) -> bool:
    """Evaluate the fixture's configured prerequisite for Projection progress."""
    graph = dependency_evidence(session, environment)
    if not graph.graph_complete:
        raise ValueError("Cannot establish Projection prerequisite")
    health = session.scalar(
        select(services.c.health).where(services.c.service_id == SERVICE)
    )
    return not any(
        link.resource.resource_id == PROJECTION for link in graph.active_links
    ) or (health == graph.required_source_value)


def verify_dependency(session: Session, evidence: EvidenceBinding) -> bool:
    row = session.execute(
        select(
            change_events.c.resource_type,
            change_events.c.resource_id,
            change_events.c.event_type,
            change_events.c.source,
            change_events.c.after_state,
        ).where(change_events.c.event_id == evidence.event_id)
    ).one_or_none()
    return bool(
        row
        and tuple(row[:3]) == OBSERVATION
        and row.source == PRODUCER
        and row.after_state["health"]
        == session.scalar(
            select(services.c.health).where(services.c.service_id == SERVICE)
        )
        and evidence.fact
        == dependency_evidence(session, evidence.environment_id).model_dump(mode="json")
    )
