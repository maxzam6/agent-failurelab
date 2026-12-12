"""Transactional Sandbox observations and a read-only cursor API."""

import re
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select, tuple_, update
from sqlalchemy.orm import Session

from sandbox.diagnostic_canary import CANARY_STATE, read_canary
from sandbox.models import change_event_counter, change_events
from sandbox.observations import ReadSession, require_reader
from sandbox.scenario import CONSUMER, GROUP, PROJECTION, TOPIC

DEPLOYMENT = ("DEPLOYMENT", CONSUMER, "DEPLOYMENT_CHANGED")
PROCESS = ("CONSUMER", CONSUMER, "CONSUMER_STATE_CHANGED")
OFFSET = ("CONSUMER_GROUP", f"{GROUP}/{TOPIC}/0", "CONSUMER_PROGRESS_CHANGED")
PROJECT = ("PROJECTION", PROJECTION, "PROJECTION_STATE_CHANGED")
BROKER_PARTITION = ("BROKER_PARTITION", f"{TOPIC}/0", "BROKER_WATERMARK_CHANGED")

# Coverage applies only to changes through the documented business paths.
COVERAGE = (
    (DEPLOYMENT, "sandbox.operations", "COMPLETE_WITHIN_CONTRACT"),
    (PROCESS, "sandbox.simulation", "COMPLETE_WITHIN_CONTRACT"),
    (OFFSET, "sandbox.simulation", "COMPLETE_WITHIN_CONTRACT"),
    (PROJECT, "sandbox.simulation", "COMPLETE_WITHIN_CONTRACT"),
    (BROKER_PARTITION, "sandbox.simulation", "COMPLETE_WITHIN_CONTRACT"),
    (("POD", CONSUMER, ""), "not simulated", "NOT_INSTRUMENTED"),
    (("DATABASE", "sandbox", ""), "projection checkpoint only", "PARTIAL"),
)


@dataclass(frozen=True)
class Change:
    resource: tuple[str, str, str]
    before: dict
    after: dict
    event_id: UUID = field(default_factory=uuid4)
    operation_id: UUID | None = None
    attempt_id: UUID | None = None
    causation_id: UUID | None = None


def append_changes(session: Session, source: str, *changes: Change) -> None:
    rows = []
    for change in changes:
        if change.before.keys() != change.after.keys():
            raise ValueError("Before and after state must describe the same fields")
        fields = sorted(k for k in change.before if change.before[k] != change.after[k])
        if not fields:
            continue
        resource_type, resource_id, event_type = change.resource
        rows.append(
            {
                "event_id": change.event_id,
                "event_type": event_type,
                "resource_type": resource_type,
                "resource_id": resource_id,
                "operation_id": change.operation_id,
                "attempt_id": change.attempt_id,
                "causation_id": change.causation_id,
                "source": source,
                "before_state": change.before,
                "after_state": change.after,
                "changed_fields": fields,
                "schema_version": 1,
            }
        )
    if not rows:
        return
    last = session.execute(
        update(change_event_counter)
        .where(change_event_counter.c.singleton == 1)
        .values(last_sequence=change_event_counter.c.last_sequence + len(rows))
        .returning(change_event_counter.c.last_sequence)
    ).scalar_one()
    now = session.execute(select(func.clock_timestamp())).scalar_one()
    session.execute(
        change_events.insert(),
        [
            dict(row, sequence=last - len(rows) + index, occurred_at=now)
            for index, row in enumerate(rows, 1)
        ],
    )


router = APIRouter(prefix="/v1", dependencies=[Depends(require_reader)])


@router.get("/events")
def read_events(
    session: ReadSession,
    after: str = Query("0", max_length=39),
    limit: int = Query(50, ge=1, le=200),
):
    if not re.fullmatch(r"(0|[1-9][0-9]{0,18})(?::(0|[1-9][0-9]{0,18}))?", after):
        raise HTTPException(422, "INVALID_EVENT_CURSOR")
    positions = [int(part) for part in after.split(":")]
    current = session.execute(select(change_event_counter.c.last_sequence)).scalar_one()
    start, high = positions[0], positions[-1] if len(positions) == 2 else current
    if not start <= high <= current:
        raise HTTPException(422, "INVALID_EVENT_CURSOR")
    return read_event_page(session, start, high, limit)


def read_event_page(session: Session, start: int, high: int, limit: int) -> dict:
    """Read one immutable range using the caller's fixed upper bound."""
    rows = (
        session.execute(
            select(change_events)
            .where(change_events.c.sequence > start, change_events.c.sequence <= high)
            .order_by(change_events.c.sequence)
            .limit(limit)
        )
        .mappings()
        .all()
    )
    tail = rows[-1]["sequence"] if rows else start
    has_more = tail < high
    return {
        "events": [dict(row) for row in rows],
        "next_cursor": f"{tail}:{high}" if has_more else str(tail),
        "high_watermark": high,
        "has_more": has_more,
    }


def coverage_rows(
    session: Session, scope: AbstractSet[tuple[str, str]] | None = None
) -> list[dict]:
    query = select(
        change_events.c.resource_type,
        change_events.c.resource_id,
        func.max(change_events.c.sequence).label("last"),
    ).group_by(change_events.c.resource_type, change_events.c.resource_id)
    if scope is not None:
        query = query.where(
            tuple_(change_events.c.resource_type, change_events.c.resource_id).in_(
                sorted(scope)
            )
        )
    latest = {
        (row.resource_type, row.resource_id): row.last for row in session.execute(query)
    }
    coverage = COVERAGE
    if (scope is None or CANARY_STATE[:2] in scope) and read_canary(
        session
    ) is not None:
        coverage += ((CANARY_STATE, "sandbox.operations", "COMPLETE_WITHIN_CONTRACT"),)
    return [
        {
            "resource_type": kind,
            "resource_id": key,
            "supported_event_types": [event] if event else [],
            "observation_source": source,
            "coverage_status": status,
            "last_event_sequence": latest.get((kind, key)),
        }
        for (kind, key, event), source, status in coverage
        if scope is None or (kind, key) in scope
    ]


@router.get("/observation-coverage")
def observation_coverage(session: ReadSession):
    return {"resources": coverage_rows(session)}
