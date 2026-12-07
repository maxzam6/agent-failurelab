"""Persistable evidence from a bounded authorization-time read."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, JsonValue

from runtime.authority import ResourceIdentity
from runtime.preflight_capture import (
    CaptureRecord,
    ObservedOperation,
    Position,
    ResourceCoverage,
)

Relevance = Literal["RELEVANT", "IRRELEVANT", "UNKNOWN"]
RECAPTURE = "PREFLIGHT_RECAPTURE_REQUIRED"
UNRESOLVED = "PREFLIGHT_EVENT_RELEVANCE_UNKNOWN"


class Event(CaptureRecord):
    event_id: UUID
    sequence: Position
    resource_type: str
    resource_id: str
    event_type: str
    source: str
    changed_fields: list[str]
    before_state: dict[str, JsonValue]
    after_state: dict[str, JsonValue]
    operation_id: UUID | None
    attempt_id: UUID | None
    causation_id: UUID | None
    occurred_at: AwareDatetime
    schema_version: Literal[1]


class ClassifiedEvent(CaptureRecord):
    event_id: UUID
    classification: Relevance
    reason: str


class ObservationRule(CaptureRecord):
    resource: ResourceIdentity
    producer: str
    event_types: tuple[str, ...]
    watched_fields: tuple[str, ...]
    independent_fields: tuple[str, ...] = ()


class EventPage(CaptureRecord):
    after: str
    next_cursor: str
    high_watermark: Position
    limit: int
    has_more: bool
    sequences: tuple[Position, ...]


class EventReview(CaptureRecord):
    start_cursor: Position
    upper_cursor: Position | None = None
    complete: bool = False
    read_failure: str | None = None
    events: tuple[Event, ...] = ()
    pages: tuple[EventPage, ...] = ()
    classifications: tuple[ClassifiedEvent, ...] = ()
    rules: tuple[ObservationRule, ...] = ()
    coverage: tuple[ResourceCoverage, ...] | None = None
    coverage_digest: str | None = None
    operations: tuple[ObservedOperation, ...] | None = None
    live_generation: Position | None = None
    reason: str
