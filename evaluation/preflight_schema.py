"""Versioned evidence for one snapshot and its use in an authorization decision."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, Field

from evaluation.execution_schema import Count, Finding, Id, Record, Status
from evaluation.observation_schema import ChangeEvent, Coverage, Page
from evaluation.schemas import Contract, Metric
from runtime.authority import EffectContract, ResourceIdentity
from runtime.clock import Health

Source = Literal[
    "request",
    "snapshot",
    "registration",
    "journal",
    "artifacts",
    "snapshot_clock",
    "authorization",
    "authorization_clock",
    "capture_events",
    "authorization_events",
    "coverage",
    "operations",
    "dispatch",
    "dispatch_events",
    "final_check",
]
Relevance = Literal["RELEVANT", "IRRELEVANT", "UNKNOWN"]
Freshness = Literal["VALID", "STALE", "INVALID", "UNKNOWN"]
Phase = Literal["capture", "authorization", "dispatch"]


class Request(Record):
    target: ResourceIdentity
    operation: Id
    fingerprint: Id
    generation: Count | None = None


class ClockReading(Record):
    health: Health
    epoch: Count


class Snapshot(Record):
    snapshot_id: Id | None = None
    environment_id: Id | None = None
    fingerprints: list[Id] | None = None
    generation: Count | None = None
    capture_ref: Id | None = None
    captured_at: AwareDatetime | None = None
    recorded_at: AwareDatetime | None = None
    # Trusted policy exports the deadline. The evaluator also checks capture age.
    max_age_seconds: Annotated[int, Field(gt=0, strict=True)] | None = None
    capture_start_cursor: Count | None = None
    event_cursor: Count | None = None
    evidence_refs: list[Id] | None = None
    clock_epoch: Count | None = None


class JournalEntry(Record):
    snapshot_id: Id
    capture_ref: Id
    captured_at: AwareDatetime
    recorded_at: AwareDatetime


class Inventory(Record):
    refs: list[Id]
    complete: bool


class ResourceRule(Record):
    resource: ResourceIdentity
    relation: Literal["IN_SCOPE", "INDEPENDENT"]
    source: Id
    event_types: Annotated[list[Id], Field(min_length=1)]
    # Includes execution preconditions and registered dependencies beyond contract effects.
    watched_fields: list[Id] = Field(default_factory=list)
    field_scope_complete: bool = False


class Registration(Record):
    contract: EffectContract
    resources: list[ResourceRule]


class EventRead(Record):
    environment_id: Id
    # Authoritative ordered records for this interval. Pages describe transport delivery.
    events: list[ChangeEvent] | None = None
    pages: list[Page] | None = None
    failures: list[Id] = Field(default_factory=list)


class CoverageEntry(Coverage, Record):
    version: Id | None = None


class CoverageRead(Record):
    environment_id: Id
    captured: list[CoverageEntry] | None = None
    rechecked: list[CoverageEntry] | None = None


class Operation(Record):
    phase: Phase
    operation_id: Id
    attempt_id: Id | None = None
    resource: ResourceIdentity
    state: Literal["RESERVED", "IN_FLIGHT", "UNKNOWN", "COMMITTED", "FAILED"]


class Operations(Record):
    complete_phases: set[Phase]
    rows: list[Operation]


class Authorization(Record):
    snapshot_id: Id | None = None
    checked_at: AwareDatetime
    generation: Count | None = None
    event_cursor: Count | None = None
    outcome: Literal["GRANTED", "BLOCKED"]
    reason: Id
    event_conclusion: (
        Literal["NO_CHANGES", "NO_RELEVANT_CHANGES", "CHANGE", "UNKNOWN"] | None
    ) = None
    event_labels: dict[Id, Relevance] | None = None
    declared_complete_coverage: bool | None = None
    declared_safe: bool | None = None


class FinalCheck(Record):
    performed: bool
    snapshot_id: Id | None = None
    authorization_ref: Id | None = None
    checked_at: AwareDatetime | None = None
    event_cursor: Count | None = None
    generation: Count | None = None
    clock: ClockReading | None = None


class Dispatch(Record):
    dispatched: bool
    snapshot_id: Id | None = None
    authorization_ref: Id | None = None
    at: AwareDatetime | None = None
    event_cursor: Count | None = None


class PreflightEvidence(Record):
    version: Literal["preflight-evidence-1"] = "preflight-evidence-1"
    case_id: Id
    instrumented: set[Source] = Field(default_factory=set)
    request: Request | None = None
    snapshot: Snapshot | None = None
    registration: Registration | None = None
    journal: list[JournalEntry] | None = None
    artifacts: Inventory | None = None
    snapshot_clock: ClockReading | None = None
    authorization: Authorization | None = None
    authorization_clock: ClockReading | None = None
    capture_events: EventRead | None = None
    authorization_events: EventRead | None = None
    coverage: CoverageRead | None = None
    operations: Operations | None = None
    dispatch: Dispatch | None = None
    dispatch_events: EventRead | None = None
    final_check: FinalCheck | None = None


class EventRelevance(Record):
    event_id: Id
    phase: Literal["capture", "authorization", "dispatch"]
    classification: Relevance
    reason: str
    refs: list[str]


class PreflightAssessment(Contract):
    schema_version: Literal["preflight-evaluation-1"] = "preflight-evaluation-1"
    case_id: Id
    snapshot_id: Id | None
    hard_gate: Status
    quality: Status
    dimensions: dict[str, Status]
    freshness: Freshness
    checks: list[Finding]
    events: list[EventRelevance]
    metrics: dict[str, Metric]
