"""Join committed B2 reviews to the existing Preflight Evaluation evidence."""

from datetime import datetime

from sqlalchemy.orm import Session

from evaluation.observation_schema import ChangeEvent, Page
from evaluation.preflight_schema import (
    Authorization,
    ClockReading,
    CoverageEntry,
    EventRead,
    Operation,
    Operations,
    PreflightEvidence,
    Registration,
    ResourceRule,
)
from runtime.models import ClockEventRow
from runtime.permission_models import Outcome
from runtime.preflight_review import RECAPTURE, EventReview

_FINAL_OUTCOMES: frozenset[Outcome] = frozenset(
    {"APPROVED", "REJECTED", "NEED_MORE_EVIDENCE", "HUMAN_ESCALATION"}
)


def export_event_review_evidence(
    session: Session, original: PreflightEvidence, events: list[dict]
) -> PreflightEvidence:
    if original.snapshot is None:
        return original
    relevant = {
        row["event_id"]: row
        for row in events
        if row["type"] == "PREFLIGHT_EVENT_REVIEW"
        and row["snapshot_id"] == original.snapshot.snapshot_id
    }
    decision = next(
        (
            row
            for row in reversed(events)
            if row["type"] == "PREFLIGHT_EVENT_DECISION"
            and row.get("outcome") in _FINAL_OUTCOMES
            and row.get("event_review_ref") in relevant
        ),
        None,
    )
    if decision is None:
        return original
    entry = relevant[decision["event_review_ref"]]
    report = EventReview.model_validate(entry["review"])
    ref = f"permission_event:{entry['event_id']}"
    auth_ref = f"permission_event:{decision['event_id']}"
    clock_row = session.get_one(ClockEventRow, decision["clock_sample_id"])
    data = original.model_copy(deep=True)
    data.instrumented.update(
        {"authorization", "authorization_clock", "authorization_events"}
    )
    data.authorization = Authorization(
        ref=auth_ref,
        snapshot_id=entry["snapshot_id"],
        checked_at=datetime.fromisoformat(decision["occurred_at"]),
        generation=report.live_generation,
        event_cursor=report.upper_cursor,
        outcome="GRANTED" if decision["outcome"] == "APPROVED" else "BLOCKED",
        reason=decision["reason"] or decision["outcome"],
        event_conclusion=(
            "NO_RELEVANT_CHANGES"
            if report.reason == "PREFLIGHT_EVENT_REVIEW_PASSED"
            else "CHANGE"
            if report.reason == RECAPTURE
            else "UNKNOWN"
        ),
        event_labels={
            str(row.event_id): row.classification for row in report.classifications
        },
    )
    data.authorization_clock = ClockReading(
        ref=f"clock_event:{clock_row.id}",
        epoch=clock_row.observation["epoch"],
        health=clock_row.observation["health"],
    )
    assert original.snapshot.environment_id
    data.authorization_events = EventRead(
        ref=ref,
        environment_id=original.snapshot.environment_id,
        events=[
            ChangeEvent.model_validate_json(row.model_dump_json())
            for row in report.events
        ],
        pages=[
            Page(
                ref=f"{ref}/review/pages/{index}",
                payloads_match=True,
                **row.model_dump(mode="json"),
            )
            for index, row in enumerate(report.pages)
        ],
        failures=[f"{ref}/review/read_failure"] if report.read_failure else [],
    )
    if data.coverage and report.coverage is not None:
        data.coverage.rechecked = [
            CoverageEntry(
                ref=f"{ref}/review/coverage/{index}",
                resource_type=row.resource.resource_type,
                resource_id=row.resource.resource_id,
                observation_source=row.observation_source,
                supported_event_types=list(row.supported_event_types),
                coverage_status=row.coverage_status,
                last_event_sequence=row.last_event_sequence,
                version=report.coverage_digest,
            )
            for index, row in enumerate(report.coverage)
        ]
    if report.operations is not None:
        prior = data.operations
        data.operations = Operations(
            ref=f"{ref}/review/operations",
            complete_phases={
                "authorization",
                *(prior.complete_phases if prior else ()),
            },
            rows=[
                *(prior.rows if prior else []),
                *(
                    Operation(
                        ref=f"{ref}/review/operations/{index}",
                        phase="authorization",
                        operation_id=str(row.operation_id),
                        resource=row.resource,
                        state="FAILED"
                        if row.status == "CLOSED_NO_EFFECT"
                        else row.status,
                    )
                    for index, row in enumerate(report.operations)
                ),
            ],
        )
    if original.registration and report.rules:
        data.registration = Registration(
            ref=f"{ref}/review/rules",
            contract=original.registration.contract,
            resources=[
                ResourceRule(
                    ref=f"{ref}/review/rules/{index}",
                    resource=row.resource,
                    relation="INDEPENDENT"
                    if row.independent_fields and not row.watched_fields
                    else "IN_SCOPE",
                    source=row.producer,
                    event_types=list(row.event_types),
                    watched_fields=list(row.watched_fields),
                )
                for index, row in enumerate(report.rules)
                if row.event_types
            ],
        )
    return data
