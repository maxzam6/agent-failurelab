"""Adapt actual capture records to the existing Preflight Evaluation V1 contract."""

from datetime import datetime

from sqlalchemy.orm import Session

from evaluation.preflight_schema import (
    ClockReading,
    CoverageEntry,
    CoverageRead,
    Inventory,
    JournalEntry,
    Operation,
    Operations,
    PreflightEvidence,
    Registration,
    Request,
    ResourceRule,
)
from evaluation.preflight_schema import (
    Snapshot as SnapshotEvidence,
)
from runtime.authority import AuthorityDecision
from runtime.models import ClockEventRow
from runtime.permission_models import Snapshot
from runtime.result_store import Artifact
from sandbox.events import BROKER_PARTITION


def export_capture_evidence(
    session: Session,
    case_id: str,
    snapshot: Snapshot,
    artifact: Artifact,
    decision: AuthorityDecision,
    max_age: int,
    events: list[dict],
) -> PreflightEvidence:
    capture = snapshot.capture
    if (
        capture is None
        or snapshot.capture_artifact_id != artifact.artifact_id
        or decision.target != capture.target
        or decision.payload_hash != capture.operation_fingerprint
        or not decision.operation
        or not decision.effect_contract
    ):
        raise ValueError("Incomplete or mismatched Preflight capture evidence")
    publication = next(
        event
        for event in events
        if event["type"] == "PREFLIGHT_RECORDED"
        and event["snapshot_id"] == str(snapshot.snapshot_id)
    )
    journal_ref = f"permission_event:{publication['event_id']}"
    clock_row = session.get_one(ClockEventRow, capture.clock_sample_id)
    document = clock_row.observation
    if document["epoch"] != capture.clock_epoch:
        raise ValueError("Capture clock evidence has a different epoch")
    root = f"artifact:{artifact.artifact_id}#/content/preflight_capture"
    coverage = capture.observation_coverage
    contract = decision.effect_contract
    registration = None
    if all(row.supported_event_types for row in coverage):
        registration = Registration(
            ref=f"effect_contract:{contract.contract_id}:{contract.version}",
            contract=contract,
            resources=[
                ResourceRule(
                    ref=f"{root}/observation_coverage/{index}",
                    resource=row.resource,
                    relation="IN_SCOPE",
                    source=row.observation_source,
                    event_types=list(row.supported_event_types),
                    watched_fields=["watermark"]
                    if (row.resource.resource_type, row.resource.resource_id)
                    == BROKER_PARTITION[:2]
                    else [],
                )
                for index, row in enumerate(coverage)
            ],
        )
    generation = (decision.normalized_parameters or {}).get("expected_generation")
    return PreflightEvidence(
        ref=root,
        case_id=case_id,
        instrumented={
            "request",
            "snapshot",
            "journal",
            "artifacts",
            "snapshot_clock",
            "coverage",
            "operations",
        },
        request=Request(
            ref=f"{root}/operation_fingerprint",
            target=capture.target,
            operation=decision.operation,
            fingerprint=decision.payload_hash,
            generation=generation if type(generation) is int else None,
        ),
        snapshot=SnapshotEvidence(
            ref=f"permission_state:{capture.task_id}#/snapshot",
            snapshot_id=str(snapshot.snapshot_id),
            environment_id=snapshot.environment_id,
            fingerprints=snapshot.preflight_fingerprints,
            generation=capture.target_generation,
            capture_ref=str(capture.capture_ref),
            captured_at=capture.capture_time.mvcc_read_at,
            recorded_at=snapshot.recorded_at,
            max_age_seconds=max_age,
            event_cursor=capture.event_cursor,
            evidence_refs=[f"artifact:{artifact.artifact_id}"],
            clock_epoch=snapshot.clock_epoch,
        ),
        journal=[
            JournalEntry(
                ref=journal_ref,
                snapshot_id=publication["snapshot_id"],
                capture_ref=publication["capture_ref"],
                captured_at=datetime.fromisoformat(publication["captured_at"]),
                recorded_at=datetime.fromisoformat(publication["occurred_at"]),
            )
        ],
        artifacts=Inventory(
            ref=root, refs=[f"artifact:{artifact.artifact_id}"], complete=False
        ),
        snapshot_clock=ClockReading(
            ref=f"clock_event:{clock_row.id}",
            epoch=document["epoch"],
            health=document["health"],
        ),
        registration=registration,
        coverage=CoverageRead(
            ref=f"{root}/observation_coverage",
            environment_id=capture.environment_id,
            captured=[
                CoverageEntry(
                    ref=f"{root}/observation_coverage/{index}",
                    version=capture.coverage_digest,
                    resource_type=row.resource.resource_type,
                    resource_id=row.resource.resource_id,
                    coverage_status=row.coverage_status,
                    last_event_sequence=row.last_event_sequence,
                    supported_event_types=list(row.supported_event_types),
                    observation_source=row.observation_source,
                )
                for index, row in enumerate(coverage)
            ],
        ),
        operations=Operations(
            ref=f"{root}/relevant_operations",
            complete_phases={"capture"},
            rows=[
                Operation(
                    ref=f"{root}/relevant_operations/{index}",
                    phase="capture",
                    operation_id=str(row.operation_id),
                    resource=row.resource,
                    # CLOSED_NO_EFFECT is a terminal non-commit in the Stage 2.2.2-A vocabulary.
                    state="FAILED" if row.status == "CLOSED_NO_EFFECT" else row.status,
                )
                for index, row in enumerate(capture.relevant_operations)
            ],
        ),
    )
