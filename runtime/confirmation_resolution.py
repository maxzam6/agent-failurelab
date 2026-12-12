"""Deterministic resolution proof for narrowly registered confirmation questions."""

from collections.abc import Iterable
from uuid import UUID

from pydantic import ValidationError

from gateway.sandbox_tools import SANDBOX_PRODUCER
from runtime.preflight_capture import PreflightCapture
from runtime.repair_confirmation import ConfirmationBatch
from runtime.result_store import LedgerItem, RepairSource
from sandbox.broker_provenance import (
    BROKER_PARSER_SOURCE,
    BROKER_RECORD_TOOL,
    BROKER_SCHEMA_SOURCE,
    ParserComparison,
    SchemaVerification,
    analyze_broker_record,
    read_analysis,
    read_broker_record,
)
from sandbox.events import OFFSET
from sandbox.scenario import TOPIC

RECORD_QUESTION = (
    "Does the scoped Broker record pass schema validation and parse in v1 but not v2?"
)
RECORD_PENDING = (
    "Schema validation passed for the scoped record; parser comparison is pending."
)
RECORD_RESOLVED = "The scoped Broker record passes schema validation; v1 accepts it and v2 rejects it."


def _captured_scope(
    batch: ConfirmationBatch, source: RepairSource
) -> tuple[str, int] | None:
    rows = [
        row
        for row in source.artifacts
        if row.execution_id == batch.execution_id
        and row.artifact_id not in source.invalid_artifact_ids
    ]
    report = next(
        (row for row in rows if row.artifact_id == batch.report_artifact_id), None
    )
    if (
        report is None
        or report.artifact_type != "CONCLUSION"
        or not isinstance(report.content, dict)
    ):
        return None
    readiness = report.content.get("repair_readiness")
    handoff = readiness.get("proposal") if isinstance(readiness, dict) else None
    if not isinstance(handoff, dict) or not isinstance(
        refs := handoff.get("evidence_refs"), list
    ):
        return None

    # The hard Prepare gate verified the Capture cited by this report and
    # handoff. Do not derive the expected scope from the submitted Broker proof.
    scopes: set[tuple[str, int]] = set()
    report_refs = set(report.references)
    for row in rows:
        if (
            row.artifact_id not in report_refs
            or str(row.artifact_id) not in refs
            or row.artifact_type not in {"OBSERVATION", "EVIDENCE"}
            or row.producer_kind not in {"TOOL", "RUNTIME", "EXTERNAL_SYSTEM"}
            or not isinstance(row.content, dict)
            or "preflight_capture" not in row.content
        ):
            continue
        try:
            capture = PreflightCapture.model_validate(row.content["preflight_capture"])
        except ValidationError:
            continue
        if (
            capture.task_id != batch.task_id
            or capture.operation_fingerprint != batch.operation_fingerprint
            or capture.target.resource_id != handoff.get("target")
            or capture.environment_id != capture.target.environment_id
            or not capture.deployment_eligible
            or capture.unresolved_operations
        ):
            continue
        for state in capture.resource_states:
            offset = state.state.get("offset")
            lag = state.state.get("lag")
            if (
                state.resource.key == (capture.environment_id, *OFFSET[:2])
                and type(offset) is int
                and type(lag) is int
                and lag > 0
            ):
                scopes.add((capture.environment_id, offset))
    return next(iter(scopes)) if len(scopes) == 1 else None


def verified_resolution(
    batch: ConfirmationBatch,
    source: RepairSource,
    before: LedgerItem,
    refs: Iterable[UUID],
) -> LedgerItem | None:
    """Resolve only registered propositions with deterministically anchored evidence."""
    if before.question != RECORD_QUESTION or before.finding != RECORD_PENDING:
        from agent.canary_evidence import resolve_canary_observation

        return resolve_canary_observation(batch, source, before, refs)
    artifacts = {
        row.artifact_id: row
        for row in source.artifacts
        if row.execution_id == batch.execution_id
        and row.producer_id == SANDBOX_PRODUCER
        and row.producer_kind == "TOOL"
        and row.artifact_id not in source.invalid_artifact_ids
    }
    refs = tuple(refs)
    selected = [artifacts[ref] for ref in refs if ref in artifacts]
    pairs = {
        row.source: read_analysis(row.source, row.content)
        for row in selected
        if row.artifact_type == "EVIDENCE"
    }
    schema = pairs.get(BROKER_SCHEMA_SOURCE)
    parser = pairs.get(BROKER_PARSER_SOURCE)
    if not isinstance(schema, SchemaVerification) or not isinstance(
        parser, ParserComparison
    ):
        return None
    root = artifacts.get(schema.source_artifact_id)
    if (
        root is None
        or root.source != BROKER_RECORD_TOOL
        or root.artifact_type != "OBSERVATION"
        or parser.source_artifact_id != root.artifact_id
    ):
        return None
    schema_ids = [
        row.artifact_id
        for row in selected
        if row.source == BROKER_SCHEMA_SOURCE and row.references == [root.artifact_id]
    ]
    parser_ids = [
        row.artifact_id
        for row in selected
        if row.source == BROKER_PARSER_SOURCE and row.references == [root.artifact_id]
    ]
    if (
        len(schema_ids) != 1
        or len(parser_ids) != 1
        or schema_ids[0] not in before.artifact_refs
        or set(refs) - {root.artifact_id, schema_ids[0], parser_ids[0]}
    ):
        return None
    record = read_broker_record(root.content)
    if (
        record is None
        or record.operation_fingerprint != batch.operation_fingerprint
        or record.identity.topic != TOPIC
        or record.identity.partition != 0
        or (record.identity.environment_id, record.identity.offset)
        != _captured_scope(batch, source)
        or (schema, parser)
        != analyze_broker_record(
            record,
            task_id=batch.task_id,
            execution_id=batch.execution_id,
            source_artifact_id=root.artifact_id,
        )
        or not schema.schema_valid
        or not parser.v1_parses
        or parser.v2_parses
    ):
        return None
    return before.model_copy(
        update={
            "status": "RESOLVED",
            "finding": RECORD_RESOLVED,
            "artifact_refs": list(dict.fromkeys([*before.artifact_refs, *refs])),
        }
    )
