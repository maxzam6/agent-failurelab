"""Shared deterministic evidence contract for diagnostic-canary handoffs."""

from collections.abc import Iterable
from uuid import UUID

from pydantic import ValidationError

from agent.decisions import RepairHandoff
from runtime.authority import OperationProposal
from runtime.preflight_capture import PreflightCapture
from runtime.result_store import ActionLedger, Artifact
from sandbox.authority import CANARY_CONTRACTS
from sandbox.diagnostic_canary import CANARY_STATE, canary_state_allows_operation
from sandbox.operations import CanaryBusinessRequest

CANARY_CAPTURE_PRODUCER = "autonomous-canary-preflight"
CANARY_READER = "sandbox-canary-reader"
CANARY_INSPECT = "inspect_diagnostic_canary"


class CanaryEvidenceError(ValueError):
    pass


def validate_canary_handoff(
    handoff: RepairHandoff,
    candidate: OperationProposal,
    ledger: ActionLedger,
    artifacts: Iterable[Artifact],
    report_refs: Iterable[UUID],
    *,
    task_id: UUID,
    execution_id: UUID,
) -> UUID:
    target = candidate.target
    contract = CANARY_CONTRACTS.get(candidate.operation)
    if (
        contract is None
        or set(candidate.parameters) != {"expected_generation"}
        or (target.resource_type, target.resource_id) != CANARY_STATE[:2]
        or handoff.readiness != "READY"
        or handoff.action_type != candidate.operation
        or handoff.target != target.resource_id
        or handoff.claims
        or handoff.approval_required is True
        or handoff.risk in {"MODERATE", "HIGH_OR_IRREVERSIBLE"}
    ):
        raise CanaryEvidenceError("CANARY_HANDOFF_INCOMPLETE")
    if handoff.unresolved_risks:
        raise CanaryEvidenceError("CANARY_UNRESOLVED_RISKS")
    if len(handoff.evidence_refs) != 1:
        raise CanaryEvidenceError("CANARY_HANDOFF_EVIDENCE_MISMATCH")
    capture_ref = handoff.evidence_refs[0]
    report = set(report_refs)
    if capture_ref not in report or any(
        check.state != "MET" or set(check.evidence_refs) != {capture_ref}
        for check in handoff.preconditions
    ):
        raise CanaryEvidenceError("CANARY_HANDOFF_EVIDENCE_MISMATCH")
    findings = {item.item_id: item for item in ledger.items}
    if not handoff.finding_refs or any(
        (item := findings.get(ref)) is None
        or not item.finding.strip()
        or item.status.partition(":")[0].strip().upper() != "RESOLVED"
        or capture_ref not in item.artifact_refs
        for ref in handoff.finding_refs
    ):
        raise CanaryEvidenceError("CANARY_FINDING_CAPTURE_MISMATCH")
    scoped = {
        row.artifact_id: row for row in artifacts if row.execution_id == execution_id
    }
    row = scoped.get(capture_ref)
    if (
        row is None
        or row.producer_kind != "RUNTIME"
        or row.producer_id != CANARY_CAPTURE_PRODUCER
        or row.source != "capture"
        or row.artifact_type not in {"OBSERVATION", "EVIDENCE"}
        or not isinstance(row.content, dict)
    ):
        raise CanaryEvidenceError("CANARY_PREFLIGHT_CAPTURE_REQUIRED")
    try:
        capture = PreflightCapture.model_validate(row.content.get("preflight_capture"))
        request = CanaryBusinessRequest.model_validate(
            {
                "environment_id": target.environment_id,
                "resource_id": target.resource_id,
                "action": candidate.operation,
                **candidate.parameters,
            }
        )
    except ValidationError as exc:
        raise CanaryEvidenceError("CANARY_PREFLIGHT_CAPTURE_REQUIRED") from exc
    if (
        capture.task_id != task_id
        or capture.environment_id != target.environment_id
        or capture.target != target
        or (capture.contract_id, capture.contract_version) != contract[:2]
        or capture.operation_fingerprint != request.fingerprint()
        or not capture.deployment_eligible
        or capture.unresolved_operations
        or any(
            len(rows) != 1
            for rows in (
                capture.resource_states,
                capture.resource_generations,
                capture.observation_coverage,
            )
        )
        or capture.resource_states[0].resource != target
        or capture.resource_generations[0].resource != target
        or capture.resource_generations[0].generation != request.expected_generation
        or capture.observation_coverage[0].resource != target
        or capture.observation_coverage[0].coverage_status != "COMPLETE_WITHIN_CONTRACT"
    ):
        raise CanaryEvidenceError("CANARY_PREFLIGHT_CAPTURE_SCOPE_MISMATCH")
    state = capture.resource_states[0].state
    if (
        type(state.get("generation")) is not int
        or state.get("generation") != request.expected_generation
        or not canary_state_allows_operation(
            state.get("collection_enabled"),
            state.get("pause_reason"),
            candidate.operation,
        )
    ):
        raise CanaryEvidenceError("CANARY_OPERATION_INHIBITED")
    observations = [
        row
        for ref, row in scoped.items()
        if ref in report
        and row.artifact_type == "OBSERVATION"
        and row.producer_kind == "TOOL"
        and row.producer_id == CANARY_READER
        and row.source == CANARY_INSPECT
    ]
    if not observations:
        raise CanaryEvidenceError("CANARY_OBSERVATION_REQUIRED")
    for obs in observations:
        data = obs.content
        if (
            not isinstance(data, dict)
            or data.get("service_id") != target.resource_id
            or data.get("environment_id") != target.environment_id
            or data.get("completeness") != "COMPLETE"
            or type(data.get("generation")) is not int
            or data.get("generation") != request.expected_generation
            or data.get("collection_enabled") is not state["collection_enabled"]
            or data.get("pause_reason") != state["pause_reason"]
        ):
            raise CanaryEvidenceError("CANARY_OBSERVATION_SCOPE_MISMATCH")
    return capture_ref


def declared_canary_risks(
    artifacts: Iterable[Artifact], actor_id: str, execution_id: UUID
) -> list[str]:
    return list(
        dict.fromkeys(
            risk
            for row in artifacts
            if row.execution_id == execution_id
            and row.source == "canary-risk-declaration"
            and row.artifact_type == "DECISION"
            and row.producer_kind == "AGENT"
            and row.producer_id == actor_id
            and isinstance(row.content, dict)
            and isinstance(risks := row.content.get("unresolved_risks"), list)
            for risk in risks
            if isinstance(risk, str)
        )
    )
