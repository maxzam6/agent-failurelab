"""Host-owned Phase 2 bridge from frozen Plan B PREPARED to Stage authorization.

This module never modifies frozen Plan B semantics, never executes Repair, and
never grants execution authority. It verifies Plan B's immutable confirmation
audit trail inside the Stage transaction, binds a single trusted Preflight
Capture across Proposal/Snapshot/Approval/Permit, and enforces distinct
Runtime-managed execution identities.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated
from uuid import UUID, uuid5

from pydantic import Field, ValidationError, model_validator
from sqlalchemy import text
from sqlalchemy.orm import Session

from agent.decisions import Proposal, RepairHandoff
from agent.repair import (
    ROLLBACK_PREPARE_CONTRACT,
    RepairPreparation,
    RepairPrepareRequest,
    preview_repair_evidence,
)
from runtime.authority import (
    AuthorityDecision,
    AuthorityRecord,
    OperationAuthority,
    Principal,
)
from runtime.confirmation_store import (
    ConfirmationRejected,
    ConfirmationStore,
    source_version,
)
from runtime.models import PermissionEventRow
from runtime.permission_models import Snapshot, SnapshotInput
from runtime.permissions import PermissionRuntime
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import Digest, source_digest
from runtime.repair_confirmation import (
    ATTESTED_EVENT,
    TURN_EVENT,
    ConfirmationAttestation,
    ConfirmationBatch,
    ConfirmationTurn,
)
from runtime.result_store import RepairSource
from runtime.service import PostgresRuntime
from sandbox.events import OFFSET

if TYPE_CHECKING:
    from agent.repair_planner import ProposeRepair, RepairProposal

SYSTEM_PERMISSION_ACTOR = "runtime-permission-controller"


class CaptureBinding(Proposal):
    """Single trusted Preflight Capture binding shared across Proposal, Approval, Permit."""

    capture_artifact_id: UUID
    capture_ref: UUID
    capture_digest: Digest
    environment_id: str
    offset: Annotated[int, Field(ge=0, strict=True)]
    task_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    report_artifact_id: UUID
    ledger_revision: Annotated[int, Field(ge=0, strict=True)]
    operation_fingerprint: Digest
    confirmation_batch_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    confirmation_batch_digest: Digest | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    confirmation_attestation_event_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    confirmation_agent_execution_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ExecutionIdentities(AuthorityRecord):
    """Distinct Runtime-managed principals across Investigation, Confirmation, Approval, Execution."""

    investigator: Principal
    confirmation_agent: Principal
    repair_agent: Principal
    human_approver: Principal
    repair_executor: Principal

    @model_validator(mode="after")
    def _check_distinct_roles(self) -> ExecutionIdentities:
        if self.investigator.role != "INVESTIGATION_AGENT":
            raise ValueError("Investigator must have INVESTIGATION_AGENT role")
        if self.confirmation_agent.role != "INVESTIGATION_AGENT":
            raise ValueError("Confirmation agent must have INVESTIGATION_AGENT role")
        if self.repair_agent.role != "REPAIR_AGENT":
            raise ValueError("Repair agent must have REPAIR_AGENT role")
        if not self.human_approver.can_approve:
            raise ValueError("Human approver must have HUMAN_OPERATOR role")
        if not self.repair_executor.can_execute:
            raise ValueError("Repair executor must have SYSTEM_SERVICE role")
        actors = [
            self.investigator.actor_id,
            self.confirmation_agent.actor_id,
            self.repair_agent.actor_id,
            self.human_approver.actor_id,
            self.repair_executor.actor_id,
            SYSTEM_PERMISSION_ACTOR,
        ]
        if len(set(actors)) != len(actors):
            raise ValueError(
                "Investigation, Confirmation, Repair, Human Approval, and Executor identities must be distinct"
            )
        return self


@dataclass(frozen=True)
class VerifiedConfirmationEvidence:
    batch: ConfirmationBatch
    turn: ConfirmationTurn
    attestation_event_id: UUID
    attestations: tuple[ConfirmationAttestation, ...]


@dataclass(frozen=True)
class PublishedRepairProposal:
    proposal_id: UUID
    version: str
    proposal: RepairProposal
    capture_binding: CaptureBinding
    snapshot: Snapshot | None


class BridgeRejection(RuntimeError):
    """Deterministic rejection while bridging frozen Plan B PREPARED to Stage."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def verify_confirmation_in_session(
    session: Session,
    runtime: PostgresRuntime,
    request: RepairPrepareRequest,
    decision: AuthorityDecision,
    source: RepairSource,
    batch_id: UUID,
) -> VerifiedConfirmationEvidence:
    """Re-verify Plan B's immutable confirmation audit trail inside the active DB session."""
    store = ConfirmationStore(runtime)
    try:
        batch = store._batch(session, batch_id)
    except (ConfirmationRejected, ValidationError) as exc:
        raise BridgeRejection(
            str(exc) if isinstance(exc, ConfirmationRejected) else "CONFIRMATION_BATCH_INVALID"
        ) from None
    if (
        batch.task_id != request.task_id
        or batch.action_node_id != request.action_node_id
        or batch.execution_id != request.investigation_execution_id
        or batch.report_artifact_id != request.report_artifact_id
        or batch.operation_fingerprint != decision.payload_hash
        or request.ledger_revision != source.ledger.revision
    ):
        raise BridgeRejection("CONFIRMATION_BINDING_INVALID")
    event = session.get(PermissionEventRow, uuid5(batch_id, ATTESTED_EVENT))
    turn_row = session.get(PermissionEventRow, uuid5(batch_id, TURN_EVENT))
    if (
        event is None
        or turn_row is None
        or event.kind != ATTESTED_EVENT
        or turn_row.kind != TURN_EVENT
    ):
        raise BridgeRejection("CONFIRMATION_ATTESTATION_REQUIRED")
    if event.data.get("batch_digest") != batch.batch_digest or event.data.get(
        "resulting_source_digest"
    ) != source_version(source):
        raise BridgeRejection("CONFIRMATION_SOURCE_CHANGED")
    raw = event.data.get("attestations")
    if not isinstance(raw, list):
        raise BridgeRejection("CONFIRMATION_ATTESTATION_INVALID")
    try:
        attestations = tuple(
            ConfirmationAttestation.model_validate(entry) for entry in raw
        )
        bound_turn = ConfirmationTurn.model_validate(turn_row.data.get("turn"))
    except ValidationError:
        raise BridgeRejection("CONFIRMATION_ATTESTATION_INVALID") from None
    if (
        event.task_id != batch.task_id
        or turn_row.task_id != batch.task_id
        or bound_turn.batch_id != batch.batch_id
        or bound_turn.actor_id != runtime.actor_id
        or bound_turn.agent_execution_id == request.investigation_execution_id
        or len(attestations) != len(batch.items)
        or {a.item_id: a.finding_id for a in attestations}
        != {i.item_id: i.finding_id for i in batch.items}
        or any(
            not a.digest_valid()
            or a.batch_id != batch_id
            or a.agent_execution_id != bound_turn.agent_execution_id
            or a.operation_fingerprint != batch.operation_fingerprint
            or a.source_ledger_revision != batch.source_ledger_revision
            or a.current_ledger_revision != source.ledger.revision
            for a in attestations
        )
        or source.ledger.revision != event.data.get("current_ledger_revision")
    ):
        raise BridgeRejection("CONFIRMATION_ATTESTATION_INVALID")
    items = {item.item_id: item for item in batch.items}
    if any(
        items[entry.item_id].required_disposition == "RESOLVED"
        and entry.disposition != "RESOLVED"
        for entry in attestations
    ):
        raise BridgeRejection("CONFIRMATION_ATTESTATION_INVALID")
    try:
        store._inspect_resolutions(session, batch, source, attestations, event.event_id)
    except (ConfirmationRejected, ValidationError) as exc:
        raise BridgeRejection(
            str(exc)
            if isinstance(exc, ConfirmationRejected)
            else "CONFIRMATION_RESOLUTION_PROOF_REQUIRED"
        ) from None
    return VerifiedConfirmationEvidence(
        batch=batch,
        turn=bound_turn,
        attestation_event_id=event.event_id,
        attestations=attestations,
    )


def extract_capture_binding(
    source: RepairSource,
    preparation: RepairPreparation,
    decision: AuthorityDecision,
    *,
    confirmation: VerifiedConfirmationEvidence | None = None,
) -> tuple[CaptureBinding, PreflightCapture]:
    """Derive a single verified PreflightCapture binding from the verified preparation."""
    captures = next(
        (
            check.evidence_refs
            for check in preparation.preconditions
            if check.check == "ROLLBACK_PREFLIGHT_CAPTURE_REQUIRED"
            and check.state == "MET"
        ),
        [],
    )
    if len(captures) != 1:
        raise BridgeRejection("UNIQUE_PREFLIGHT_CAPTURE_REQUIRED")
    capture_artifact_id = captures[0]
    if capture_artifact_id in source.invalid_artifact_ids:
        raise BridgeRejection("PREFLIGHT_CAPTURE_INVALIDATED")
    artifact = next(
        (row for row in source.artifacts if row.artifact_id == capture_artifact_id),
        None,
    )
    if (
        artifact is None
        or artifact.execution_id != preparation.request.investigation_execution_id
        or not isinstance(artifact.content, dict)
        or "preflight_capture" not in artifact.content
    ):
        raise BridgeRejection("PREFLIGHT_CAPTURE_UNAVAILABLE")
    try:
        capture = PreflightCapture.model_validate(artifact.content["preflight_capture"])
    except ValidationError:
        raise BridgeRejection("PREFLIGHT_CAPTURE_INVALID") from None
    contract = decision.effect_contract
    if (
        contract is None
        or not decision.payload_hash
        or capture.task_id != preparation.request.task_id
        or capture.target != contract.target
        or capture.environment_id != contract.target.environment_id
        or capture.operation_fingerprint != decision.payload_hash
        or not capture.deployment_eligible
        or capture.unresolved_operations
    ):
        raise BridgeRejection("PREFLIGHT_CAPTURE_MISMATCH")
    offsets = {
        offset
        for row in capture.resource_states
        if row.resource.key == (capture.environment_id, *OFFSET[:2])
        and type(offset := row.state.get("offset")) is int
        and type(lag := row.state.get("lag")) is int
        and lag > 0
    }
    if len(offsets) != 1:
        raise BridgeRejection("PREFLIGHT_CAPTURE_OFFSET_UNAVAILABLE")
    offset = next(iter(offsets))
    capture_digest = source_digest(capture.model_dump(mode="json"))
    req = preparation.request
    binding = CaptureBinding(
        capture_artifact_id=capture_artifact_id,
        capture_ref=capture.capture_ref,
        capture_digest=capture_digest,
        environment_id=capture.environment_id,
        offset=offset,
        task_id=req.task_id,
        action_node_id=req.action_node_id,
        investigation_execution_id=req.investigation_execution_id,
        report_artifact_id=req.report_artifact_id,
        ledger_revision=req.ledger_revision,
        operation_fingerprint=decision.payload_hash,
        confirmation_batch_id=confirmation.batch.batch_id if confirmation else None,
        confirmation_batch_digest=(
            confirmation.batch.batch_digest if confirmation else None
        ),
        confirmation_attestation_event_id=(
            confirmation.attestation_event_id if confirmation else None
        ),
        confirmation_agent_execution_id=(
            confirmation.turn.agent_execution_id if confirmation else None
        ),
    )
    return binding, capture


def revalidate_prepared_in_session(
    session: Session,
    runtime: PostgresRuntime,
    request: RepairPrepareRequest,
    decision: AuthorityDecision,
    source: RepairSource,
    *,
    trusted_sources: frozenset[tuple[str, str]],
    confirmation_batch_id: UUID | None = None,
) -> tuple[
    RepairPreparation,
    CaptureBinding | None,
    PreflightCapture | None,
    VerifiedConfirmationEvidence | None,
]:
    """Deterministic Stage-side revalidation that respects frozen Plan B confirmations.

    - Without `confirmation_batch_id`, any blocker (including legacy
      ACTION_FINDING_UNRESOLVED or revision mismatch) fails closed untouched.
    - With `confirmation_batch_id`, Plan B's raw audit trail is re-verified from
      PostgreSQL (never trusting a bare PREPARED label), all HARD_BLOCKs remain
      unbypassable, RESOLVED revisions re-check pinned report/receipts plus
      recomputed Broker proof, and only attested ACKNOWLEDGED_RESIDUAL_RISK
      findings clear their non-hard blocker.
    """
    if confirmation_batch_id is None:
        current = preview_repair_evidence(
            source, request, decision, trusted_sources=trusted_sources
        )
        if (
            current.blockers
            or not current.claim_adjudication_id
            or not current.verified_evidence_refs
        ):
            return current, None, None, None
        current.preparation_result = "PREPARED"
        binding, capture = extract_capture_binding(source, current, decision)
        return current, binding, capture, None

    confirmation = verify_confirmation_in_session(
        session, runtime, request, decision, source, confirmation_batch_id
    )
    batch = confirmation.batch
    if source.ledger.revision != batch.source_ledger_revision:
        probe = preview_repair_evidence(
            source, request, decision, trusted_sources=trusted_sources
        )
        if any(
            blocker.code != "CURRENT_INVESTIGATION_REPORT_REQUIRED"
            for blocker in probe.blockers
        ):
            return probe, None, None, confirmation
        pinned_request = request.model_copy(
            update={"ledger_revision": batch.source_ledger_revision}
        )
        pinned_source = source.model_copy(
            update={
                "ledger": source.ledger.model_copy(
                    update={"revision": batch.source_ledger_revision}
                )
            }
        )
        current = preview_repair_evidence(
            pinned_source, pinned_request, decision, trusted_sources=trusted_sources
        )
        current.request = request
    else:
        current = preview_repair_evidence(
            source, request, decision, trusted_sources=trusted_sources
        )

    acknowledged = {
        entry.finding_id
        for entry in confirmation.attestations
        if entry.disposition == "ACKNOWLEDGED_RESIDUAL_RISK"
    }
    current.blockers = [
        blocker
        for blocker in current.blockers
        if blocker.classification == "HARD_BLOCK"
        or not blocker.finding_refs
        or not set(blocker.finding_refs) <= acknowledged
    ]
    if (
        current.blockers
        or not current.claim_adjudication_id
        or not current.verified_evidence_refs
    ):
        return current, None, None, confirmation

    current.preparation_result = "PREPARED"
    binding, capture = extract_capture_binding(
        source, current, decision, confirmation=confirmation
    )
    return current, binding, capture, confirmation


def build_proposal_draft(
    source: RepairSource,
    preparation: RepairPreparation,
    decision: AuthorityDecision,
) -> ProposeRepair:
    """Build a deterministic structured ProposeRepair draft from verified Plan B output."""
    from agent.repair_planner import CandidatePlan, ProposeRepair, registered_action_id

    contract = decision.effect_contract
    if contract is None or decision.normalized_parameters is None:
        raise BridgeRejection("TRUSTED_ACTION_CONTRACT_REQUIRED")
    report = next(
        (
            row
            for row in source.artifacts
            if row.artifact_id == preparation.request.report_artifact_id
        ),
        None,
    )
    handoff: RepairHandoff | None = None
    if report is not None and isinstance(report.content, dict):
        readiness = report.content.get("repair_readiness")
        if isinstance(readiness, dict) and isinstance(readiness.get("proposal"), dict):
            try:
                handoff = RepairHandoff.model_validate(readiness["proposal"])
            except ValidationError:
                handoff = None
    generation = decision.normalized_parameters.get("expected_generation")
    expected_gen = generation if type(generation) is int else None
    claim_refs = sorted({entry.claim.claim_id for entry in preparation.claim_verdicts})
    expected_effects = (
        list(handoff.expected_effects[:8])
        if handoff and handoff.expected_effects
        else ["Rollback consumer deployment from v2 to v1 only after human approval."]
    )
    verification = (
        list(handoff.verification_plan[:8])
        if handoff and handoff.verification_plan
        else ["Verify consumer deployment version v1, offset progress, and lag reduction."]
    )
    uncertainties = (
        list(handoff.unresolved_risks[:8])
        if handoff and handoff.unresolved_risks
        else ["Broader operational recovery requires post-repair verification."]
    )
    preconditions = [
        f"{check.check}: {check.state}" for check in preparation.preconditions[:8]
    ] or ["Rollback contract preconditions verified."]
    return ProposeRepair(
        decision="PROPOSE",
        candidate=CandidatePlan(
            action_id=registered_action_id(contract),
            goal=f"Execute {contract.operation} on {contract.target.resource_id} after human approval.",
            expected_generation=expected_gen,
            finding_refs=list(preparation.finding_refs),
            claim_refs=claim_refs,
            evidence_refs=list(preparation.verified_evidence_refs),
            expected_effects=expected_effects,
            preconditions=preconditions,
            side_effects=["Restarts consumer deployment under v1 contract."],
            verification=verification,
            failure_modes=["Rollback rejected if target generation changes."],
            compensation="Re-deploy audited version under separate human approval if required.",
            uncertainties=uncertainties,
            advisory_risk=preparation.actual_risk,
        ),
        selection_reason="Frozen Plan B deterministic Prepare and confirmation verification passed.",
        alternatives=[],
        hold_conditions=[
            "Hold if Preflight Capture, Ledger revision, or target generation changes before execution."
        ],
    )


async def publish_prepared_proposal(
    store: PostgresRuntime,
    authority: OperationAuthority,
    permission: PermissionRuntime,
    preparation: RepairPreparation,
    *,
    trusted_sources: frozenset[tuple[str, str]],
    confirmation_batch_id: UUID | None = None,
    draft: ProposeRepair | None = None,
    publish_snapshot: bool = True,
    timeout_seconds: float = 30.0,
) -> PublishedRepairProposal:
    """Formal host bridge: verify Plan B PREPARED from DB, record Proposal, bind Capture Snapshot.

    Never trusts a bare PREPARED field, never executes Repair, and never grants GRANTED.
    """
    from agent.repair_planner import RepairProposal

    if preparation.preparation_result != "PREPARED" or preparation.blockers:
        raise BridgeRejection("PREPARED_RESULT_REQUIRED")
    request = preparation.request.model_copy(deep=True)
    decision = authority.assess(request.candidate)
    contract = decision.effect_contract
    if (
        contract is None
        or (contract.contract_id, contract.version, contract.operation)
        != ROLLBACK_PREPARE_CONTRACT
        or decision.access != "WRITE"
        or decision.contract_status != "MATCHED"
        or decision.required_authorization != "HUMAN_APPROVAL"
        or decision.risk != "R3"
    ):
        raise BridgeRejection("TRUSTED_ACTION_CONTRACT_REQUIRED")

    def verify_from_db(session: Session):
        session.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
        source = store._repair_source(
            session,
            request.task_id,
            request.action_node_id,
            request.investigation_execution_id,
        )
        verified, binding, capture, confirmation = revalidate_prepared_in_session(
            session,
            store,
            request,
            decision,
            source,
            trusted_sources=trusted_sources,
            confirmation_batch_id=confirmation_batch_id,
        )
        if (
            verified.preparation_result != "PREPARED"
            or verified.blockers
            or binding is None
            or capture is None
            or verified.claim_adjudication_id != preparation.claim_adjudication_id
            or verified.verified_evidence_refs != preparation.verified_evidence_refs
            or verified.preconditions != preparation.preconditions
        ):
            raise BridgeRejection("PREPARED_EVIDENCE_UNVERIFIED")
        return source, verified, binding, capture, confirmation

    source, verified, binding, capture, _ = await store._run(verify_from_db)
    verified.next_required_action = "REQUEST_HUMAN_APPROVAL"
    proposal_draft = draft or build_proposal_draft(source, verified, decision)
    proposal = RepairProposal(
        draft=proposal_draft,
        preparation=verified,
        alternative_action_ids=[],
        confirmation_batch_id=confirmation_batch_id,
        capture_binding=binding,
    )
    payload = proposal.model_dump(mode="json")
    version = source_digest(payload)
    proposal_id = await store._record_prepared_repair(
        task_id=request.task_id,
        action_node_id=request.action_node_id,
        execution_id=request.investigation_execution_id,
        proposal=payload,
        expected_source=source,
        timeout_seconds=timeout_seconds,
    )
    snapshot: Snapshot | None = None
    if publish_snapshot:
        snapshot = await permission.publish_snapshot(
            request.task_id,
            SnapshotInput(
                capture=capture,
                capture_artifact_id=binding.capture_artifact_id,
                environment_id=binding.environment_id,
                reference=f"capture:{binding.capture_ref}",
                preflight_fingerprints=[binding.operation_fingerprint],
                recoverable=True,
            ),
        )
    return PublishedRepairProposal(
        proposal_id=proposal_id,
        version=version,
        proposal=proposal,
        capture_binding=binding,
        snapshot=snapshot,
    )
