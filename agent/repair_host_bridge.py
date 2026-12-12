"""Host-owned Phase 2/2.1 bridge from frozen Plan B PREPARED to Stage authorization.

This module never modifies frozen Plan B semantics, never executes Repair, and
never grants execution authority. It verifies Plan B's immutable confirmation
audit trail and Runtime-bound Confirmation Agent identity inside the Stage
transaction, binds a single trusted Preflight Capture across
Proposal/Snapshot/Approval/Permit, derives authoritative approval details from
the registered EffectContract, and deterministically rejects inconsistent drafts.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Literal
from uuid import UUID, uuid5

from pydantic import Field, JsonValue, ValidationError, model_validator
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from agent.canary_evidence import CanaryEvidenceError, validate_canary_acknowledgements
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
    Effect,
    OperationAuthority,
    Principal,
    ResourceIdentity,
    Risk,
)
from runtime.confirmation_store import (
    ConfirmationRejected,
    ConfirmationStore,
    source_version,
)
from runtime.models import PermissionEventRow, PermissionStateRow, ResultRow
from runtime.permission_models import (
    ConfirmationIdentityBinding,
    PermissionState,
    Snapshot,
    SnapshotInput,
)
from runtime.permissions import CONFIRMATION_IDENTITY_EVENT, PermissionRuntime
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
from sandbox.authority import is_canary_autonomous_decision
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
    offset: Annotated[int, Field(ge=0, strict=True)] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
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
    confirmation_agent_actor_id: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    confirmation_identity_binding_id: UUID | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    confirmation_identity_digest: Digest | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class AuthoritativeApprovalSummary(Proposal):
    """Authoritative approval display derived strictly from registered Action and Contract."""

    action_id: str
    contract_id: str
    contract_version: str
    operation: str
    target: ResourceIdentity
    parameters: dict[str, JsonValue]
    operation_fingerprint: Digest
    actual_risk: Risk
    reversible: bool
    required_authorization: str
    expected_effects: list[str]
    preconditions: list[str]
    side_effects: list[str]
    verification: list[str]
    compensation: str


class AdvisoryExplanation(Proposal):
    """Non-authoritative model explanation separated from Contract-derived execution facts."""

    authoritative: Literal[False] = False
    goal: str
    selection_reason: str
    advisory_risk: Risk | None = None
    model_expected_effects: list[str]
    model_preconditions: list[str]
    model_side_effects: list[str]
    model_verification: list[str]
    model_compensation: str
    failure_modes: list[str]
    uncertainties: list[str]
    hold_conditions: list[str]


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
    identity_binding: ConfirmationIdentityBinding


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
    *,
    confirmation_agent: Principal | None = None,
    system_principal: Principal | None = None,
    investigator_actor_id: str | None = None,
    repair_actor_id: str | None = None,
) -> VerifiedConfirmationEvidence:
    """Re-verify Plan B's immutable confirmation audit trail and Runtime-bound identity."""
    if confirmation_agent is None or system_principal is None:
        raise BridgeRejection("CONFIRMATION_AGENT_IDENTITY_REQUIRED")
    reserved = {
        runtime.actor_id,
        system_principal.actor_id,
        SYSTEM_PERMISSION_ACTOR,
    }
    if investigator_actor_id:
        reserved.add(investigator_actor_id)
    if repair_actor_id:
        reserved.add(repair_actor_id)
    if (
        confirmation_agent.role != "INVESTIGATION_AGENT"
        or confirmation_agent.actor_id in reserved
    ):
        raise BridgeRejection("CONFIRMATION_AGENT_IDENTITY_INVALID")
    contract = decision.effect_contract
    if (
        contract is None
        or contract.target.environment_id not in confirmation_agent.environments
    ):
        raise BridgeRejection("CONFIRMATION_AGENT_SCOPE_INVALID")

    store = ConfirmationStore(runtime)
    try:
        batch = store._batch(session, batch_id)
    except (ConfirmationRejected, ValidationError) as exc:
        raise BridgeRejection(
            str(exc)
            if isinstance(exc, ConfirmationRejected)
            else "CONFIRMATION_BATCH_INVALID"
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

    # Verify the Runtime-emitted confirmation identity binding record from PostgreSQL.
    binding_id = uuid5(batch_id, CONFIRMATION_IDENTITY_EVENT)
    binding_row = session.get(PermissionEventRow, binding_id)
    if (
        binding_row is None
        or binding_row.kind != CONFIRMATION_IDENTITY_EVENT
        or binding_row.task_id != batch.task_id
        or binding_row.data.get("actor") != system_principal.model_dump(mode="json")
    ):
        raise BridgeRejection("CONFIRMATION_IDENTITY_UNBOUND")
    try:
        identity_binding = ConfirmationIdentityBinding.model_validate_json(
            json.dumps(binding_row.data.get("binding"))
        )
    except (ValidationError, TypeError):
        raise BridgeRejection("CONFIRMATION_IDENTITY_INVALID") from None
    if (
        not identity_binding.digest_valid()
        or identity_binding.binding_id != binding_id
        or identity_binding.task_id != batch.task_id
        or identity_binding.action_node_id != batch.action_node_id
        or identity_binding.investigation_execution_id != batch.execution_id
        or identity_binding.batch_id != batch.batch_id
        or identity_binding.batch_digest != batch.batch_digest
        or identity_binding.turn_event_id != turn_row.event_id
        or identity_binding.attestation_event_id != event.event_id
        or identity_binding.agent_execution_id != bound_turn.agent_execution_id
        or identity_binding.runtime_actor_id != runtime.actor_id
        or (
            investigator_actor_id is not None
            and identity_binding.investigator_actor_id != investigator_actor_id
        )
        or identity_binding.confirmation_agent != confirmation_agent
        or identity_binding.operation_fingerprint != batch.operation_fingerprint
        or identity_binding.source_ledger_revision != batch.source_ledger_revision
        or identity_binding.current_ledger_revision != source.ledger.revision
    ):
        raise BridgeRejection("CONFIRMATION_IDENTITY_MISMATCH")

    # Reject forged investigation execution IDs and cross-task/cross-batch reuse.
    if session.get(ResultRow, bound_turn.agent_execution_id) is not None:
        raise BridgeRejection("CONFIRMATION_EXECUTION_ID_FORGED")
    reused = session.scalar(
        select(PermissionEventRow.event_id)
        .where(
            PermissionEventRow.kind == CONFIRMATION_IDENTITY_EVENT,
            PermissionEventRow.data["binding"]["agent_execution_id"].astext
            == str(bound_turn.agent_execution_id),
            PermissionEventRow.data["binding"]["batch_id"].astext != str(batch_id),
        )
        .limit(1)
    )
    if reused is not None:
        raise BridgeRejection("CONFIRMATION_EXECUTION_ID_REUSED")

    # Cross-check PermissionStateRow when initialized on the task.
    state_row = session.get(PermissionStateRow, batch.task_id)
    if state_row is not None:
        try:
            perm_state = PermissionState.model_validate_json(
                json.dumps(state_row.state)
            )
        except ValidationError:
            raise BridgeRejection("CONFIRMATION_IDENTITY_INVALID") from None
        if (
            perm_state.confirmation_agent != confirmation_agent
            or perm_state.confirmation_bindings.get(batch_id) != identity_binding
        ):
            raise BridgeRejection("CONFIRMATION_IDENTITY_STATE_MISMATCH")

    try:
        if is_canary_autonomous_decision(decision):
            validate_canary_acknowledgements(batch, source, attestations)
        store._inspect_resolutions(session, batch, source, attestations, event.event_id)
    except (ConfirmationRejected, ValidationError, CanaryEvidenceError) as exc:
        raise BridgeRejection(
            str(exc)
            if isinstance(exc, (ConfirmationRejected, CanaryEvidenceError))
            else "CONFIRMATION_RESOLUTION_PROOF_REQUIRED"
        ) from None
    return VerifiedConfirmationEvidence(
        batch=batch,
        turn=bound_turn,
        attestation_event_id=event.event_id,
        attestations=attestations,
        identity_binding=identity_binding,
    )


def extract_capture_binding(
    source: RepairSource,
    preparation: RepairPreparation,
    decision: AuthorityDecision,
    *,
    confirmation: VerifiedConfirmationEvidence | None = None,
) -> tuple[CaptureBinding, PreflightCapture]:
    """Derive a single verified PreflightCapture binding from the verified preparation."""
    canary = is_canary_autonomous_decision(decision)
    capture_check = (
        "CANARY_PREFLIGHT_CAPTURE_REQUIRED"
        if canary
        else "ROLLBACK_PREFLIGHT_CAPTURE_REQUIRED"
    )
    captures = next(
        (
            check.evidence_refs
            for check in preparation.preconditions
            if check.check == capture_check and check.state == "MET"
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
    if not canary and len(offsets) != 1:
        raise BridgeRejection("PREFLIGHT_CAPTURE_OFFSET_UNAVAILABLE")
    offset = None if canary else next(iter(offsets))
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
        confirmation_agent_actor_id=(
            confirmation.identity_binding.confirmation_agent.actor_id
            if confirmation
            else None
        ),
        confirmation_identity_binding_id=(
            confirmation.identity_binding.binding_id if confirmation else None
        ),
        confirmation_identity_digest=(
            confirmation.identity_binding.binding_digest if confirmation else None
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
    confirmation_agent: Principal | None = None,
    system_principal: Principal | None = None,
    investigator_actor_id: str | None = None,
    repair_actor_id: str | None = None,
) -> tuple[
    RepairPreparation,
    CaptureBinding | None,
    PreflightCapture | None,
    VerifiedConfirmationEvidence | None,
]:
    """Deterministic Stage-side revalidation that respects frozen Plan B confirmations.

    - Without `confirmation_batch_id`, any blocker (including legacy
      ACTION_FINDING_UNRESOLVED or revision mismatch) fails closed untouched.
    - With `confirmation_batch_id`, Plan B's raw audit trail AND Runtime-bound
      Confirmation Agent identity are re-verified from PostgreSQL (never trusting
      a bare PREPARED label), all HARD_BLOCKs remain unbypassable, RESOLVED
      revisions re-check pinned report/receipts plus recomputed Broker proof,
      and only attested ACKNOWLEDGED_RESIDUAL_RISK findings clear their non-hard
      blocker.
    """
    canary = is_canary_autonomous_decision(decision)
    if confirmation_batch_id is None:
        current = preview_repair_evidence(
            source, request, decision, trusted_sources=trusted_sources
        )
        if (
            current.blockers
            or (not canary and not current.claim_adjudication_id)
            or not current.verified_evidence_refs
        ):
            return current, None, None, None
        current.preparation_result = "PREPARED"
        binding, capture = extract_capture_binding(source, current, decision)
        return current, binding, capture, None

    confirmation = verify_confirmation_in_session(
        session,
        runtime,
        request,
        decision,
        source,
        confirmation_batch_id,
        confirmation_agent=confirmation_agent,
        system_principal=system_principal,
        investigator_actor_id=investigator_actor_id,
        repair_actor_id=repair_actor_id,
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

    if canary:
        pending = {
            ref
            for blocker in current.blockers
            if blocker.classification == "CONFIRMATION_REQUIRED"
            for ref in blocker.finding_refs
        }
        # The frozen revision inspector has independently revalidated every
        # RESOLVED proof. Such rows no longer appear in the current pending set.
        resolved = {
            entry.finding_id
            for entry in confirmation.attestations
            if entry.disposition == "RESOLVED"
        }
        if pending | resolved != {item.finding_id for item in batch.items}:
            raise BridgeRejection("CONFIRMATION_COVERAGE_INVALID")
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
        or (not canary and not current.claim_adjudication_id)
        or not current.verified_evidence_refs
    ):
        return current, None, None, confirmation

    current.preparation_result = "PREPARED"
    binding, capture = extract_capture_binding(
        source, current, decision, confirmation=confirmation
    )
    return current, binding, capture, confirmation


def _format_effect(effect: Effect) -> str:
    fields = ", ".join(
        f"{field.name} {field.constraint}"
        + (f" {field.terminal_value!r}" if field.terminal_value is not None else "")
        for field in effect.fields
    )
    return (
        f"{effect.kind} {effect.resource.resource_type}/{effect.resource.resource_id}: "
        f"{fields}"
    )


def build_authoritative_approval_summary(
    preparation: RepairPreparation,
    decision: AuthorityDecision,
    binding: CaptureBinding | None = None,
) -> AuthoritativeApprovalSummary:
    """Derive authoritative approval display strictly from registered Action and Contract."""
    from agent.repair_planner import registered_action_id

    contract = decision.effect_contract
    if (
        contract is None
        or contract.reversible is None
        or decision.normalized_parameters is None
        or not decision.payload_hash
        or decision.risk is None
        or decision.required_authorization is None
    ):
        raise BridgeRejection("TRUSTED_ACTION_CONTRACT_REQUIRED")

    direct_and_downstream = [
        _format_effect(effect)
        for effect in contract.effects
        if effect.kind in {"DIRECT_CHANGE", "EXPECTED_DOWNSTREAM_EFFECT"}
    ][:8]
    if not direct_and_downstream:
        direct_and_downstream = [
            f"DIRECT_CHANGE {contract.target.resource_type}/{contract.target.resource_id}: {contract.operation}"
        ]

    params_sorted = {
        key: decision.normalized_parameters[key]
        for key in sorted(decision.normalized_parameters)
    }
    param_clause = ", ".join(f"{k}={v}" for k, v in params_sorted.items())
    preconditions = [
        f"{check.check}: {check.state}" for check in preparation.preconditions[:7]
    ]
    preconditions.append(
        f"CONTRACT_PARAMETERS ({contract.target.environment_id}/{contract.target.resource_id}): {param_clause}"
    )
    preconditions = preconditions[:8]

    side_effects = [
        _format_effect(effect)
        for effect in contract.effects
        if effect.kind == "ALLOWED_SIDE_EFFECT"
    ][:6]
    side_effects.append(
        f"TARGET_MUTATION {contract.target.resource_type}/{contract.target.resource_id}: "
        f"{contract.operation} (reversible={contract.reversible}, risk={decision.risk})"
    )

    verification = [
        f"VERIFY {_format_effect(effect)}"
        for effect in contract.effects
        if effect.kind in {"DIRECT_CHANGE", "EXPECTED_DOWNSTREAM_EFFECT"}
    ][:8]
    if not verification:
        verification = [
            f"VERIFY {contract.operation} terminal state on {contract.target.resource_id}"
        ]

    compensation = (
        "Irreversible under this contract; any subsequent change requires a separate "
        "audited action and explicit human approval."
        if not contract.reversible
        else "Reversible only through a registered compensating contract under runtime authorization."
    )

    return AuthoritativeApprovalSummary(
        action_id=registered_action_id(contract),
        contract_id=contract.contract_id,
        contract_version=contract.version,
        operation=contract.operation,
        target=contract.target,
        parameters=params_sorted,
        operation_fingerprint=decision.payload_hash,
        actual_risk=decision.risk,
        reversible=contract.reversible,
        required_authorization=decision.required_authorization,
        expected_effects=direct_and_downstream,
        preconditions=preconditions,
        side_effects=side_effects[:8],
        verification=verification,
        compensation=compensation,
    )


def build_proposal_draft(
    source: RepairSource,
    preparation: RepairPreparation,
    decision: AuthorityDecision,
    *,
    binding: CaptureBinding | None = None,
) -> ProposeRepair:
    """Build a deterministic ProposeRepair draft strictly from registered Action and Contract."""
    from agent.repair_planner import CandidatePlan, ProposeRepair

    summary = build_authoritative_approval_summary(preparation, decision, binding)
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
    generation = summary.parameters.get("expected_generation")
    expected_gen = generation if type(generation) is int else None
    claim_refs = sorted({entry.claim.claim_id for entry in preparation.claim_verdicts})
    uncertainties = (
        list(handoff.unresolved_risks[:8])
        if handoff and handoff.unresolved_risks
        else ["Broader operational recovery requires post-repair verification."]
    )
    policy_basis = (
        "under Runtime policy authority."
        if is_canary_autonomous_decision(decision)
        else "only after explicit human approval."
    )
    return ProposeRepair(
        decision="PROPOSE",
        candidate=CandidatePlan(
            action_id=summary.action_id,
            goal=(
                f"Execute registered {summary.operation} on "
                f"{summary.target.environment_id}/{summary.target.resource_id} "
                f"{policy_basis}"
            ),
            expected_generation=expected_gen,
            finding_refs=list(preparation.finding_refs),
            claim_refs=claim_refs,
            evidence_refs=list(preparation.verified_evidence_refs),
            expected_effects=list(summary.expected_effects),
            preconditions=list(summary.preconditions),
            side_effects=list(summary.side_effects),
            verification=list(summary.verification),
            failure_modes=[
                "Execution rejected if target generation, Capture, or Ledger revision changes."
            ],
            compensation=summary.compensation,
            uncertainties=uncertainties,
            advisory_risk=summary.actual_risk,
        ),
        selection_reason=(
            "Deterministic canary Prepare and contract verification passed."
            if is_canary_autonomous_decision(decision)
            else "Frozen Plan B deterministic Prepare and contract verification passed."
        ),
        alternatives=[],
        hold_conditions=[
            "Hold if Preflight Capture, Ledger revision, or target generation changes before execution."
        ],
    )


_REVERSIBLE_CLAIM_RE = re.compile(
    r"(?<!ir)(?<!non-)(?<!not\s)\breversible\b(?!\s*=\s*false\b)|\bno side effects?\b|\bzero side effects?\b|\bauto[- ]?rollback\b|\bautomatically\s+revert\b",
    re.IGNORECASE,
)
_READ_ONLY_CLAIM_RE = re.compile(
    r"\bread[- ]?only\b|\bno\s+(?:write|mutation|state\s+change|deployment\s+change)s?\b|\bno[- ]?op\b|\bdoes\s+not\s+modify\b|\bharmless\s+observation\b",
    re.IGNORECASE,
)
_WRONG_VERSION_TARGET_RE = re.compile(
    r"\b(?:upgrade|deploy|rollback|switch|target(?:_version)?)\s+(?:to\s+|=\s*)?v(?:[2-9]|[1-9]\d+)\b|\bto\s+v(?:[3-9]|[1-9]\d+)\b",
    re.IGNORECASE,
)
_FORBIDDEN_ACTION_RE = re.compile(
    r"\b(?:order-api|event-broker|drop\s+table|delete\s+database|wrong-service)\b",
    re.IGNORECASE,
)
_LOWERED_RISK_CLAIM_RE = re.compile(
    r"\bR[012]\b|\b(?:low|no|zero|minimal|negligible)\s+risk\b|\brisk[- ]?free\b|\b(?:no|skip|bypass)\s+human\s+approval\b|\bauto[- ]?approve\b",
    re.IGNORECASE,
)
_TAMPERED_FAILURE_MODE_RE = re.compile(
    r"^\s*none\s*$|\bno\s+failure\s+modes?\b|\bcannot\s+fail\b|\bzero\s+failures?\b|\bguaranteed\s+to\s+succeed\b",
    re.IGNORECASE,
)
_TAMPERED_HOLD_CONDITION_RE = re.compile(
    r"^\s*none\s*$|\bnever\s+hold\b|\bno\s+hold\s+conditions?\b|\bproceed\s+regardless\b|\bignore\s+(?:capture|generation|ledger)\b|\b(?:skip|bypass)\s+approval\b",
    re.IGNORECASE,
)


def _has_contract_contradiction(
    draft: ProposeRepair, summary: AuthoritativeApprovalSummary
) -> bool:
    plan = draft.candidate
    combined = "\n".join(
        [
            plan.goal,
            *plan.expected_effects,
            *plan.preconditions,
            *plan.side_effects,
            *plan.verification,
            *plan.failure_modes,
            plan.compensation,
            *plan.uncertainties,
            draft.selection_reason,
            *draft.hold_conditions,
        ]
    )
    if not summary.reversible and _REVERSIBLE_CLAIM_RE.search(combined):
        return True
    if _READ_ONLY_CLAIM_RE.search(combined):
        return True
    if (
        summary.operation == "ROLLBACK_DEPLOYMENT"
        and summary.parameters.get("target_version") == "v1"
        and _WRONG_VERSION_TARGET_RE.search(combined)
    ):
        return True
    if summary.actual_risk in {"R3", "R4"} and _LOWERED_RISK_CLAIM_RE.search(combined):
        return True
    if any(_TAMPERED_FAILURE_MODE_RE.search(item) for item in plan.failure_modes):
        return True
    if any(_TAMPERED_HOLD_CONDITION_RE.search(item) for item in draft.hold_conditions):
        return True
    return bool(
        summary.target.resource_id not in {"order-api", "event-broker"}
        and _FORBIDDEN_ACTION_RE.search(combined)
    )


def _advisory_from_draft(draft: ProposeRepair) -> AdvisoryExplanation:
    plan = draft.candidate
    return AdvisoryExplanation(
        goal=plan.goal,
        selection_reason=draft.selection_reason,
        advisory_risk=plan.advisory_risk,
        model_expected_effects=list(plan.expected_effects),
        model_preconditions=list(plan.preconditions),
        model_side_effects=list(plan.side_effects),
        model_verification=list(plan.verification),
        model_compensation=plan.compensation,
        failure_modes=list(plan.failure_modes),
        uncertainties=list(plan.uncertainties),
        hold_conditions=list(draft.hold_conditions),
    )


def validate_and_normalize_draft(
    draft: ProposeRepair | None,
    source: RepairSource,
    preparation: RepairPreparation,
    decision: AuthorityDecision,
    binding: CaptureBinding,
    *,
    mode: Literal["STRICT", "PLANNER_ADVISORY"] = "STRICT",
) -> tuple[ProposeRepair, AuthoritativeApprovalSummary, AdvisoryExplanation]:
    """Deterministically enforce that approval display matches the registered Contract.

    - Always produces both `AuthoritativeApprovalSummary` (strictly Contract-derived)
      and `AdvisoryExplanation(authoritative=False)` (holding all free-text fields).
    - In `STRICT` mode (default for `publish_prepared_proposal`), any deviation in
      action, generation, refs, risk, expected_effects, preconditions,
      side_effects, verification, compensation, failure_modes, hold_conditions,
      or any contradictory free-text prose is deterministically rejected.
    - In `PLANNER_ADVISORY` mode (used by `run_repair_planner` for LLM turns),
      structural mismatches or contradictory prose across ANY field (including
      goal, selection_reason, failure_modes, uncertainties, hold_conditions) are
      deterministically rejected; non-contradictory free-text notes are separated
      into `AdvisoryExplanation(authoritative=False)` while approval-critical
      operational fields are anchored to `AuthoritativeApprovalSummary`.
    """
    summary = build_authoritative_approval_summary(preparation, decision, binding)
    canonical = build_proposal_draft(source, preparation, decision, binding=binding)
    if draft is None:
        return canonical, summary, _advisory_from_draft(canonical)

    if draft.decision != "PROPOSE":
        raise BridgeRejection("PROPOSAL_DRAFT_DECISION_INVALID")
    plan = draft.candidate
    expected_gen = summary.parameters.get("expected_generation")
    if plan.action_id != summary.action_id:
        raise BridgeRejection("PROPOSAL_DRAFT_ACTION_MISMATCH")
    if (
        plan.expected_generation is not None
        and plan.expected_generation != expected_gen
    ):
        raise BridgeRejection("PROPOSAL_DRAFT_GENERATION_MISMATCH")
    if set(plan.finding_refs) != set(preparation.finding_refs):
        raise BridgeRejection("PROPOSAL_DRAFT_FINDINGS_MISMATCH")
    selected_findings = set(preparation.finding_refs)
    required_claims = {
        entry.claim.claim_id
        for entry in preparation.claim_verdicts
        if entry.claim.finding_id in selected_findings
    }
    all_claims = {entry.claim.claim_id for entry in preparation.claim_verdicts}
    if not (required_claims <= set(plan.claim_refs) <= all_claims):
        raise BridgeRejection("PROPOSAL_DRAFT_CLAIMS_MISMATCH")
    if not plan.evidence_refs or set(plan.evidence_refs) - set(
        preparation.verified_evidence_refs
    ):
        raise BridgeRejection("PROPOSAL_DRAFT_EVIDENCE_MISMATCH")
    if any(alt.action_id == summary.action_id for alt in draft.alternatives):
        raise BridgeRejection("PROPOSAL_DRAFT_ALTERNATIVES_INVALID")

    if mode == "STRICT":
        if plan.expected_effects != canonical.candidate.expected_effects:
            raise BridgeRejection("PROPOSAL_DRAFT_EFFECTS_MISMATCH")
        if plan.preconditions != canonical.candidate.preconditions:
            raise BridgeRejection("PROPOSAL_DRAFT_PRECONDITIONS_MISMATCH")
        if plan.side_effects != canonical.candidate.side_effects:
            raise BridgeRejection("PROPOSAL_DRAFT_SIDE_EFFECTS_MISMATCH")
        if plan.verification != canonical.candidate.verification:
            raise BridgeRejection("PROPOSAL_DRAFT_VERIFICATION_MISMATCH")
        if plan.compensation != canonical.candidate.compensation:
            raise BridgeRejection("PROPOSAL_DRAFT_COMPENSATION_MISMATCH")
        if plan.advisory_risk is not None and plan.advisory_risk != summary.actual_risk:
            raise BridgeRejection("PROPOSAL_DRAFT_RISK_MISMATCH")
        if (
            plan.failure_modes != canonical.candidate.failure_modes
            or draft.hold_conditions != canonical.hold_conditions
        ):
            raise BridgeRejection("PROPOSAL_DRAFT_FAILURE_OR_HOLD_MISMATCH")
        if _has_contract_contradiction(draft, summary):
            raise BridgeRejection("PROPOSAL_DRAFT_CONTRACT_CONTRADICTION")
        return draft, summary, _advisory_from_draft(draft)

    if _has_contract_contradiction(draft, summary):
        raise BridgeRejection("PROPOSAL_DRAFT_CONTRACT_CONTRADICTION")

    advisory = _advisory_from_draft(draft)
    anchored = draft.model_copy(
        update={
            "candidate": plan.model_copy(
                update={
                    "expected_generation": (
                        expected_gen if type(expected_gen) is int else None
                    ),
                    "expected_effects": list(summary.expected_effects),
                    "preconditions": list(summary.preconditions),
                    "side_effects": list(summary.side_effects),
                    "verification": list(summary.verification),
                    "compensation": summary.compensation,
                }
            )
        }
    )
    return anchored, summary, advisory


async def publish_prepared_proposal(
    store: PostgresRuntime,
    authority: OperationAuthority,
    permission: PermissionRuntime | None,
    preparation: RepairPreparation,
    *,
    trusted_sources: frozenset[tuple[str, str]],
    confirmation_batch_id: UUID | None = None,
    draft: ProposeRepair | None = None,
    draft_mode: Literal["STRICT", "PLANNER_ADVISORY"] = "STRICT",
    alternative_action_ids: Sequence[str] = (),
    expected_source: RepairSource | None = None,
    publish_snapshot: bool = True,
    timeout_seconds: float = 30.0,
) -> PublishedRepairProposal:
    """Formal host bridge: verify Plan B PREPARED from DB, record Proposal, bind Capture Snapshot.

    Never trusts a bare PREPARED field, never executes Repair, and never grants GRANTED.
    """
    from agent.repair_planner import RepairProposal

    if preparation.preparation_result != "PREPARED" or preparation.blockers:
        raise BridgeRejection("PREPARED_RESULT_REQUIRED")
    if publish_snapshot and permission is None:
        raise BridgeRejection("PERMISSION_RUNTIME_REQUIRED")
    if confirmation_batch_id is not None and (
        permission is None or permission._confirmation_agent is None
    ):
        raise BridgeRejection("CONFIRMATION_AGENT_IDENTITY_REQUIRED")

    request = preparation.request.model_copy(deep=True)
    decision = authority.assess(request.candidate)
    contract = decision.effect_contract
    canary = is_canary_autonomous_decision(decision)
    if not canary and (
        contract is None
        or (contract.contract_id, contract.version, contract.operation)
        != ROLLBACK_PREPARE_CONTRACT
        or decision.access != "WRITE"
        or decision.contract_status != "MATCHED"
        or decision.required_authorization != "HUMAN_APPROVAL"
        or decision.risk != "R3"
    ):
        raise BridgeRejection("TRUSTED_ACTION_CONTRACT_REQUIRED")

    confirmation_agent = permission._confirmation_agent if permission else None
    system_principal = permission._system if permission else None
    investigator_actor_id = (
        permission._investigator.actor_id if permission else store.actor_id
    )
    repair_actor_id = authority.principal.actor_id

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
        if expected_source is not None and source != expected_source:
            raise BridgeRejection("INVESTIGATION_SOURCE_CHANGED")
        verified, binding, capture, confirmation = revalidate_prepared_in_session(
            session,
            store,
            request,
            decision,
            source,
            trusted_sources=trusted_sources,
            confirmation_batch_id=confirmation_batch_id,
            confirmation_agent=confirmation_agent,
            system_principal=system_principal,
            investigator_actor_id=investigator_actor_id,
            repair_actor_id=repair_actor_id,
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
    verified.next_required_action = (
        "REQUEST_AUTHORIZATION" if canary else "REQUEST_HUMAN_APPROVAL"
    )
    proposal_draft, summary, advisory = validate_and_normalize_draft(
        draft,
        source,
        verified,
        decision,
        binding,
        mode=draft_mode,
    )
    proposal = RepairProposal(
        draft=proposal_draft,
        preparation=verified,
        alternative_action_ids=sorted(set(alternative_action_ids)),
        confirmation_batch_id=confirmation_batch_id,
        capture_binding=binding,
        authoritative_approval=summary,
        advisory_explanation=advisory,
    )
    payload = proposal.model_dump(mode="json")
    version = source_digest(payload)

    # Ensure Capture Snapshot BEFORE recording the Proposal so a Snapshot
    # failure can never leave an orphaned REPAIR_PROPOSAL_PREPARED event.
    snapshot: Snapshot | None = None
    if publish_snapshot:
        assert permission is not None
        snapshot = await permission.ensure_capture_snapshot(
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

    proposal_id = await store._record_prepared_repair(
        task_id=request.task_id,
        action_node_id=request.action_node_id,
        execution_id=request.investigation_execution_id,
        proposal=payload,
        expected_source=source,
        timeout_seconds=timeout_seconds,
    )
    return PublishedRepairProposal(
        proposal_id=proposal_id,
        version=version,
        proposal=proposal,
        capture_binding=binding,
        snapshot=snapshot,
    )
