"""Deterministic PostgreSQL Recovery Worker for unfinished Repair executions.

Discovers unfinished execution checkpoints, acquires fenced worker leases,
inspects authoritative external state plus live Runtime authorization, ledger,
capture, and operation fingerprint invariants, and deterministically classifies
recovery actions without any LLM involvement.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Literal
from uuid import UUID, uuid4, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from agent.repair_authorization import RepairAuthorization
from gateway.execution_lifecycle import (
    DispatchResult,
    ExecutionAdapter,
    RepairExecutionDispatcher,
)
from gateway.execution_receipts import (
    ExecutionReceipt,
    ExecutionReceiptStore,
    ExternalAuthorityResult,
    ReceiptConflictError,
    validate_execution_receipt_binding,
)
from runtime.authority import Principal
from runtime.checkpoints import (
    CheckpointError,
    CheckpointLeaseConflict,
    CheckpointStore,
    ExecutionCheckpoint,
    ExecutionStage,
)
from runtime.models import LedgerRow, PermissionStateRow
from runtime.permission_models import PermissionState
from runtime.service import PostgresRuntime

RECOVERY_DECIDED_EVENT = "EXECUTION_RECOVERY_DECIDED"

RecoveryClassification = Literal[
    "SAFE_RETRY",
    "UNKNOWN_OUTCOME_INVESTIGATE",
    "EXTERNAL_COMPLETED_CONVERGE",
    "PERMIT_INVALID",
    "FINGERPRINT_CHANGED",
    "EVIDENCE_OR_LEDGER_CHANGED",
    "MANUAL_ESCALATION",
]


class RecoveryDecisionRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    decision_id: UUID
    checkpoint_id: UUID
    task_id: UUID
    worker_id: str
    classification: RecoveryClassification
    reason: str
    from_stage: ExecutionStage
    to_stage: ExecutionStage
    external_authority_status: str | None = None
    retried: bool = False
    converged: bool = False
    escalated: bool = False
    decided_at: AwareDatetime


@dataclass(frozen=True)
class RecoveryOutcome:
    decision: RecoveryDecisionRecord
    checkpoint: ExecutionCheckpoint
    external_authority: ExternalAuthorityResult | None = None
    receipt: ExecutionReceipt | None = None
    dispatch_result: DispatchResult | None = None


class ExecutionRecoveryWorker:
    """Deterministic recovery worker for crash/timeout/inconsistency resolution."""

    def __init__(
        self,
        *,
        worker_id: str,
        authorization: RepairAuthorization,
        checkpoints: CheckpointStore,
        receipts: ExecutionReceiptStore,
        adapter: ExecutionAdapter,
        dispatcher: RepairExecutionDispatcher,
        principal: Principal,
        max_retries: int = 2,
        lease_seconds: int = 30,
    ) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        if max_retries < 0 or max_retries > 10:
            raise ValueError("max_retries must be between 0 and 10")
        authorization._execution_actor(principal)
        self.worker_id = worker_id
        self._authorization = authorization
        self._permission = authorization._permission
        self._runtime: PostgresRuntime = authorization._permission._runtime
        self._checkpoints = checkpoints
        self._receipts = receipts
        self._adapter = adapter
        self._dispatcher = dispatcher
        self._principal = principal
        self._max_retries = max_retries
        self._lease_seconds = lease_seconds

    async def discover_unfinished(
        self, task_id: UUID, *, limit: int = 50
    ) -> list[ExecutionCheckpoint]:
        return await self._checkpoints.list_unfinished(task_id, limit=limit)

    def _audit_decision_sync(
        self,
        session: Session,
        checkpoint: ExecutionCheckpoint,
        record: RecoveryDecisionRecord,
    ) -> None:
        self._runtime._task(session, checkpoint.task_id, lock=True)
        self._runtime._append_claim_event(
            session,
            checkpoint.task_id,
            checkpoint.action_node_id,
            checkpoint.investigation_execution_id,
            RECOVERY_DECIDED_EVENT,
            record.decision_id,
            record.decided_at,
            {
                "worker_id": self.worker_id,
                "decision": record.model_dump(mode="json"),
            },
        )

    def _check_live_drift_sync(
        self,
        session: Session,
        checkpoint: ExecutionCheckpoint,
    ) -> tuple[str | None, str | None, str | None]:
        """Return (drift_kind, reason, target_environment_id) from live PostgreSQL state."""
        self._runtime._task(session, checkpoint.task_id, lock=False)
        ledger = session.scalar(
            select(LedgerRow).where(LedgerRow.action_node_id == checkpoint.action_node_id)
        )
        if ledger is None:
            return "MANUAL_ESCALATION", "LEDGER_MISSING", None

        state_row = session.get(PermissionStateRow, checkpoint.task_id)
        if state_row is None:
            return "PERMIT_INVALID", "PERMISSION_STATE_MISSING", None
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        permit = (
            perm_state.execution_permits.get(checkpoint.permit_id)
            if checkpoint.permit_id is not None
            else None
        )
        if permit is None:
            return "PERMIT_INVALID", "PERMIT_MISSING", None

        target_env = permit.operation.target.environment_id

        # 1. Operation fingerprint drift check
        assessed = self._permission._repair.assess(permit.operation)
        if (
            assessed.contract_status != "MATCHED"
            or assessed.payload_hash != checkpoint.operation_fingerprint
        ):
            return "FINGERPRINT_CHANGED", "OPERATION_FINGERPRINT_CHANGED", target_env

        # 2. Ledger revision drift check
        if ledger.revision != checkpoint.ledger_revision:
            return "EVIDENCE_OR_LEDGER_CHANGED", "LEDGER_REVISION_CHANGED", target_env

        # 3. Capture / Snapshot drift check
        if (
            permit.capture_artifact_id != checkpoint.capture_artifact_id
            or permit.capture_digest != checkpoint.capture_digest
        ):
            return "EVIDENCE_OR_LEDGER_CHANGED", "CAPTURE_BINDING_CHANGED", target_env

        snapshot = perm_state.snapshot
        if snapshot is None:
            return "EVIDENCE_OR_LEDGER_CHANGED", "CAPTURE_SNAPSHOT_MISSING", target_env
        if (
            perm_state.invalidated_snapshot_id == snapshot.snapshot_id
            or (
                snapshot.capture_artifact_id is not None
                and checkpoint.capture_artifact_id is not None
                and snapshot.capture_artifact_id != checkpoint.capture_artifact_id
            )
            or (
                checkpoint.capture_artifact_id is not None
                and checkpoint.capture_artifact_id in snapshot.revoked_evidence
            )
        ):
            return "EVIDENCE_OR_LEDGER_CHANGED", "CAPTURE_INVALIDATED_OR_CHANGED", target_env

        return None, None, target_env

    async def recover_one(
        self,
        task_id: UUID,
        checkpoint_id: UUID,
        *,
        auto_retry: bool = True,
    ) -> RecoveryOutcome:
        """Acquire fenced lease, deterministically classify, advance checkpoint, and audit."""
        lease = await self._checkpoints.acquire_lease(
            task_id,
            checkpoint_id,
            worker_id=self.worker_id,
            lease_seconds=self._lease_seconds,
        )
        try:
            checkpoint = await self._checkpoints.get(task_id, checkpoint_id)
            from_stage = checkpoint.stage

            if checkpoint.is_terminal or checkpoint.stage == "BLOCKED":
                now = self._runtime.clock.utc_now()
                classification: RecoveryClassification = (
                    "MANUAL_ESCALATION"
                    if checkpoint.stage == "MANUAL_ESCALATION"
                    else "PERMIT_INVALID"
                    if checkpoint.stage == "BLOCKED"
                    else "EXTERNAL_COMPLETED_CONVERGE"
                )
                decision = RecoveryDecisionRecord(
                    decision_id=uuid4(),
                    checkpoint_id=checkpoint.checkpoint_id,
                    task_id=task_id,
                    worker_id=self.worker_id,
                    classification=classification,
                    reason=f"ALREADY_{checkpoint.stage}",
                    from_stage=from_stage,
                    to_stage=checkpoint.stage,
                    decided_at=now,
                )
                await self._runtime._run(
                    lambda session: self._audit_decision_sync(
                        session, checkpoint, decision
                    )
                )
                return RecoveryOutcome(decision=decision, checkpoint=checkpoint)

            if checkpoint.permit_id is None or checkpoint.execution_id is None:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="MANUAL_ESCALATION",
                    execution_position="missing_execution_bindings",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="CHECKPOINT_MISSING_PERMIT_OR_EXECUTION_ID",
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="MANUAL_ESCALATION",
                    reason="CHECKPOINT_MISSING_PERMIT_OR_EXECUTION_ID",
                    escalated=True,
                )

            # Inspect live drift & target environment first.
            drift_kind, drift_reason, target_env = await self._runtime._run(
                lambda session: self._check_live_drift_sync(session, checkpoint)
            )

            # Always inspect authoritative external state when possible.
            external: ExternalAuthorityResult | None = None
            if target_env is not None:
                external = await self._adapter.inspect(
                    execution_id=checkpoint.execution_id,
                    operation_fingerprint=checkpoint.operation_fingerprint,
                    target_environment_id=target_env,
                )

            # Recover any already-persisted ExecutionReceipt for the CURRENT attempt
            # (never substituting a historical attempt's receipt for a different attempt_id)
            # and validate its full Digest and cross-entity bindings fail-closed.
            existing_receipt: ExecutionReceipt | None = None
            try:
                if checkpoint.receipt_id is not None:
                    existing_receipt = await self._receipts.get(
                        task_id, checkpoint.receipt_id
                    )
                elif checkpoint.attempt_id is not None:
                    existing_receipt = await self._receipts.find_for_attempt(
                        task_id, checkpoint.execution_id, checkpoint.attempt_id
                    )
                else:
                    candidates = await self._receipts.list_for_execution(
                        task_id, checkpoint.execution_id
                    )
                    if len(candidates) > 1:
                        raise ReceiptConflictError(
                            "MULTIPLE_UNBOUND_EXECUTION_RECEIPTS"
                        )
                    if len(candidates) == 1:
                        existing_receipt = candidates[0]
                if existing_receipt is not None:
                    if (
                        checkpoint.proposal_id is None
                        or checkpoint.grant_id is None
                        or checkpoint.capture_artifact_id is None
                        or checkpoint.capture_digest is None
                    ):
                        raise ReceiptConflictError("CHECKPOINT_BINDINGS_INCOMPLETE")
                    validate_execution_receipt_binding(
                        existing_receipt,
                        task_id=checkpoint.task_id,
                        plan_version_id=checkpoint.plan_version_id,
                        action_node_id=checkpoint.action_node_id,
                        investigation_execution_id=checkpoint.investigation_execution_id,
                        checkpoint_id=checkpoint.checkpoint_id,
                        proposal_id=checkpoint.proposal_id,
                        proposal_version=checkpoint.proposal_version,
                        grant_id=checkpoint.grant_id,
                        permit_id=checkpoint.permit_id,
                        execution_id=checkpoint.execution_id,
                        operation_fingerprint=checkpoint.operation_fingerprint,
                        capture_artifact_id=checkpoint.capture_artifact_id,
                        capture_digest=checkpoint.capture_digest,
                        ledger_revision=checkpoint.ledger_revision,
                        executor=self._principal,
                        expected_attempt_id=checkpoint.attempt_id,
                    )
            except ReceiptConflictError as exc:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="MANUAL_ESCALATION",
                    execution_position="receipt_binding_conflict_escalation",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=exc.code,
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="MANUAL_ESCALATION",
                    reason=exc.code,
                    external=external,
                    receipt=existing_receipt,
                    escalated=True,
                )

            if external is not None and external.authority_status in {
                "PARTIAL",
                "STATE_MISMATCH",
            }:
                reason = (
                    "EXTERNAL_PARTIAL_EXECUTION"
                    if external.authority_status == "PARTIAL"
                    else "EXTERNAL_LOCAL_STATE_MISMATCH"
                )
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="MANUAL_ESCALATION",
                    execution_position="manual_escalation_external_anomaly",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=reason,
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="MANUAL_ESCALATION",
                    reason=reason,
                    external=external,
                    receipt=existing_receipt,
                    escalated=True,
                )

            if (
                existing_receipt is not None
                and existing_receipt.outcome_status == "SUCCEEDED"
                and external is not None
                and external.authority_status != "COMMITTED"
            ):
                reason = f"LOCAL_RECEIPT_EXTERNAL_MISMATCH:{external.authority_status}"
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="MANUAL_ESCALATION",
                    execution_position="local_external_mismatch",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=reason,
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="MANUAL_ESCALATION",
                    reason=reason,
                    external=external,
                    receipt=existing_receipt,
                    escalated=True,
                )

            # Move active/unknown checkpoint into RECOVERY_PENDING for auditability.
            if checkpoint.stage in {
                "DISPATCH_READY",
                "EXECUTION_PENDING",
                "EXECUTING",
                "EXECUTION_RECEIPT_RECORDED",
                "VERIFICATION_PENDING",
                "RETRY_PENDING",
                "UNKNOWN_OUTCOME",
            }:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="RECOVERY_PENDING",
                    execution_position="recovery_inspecting",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="RECOVERY_INSPECTION_STARTED",
                )

            # Case 1: External system ALREADY COMMITTED -> converge without re-executing!
            if external is not None and external.authority_status == "COMMITTED":
                if drift_kind in {"FINGERPRINT_CHANGED", "EVIDENCE_OR_LEDGER_CHANGED"}:
                    # External side-effect already happened while evidence/fingerprint drifted -> escalate!
                    reason = f"EXTERNAL_COMMITTED_WITH_{drift_reason}"
                    checkpoint = await self._checkpoints.advance(
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="MANUAL_ESCALATION",
                        execution_position="committed_with_drift_escalation",
                        lease=lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        reason=reason,
                    )
                    return await self._finalize(
                        checkpoint=checkpoint,
                        from_stage=from_stage,
                        classification="MANUAL_ESCALATION",
                        reason=reason,
                        external=external,
                        receipt=existing_receipt,
                        escalated=True,
                    )

                if (
                    existing_receipt is not None
                    and existing_receipt.outcome_status == "SUCCEEDED"
                ):
                    # Reuse the original validated ExecutionReceipt directly without
                    # generating a duplicate or conflicting receipt.
                    reused_receipt = existing_receipt

                    def bind_reused_receipt(session: Session) -> ExecutionCheckpoint:
                        cp = checkpoint
                        if cp.receipt_id is None or cp.stage != "VERIFICATION_PENDING":
                            cp = self._checkpoints.advance_in_session(
                                session,
                                task_id=task_id,
                                checkpoint_id=checkpoint_id,
                                expected_version=cp.version,
                                to_stage="EXECUTION_RECEIPT_RECORDED",
                                execution_position="recovery_reused_existing_receipt",
                                lease=lease,
                                require_lease=True,
                                check_ledger_revision=False,
                                receipt_id=reused_receipt.receipt_id,
                                reason="EXTERNAL_COMPLETED_CONVERGED",
                            )
                        return self._checkpoints.advance_in_session(
                            session,
                            task_id=task_id,
                            checkpoint_id=checkpoint_id,
                            expected_version=cp.version,
                            to_stage="VERIFICATION_PENDING",
                            execution_position="awaiting_independent_verification",
                            lease=lease,
                            require_lease=True,
                            check_ledger_revision=False,
                            reason="CONVERGED_AWAITING_VERIFICATION",
                        )

                    checkpoint = await self._runtime._run(bind_reused_receipt)
                    return await self._finalize(
                        checkpoint=checkpoint,
                        from_stage=from_stage,
                        classification="EXTERNAL_COMPLETED_CONVERGE",
                        reason="EXTERNAL_COMPLETED_CONVERGED",
                        external=external,
                        receipt=reused_receipt,
                        converged=True,
                    )

                if existing_receipt is not None and (
                    checkpoint.receipt_id is not None
                    or existing_receipt.outcome_status not in {"TIMEOUT", "UNKNOWN_OUTCOME"}
                ):
                    # A definitive non-SUCCEEDED receipt already exists while external
                    # is now COMMITTED; never overwrite original receipt facts.
                    checkpoint = await self._checkpoints.advance(
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="MANUAL_ESCALATION",
                        execution_position="existing_non_succeeded_receipt_escalation",
                        lease=lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        receipt_id=(
                            existing_receipt.receipt_id
                            if checkpoint.receipt_id is None
                            else None
                        ),
                        reason="EXISTING_RECEIPT_CONFLICTS_WITH_EXTERNAL_COMMIT",
                    )
                    return await self._finalize(
                        checkpoint=checkpoint,
                        from_stage=from_stage,
                        classification="MANUAL_ESCALATION",
                        reason="EXISTING_RECEIPT_CONFLICTS_WITH_EXTERNAL_COMMIT",
                        external=external,
                        receipt=existing_receipt,
                        escalated=True,
                    )

                # External COMMITTED with no final receipt bound yet (either crash after
                # external commit before receipt persisted, OR prior attempt was TIMEOUT /
                # UNKNOWN_OUTCOME and external subsequently confirmed COMMITTED):
                # preserve any prior TIMEOUT receipt untouched and atomically record + bind
                # an independent convergence ExecutionReceipt in ONE PostgreSQL transaction.
                ctx = await self._runtime._run(
                    lambda session: self._dispatcher._load_authorized_context_sync(
                        session, task_id, checkpoint.permit_id  # type: ignore[arg-type]
                    )
                )
                if existing_receipt is not None:
                    converge_attempt = uuid5(
                        checkpoint.execution_id,
                        f"recovery-converged-commit:{existing_receipt.attempt_id}",
                    )
                else:
                    converge_attempt = checkpoint.attempt_id or uuid5(
                        checkpoint.execution_id, "recovery-converged-commit"
                    )

                # If a convergence receipt for this exact attempt was already persisted
                # before a crash, validate and reuse it directly.
                prior_converge = await self._receipts.find_for_attempt(
                    task_id, checkpoint.execution_id, converge_attempt
                )
                if prior_converge is not None:
                    validate_execution_receipt_binding(
                        prior_converge,
                        task_id=checkpoint.task_id,
                        plan_version_id=checkpoint.plan_version_id,
                        action_node_id=checkpoint.action_node_id,
                        investigation_execution_id=checkpoint.investigation_execution_id,
                        checkpoint_id=checkpoint.checkpoint_id,
                        proposal_id=ctx.proposal_id,
                        proposal_version=ctx.proposal_version,
                        grant_id=ctx.grant_id,
                        permit_id=ctx.permit.permit_id,
                        execution_id=ctx.permit.execution_id,
                        operation_fingerprint=ctx.operation_fingerprint,
                        capture_artifact_id=ctx.capture_artifact_id,
                        capture_digest=ctx.capture_digest,
                        ledger_revision=checkpoint.ledger_revision,
                        executor=self._principal,
                        expected_attempt_id=converge_attempt,
                    )
                    converge_receipt = prior_converge
                else:
                    now = self._runtime.clock.utc_now()
                    converge_receipt = ExecutionReceipt.build(
                        checkpoint_id=checkpoint.checkpoint_id,
                        task_id=task_id,
                        plan_version_id=checkpoint.plan_version_id,
                        action_node_id=checkpoint.action_node_id,
                        investigation_execution_id=checkpoint.investigation_execution_id,
                        executor=self._principal,
                        proposal_id=ctx.proposal_id,
                        proposal_version=ctx.proposal_version,
                        grant_id=ctx.grant_id,
                        permit_id=ctx.permit.permit_id,
                        execution_id=ctx.permit.execution_id,
                        attempt_id=converge_attempt,
                        action_id=ctx.action_id,
                        operation=ctx.permit.operation.operation,
                        target=ctx.permit.operation.target,
                        operation_fingerprint=ctx.operation_fingerprint,
                        ledger_revision=checkpoint.ledger_revision,
                        capture_artifact_id=ctx.capture_artifact_id,
                        capture_digest=ctx.capture_digest,
                        started_stage=from_stage,
                        ended_stage="EXECUTION_RECEIPT_RECORDED",
                        started_at=now,
                        completed_at=now,
                        outcome_status="SUCCEEDED",
                        external_authority=external,
                        partial_execution=False,
                        retried=checkpoint.retry_count > 0,
                        retry_count=checkpoint.retry_count,
                        recovered=True,
                        recovery_reason="EXTERNAL_COMPLETED_CONVERGED",
                        unknown_outcome=False,
                        simulated=external.simulated,
                    )

                def commit_converged(
                    session: Session,
                ) -> tuple[ExecutionReceipt, ExecutionCheckpoint]:
                    rec = self._receipts.record_in_session(session, converge_receipt)
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="EXECUTION_RECEIPT_RECORDED",
                        execution_position="recovery_converged_receipt",
                        lease=lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        attempt_id=rec.receipt.attempt_id,
                        receipt_id=rec.receipt.receipt_id,
                        reason="EXTERNAL_COMPLETED_CONVERGED",
                    )
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=cp.version,
                        to_stage="VERIFICATION_PENDING",
                        execution_position="awaiting_independent_verification",
                        lease=lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        reason="CONVERGED_AWAITING_VERIFICATION",
                    )
                    return rec.receipt, cp

                receipt, checkpoint = await self._runtime._run(commit_converged)
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="EXTERNAL_COMPLETED_CONVERGE",
                    reason="EXTERNAL_COMPLETED_CONVERGED",
                    external=external,
                    receipt=receipt,
                    converged=True,
                )

            # Case 2: Drift checks (Fingerprint / Ledger / Evidence / Capture).
            if drift_kind == "FINGERPRINT_CHANGED":
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="recovery_blocked_fingerprint_drift",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=drift_reason or "OPERATION_FINGERPRINT_CHANGED",
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="FINGERPRINT_CHANGED",
                    reason=drift_reason or "OPERATION_FINGERPRINT_CHANGED",
                    external=external,
                    receipt=existing_receipt,
                )

            if drift_kind == "EVIDENCE_OR_LEDGER_CHANGED":
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="recovery_blocked_evidence_drift",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=drift_reason or "EVIDENCE_OR_LEDGER_CHANGED",
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="EVIDENCE_OR_LEDGER_CHANGED",
                    reason=drift_reason or "EVIDENCE_OR_LEDGER_CHANGED",
                    external=external,
                    receipt=existing_receipt,
                )

            if drift_kind in {"PERMIT_INVALID", "MANUAL_ESCALATION"}:
                target_stage: ExecutionStage = (
                    "BLOCKED" if drift_kind == "PERMIT_INVALID" else "MANUAL_ESCALATION"
                )
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage=target_stage,
                    execution_position="recovery_blocked",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=drift_reason or drift_kind,
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification=drift_kind,  # type: ignore[arg-type]
                    reason=drift_reason or drift_kind,
                    external=external,
                    receipt=existing_receipt,
                    escalated=target_stage == "MANUAL_ESCALATION",
                )

            # Case 3: Re-validate live Permit / Grant / Approval / Plan B confirmation.
            # If the Permit was already CONSUMED by this exact execution before crashing,
            # verify its strict consumed-permit bindings without re-consuming Grant.
            ctx = await self._runtime._run(
                lambda session: self._dispatcher._load_authorized_context_sync(
                    session, task_id, checkpoint.permit_id
                )
            )
            if ctx.permit.status == "CONSUMED":
                permit_result = await self._dispatcher.verify_consumed_permit_for_recovery(
                    checkpoint=checkpoint,
                    operation=ctx.permit.operation,
                    principal=self._principal,
                )
            else:
                permit_result = await self._authorization.check_permit(
                    task_id,
                    ctx.permit.permit_id,
                    ctx.permit.execution_id,
                    ctx.permit.operation,
                    principal=self._principal,
                    consume=False,
                )
            if permit_result.outcome != "APPROVED":
                classification_from_auth: RecoveryClassification = "PERMIT_INVALID"
                if "FINGERPRINT" in permit_result.reason:
                    classification_from_auth = "FINGERPRINT_CHANGED"
                elif any(
                    token in permit_result.reason
                    for token in ("CAPTURE", "SNAPSHOT", "LEDGER", "EVIDENCE", "CONFIRMATION")
                ):
                    classification_from_auth = "EVIDENCE_OR_LEDGER_CHANGED"
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="recovery_blocked_authorization",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=permit_result.reason,
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification=classification_from_auth,
                    reason=permit_result.reason,
                    external=external,
                    receipt=existing_receipt,
                )

            # Case 4: External status UNKNOWN or TIMEOUT -> NEVER blindly retry!
            if external is None or external.authority_status in {"UNKNOWN", "TIMEOUT"}:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="UNKNOWN_OUTCOME",
                    execution_position="unknown_outcome_investigation_required",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="EXTERNAL_OUTCOME_UNCONFIRMED_INVESTIGATION_REQUIRED",
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="UNKNOWN_OUTCOME_INVESTIGATE",
                    reason="EXTERNAL_OUTCOME_UNCONFIRMED_INVESTIGATION_REQUIRED",
                    external=external,
                    receipt=existing_receipt,
                )

            # Case 5: External FAILED -> escalate if retries exhausted or unsafe.
            if external.authority_status == "FAILED":
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="MANUAL_ESCALATION",
                    execution_position="external_failure_escalation",
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="EXTERNAL_EXECUTION_FAILED_ESCALATED",
                )
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="MANUAL_ESCALATION",
                    reason="EXTERNAL_EXECUTION_FAILED_ESCALATED",
                    external=external,
                    receipt=existing_receipt,
                    escalated=True,
                )

            # Case 6: External NOT_FOUND -> safe to retry ONLY within retry budget.
            if external.authority_status == "NOT_FOUND":
                if checkpoint.retry_count >= self._max_retries:
                    checkpoint = await self._checkpoints.advance(
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="MANUAL_ESCALATION",
                        execution_position="retry_budget_exhausted",
                        lease=lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        reason="RETRY_BUDGET_EXHAUSTED",
                    )
                    return await self._finalize(
                        checkpoint=checkpoint,
                        from_stage=from_stage,
                        classification="MANUAL_ESCALATION",
                        reason="RETRY_BUDGET_EXHAUSTED",
                        external=external,
                        receipt=existing_receipt,
                        escalated=True,
                    )

                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="RETRY_PENDING",
                    execution_position="safe_retry_scheduled",
                    lease=lease,
                    require_lease=True,
                    expected_operation_fingerprint=ctx.operation_fingerprint,
                    increment_retry=True,
                    reason="EXTERNAL_NOT_FOUND_SAFE_RETRY",
                )
                dispatch_res: DispatchResult | None = None
                receipt_out = existing_receipt
                if auto_retry:
                    dispatch_res = await self._dispatcher.dispatch(
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        principal=self._principal,
                        recovered=True,
                        recovery_reason="SAFE_RETRY_AFTER_INTERRUPTION",
                        lease=lease,
                    )
                    checkpoint = dispatch_res.checkpoint
                    receipt_out = dispatch_res.receipt
                return await self._finalize(
                    checkpoint=checkpoint,
                    from_stage=from_stage,
                    classification="SAFE_RETRY",
                    reason="EXTERNAL_NOT_FOUND_SAFE_RETRY",
                    external=external,
                    receipt=receipt_out,
                    dispatch_result=dispatch_res,
                    retried=True,
                )

            # Fallback fail-closed: escalate unknown cases.
            checkpoint = await self._checkpoints.advance(
                task_id=task_id,
                checkpoint_id=checkpoint_id,
                expected_version=checkpoint.version,
                to_stage="MANUAL_ESCALATION",
                execution_position="recovery_unclassified_escalation",
                lease=lease,
                require_lease=True,
                check_ledger_revision=False,
                reason="RECOVERY_UNCLASSIFIED_STATE",
            )
            return await self._finalize(
                checkpoint=checkpoint,
                from_stage=from_stage,
                classification="MANUAL_ESCALATION",
                reason="RECOVERY_UNCLASSIFIED_STATE",
                external=external,
                receipt=existing_receipt,
                escalated=True,
            )
        finally:
            try:
                await self._checkpoints.release_lease(lease)
            except CheckpointError:
                logging.getLogger(__name__).debug(
                    "Recovery checkpoint lease already released or expired"
                )

    async def _finalize(
        self,
        *,
        checkpoint: ExecutionCheckpoint,
        from_stage: ExecutionStage,
        classification: RecoveryClassification,
        reason: str,
        external: ExternalAuthorityResult | None = None,
        receipt: ExecutionReceipt | None = None,
        dispatch_result: DispatchResult | None = None,
        retried: bool = False,
        converged: bool = False,
        escalated: bool = False,
    ) -> RecoveryOutcome:
        now = self._runtime.clock.utc_now()
        record = RecoveryDecisionRecord(
            decision_id=uuid4(),
            checkpoint_id=checkpoint.checkpoint_id,
            task_id=checkpoint.task_id,
            worker_id=self.worker_id,
            classification=classification,
            reason=reason,
            from_stage=from_stage,
            to_stage=checkpoint.stage,
            external_authority_status=(
                external.authority_status if external is not None else None
            ),
            retried=retried,
            converged=converged,
            escalated=escalated,
            decided_at=now,
        )
        await self._runtime._run(
            lambda session: self._audit_decision_sync(session, checkpoint, record)
        )
        return RecoveryOutcome(
            decision=record,
            checkpoint=checkpoint,
            external_authority=external,
            receipt=receipt,
            dispatch_result=dispatch_result,
        )

    async def run_once(
        self, task_id: UUID, *, auto_retry: bool = True
    ) -> list[RecoveryOutcome]:
        """Discover unfinished checkpoints for a task and recover those not leased."""
        outcomes: list[RecoveryOutcome] = []
        for cp in await self.discover_unfinished(task_id):
            try:
                outcomes.append(
                    await self.recover_one(
                        task_id, cp.checkpoint_id, auto_retry=auto_retry
                    )
                )
            except CheckpointLeaseConflict:
                continue
        return outcomes
