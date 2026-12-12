"""Formal Phase 3 Dispatcher execution lifecycle bound to Checkpoints and Authorization.

This dispatcher layers persistent Checkpoints, immutable ExecutionReceipts,
deduplication, timeout/crash handling, and pluggable ExecutionAdapters on top
of Phase 2.2's frozen RepairAuthorization chain without modifying authorization
semantics or executing real Sandbox writes when configured with
`consume_permit=False` and `SimulatedExecutionAdapter`.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, Protocol
from uuid import UUID, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, JsonValue
from sqlalchemy import select
from sqlalchemy.orm import Session

from agent.repair_authorization import AuthorizationBlocked, RepairAuthorization
from agent.repair_planner import RepairProposal, registered_action_id
from gateway.execution_receipts import (
    ExecutionOutcomeStatus,
    ExecutionReceipt,
    ExecutionReceiptStore,
    ExternalAuthorityResult,
    ExternalAuthorityStatus,
)
from runtime.authority import EffectContract, OperationProposal, Principal
from runtime.checkpoints import (
    CheckpointDriftError,
    CheckpointError,
    CheckpointLease,
    CheckpointStore,
    ExecutionCheckpoint,
    ExecutionStage,
)
from runtime.models import (
    ActionRow,
    LedgerRow,
    PermissionEventRow,
    PermissionStateRow,
)
from runtime.permission_models import ExecutionPermit, PermissionState, Result
from runtime.permissions import PREPARED_PROPOSAL_EVENT, _Transaction
from runtime.read_receipt import Digest

SimulatedFaultMode = Literal[
    "SUCCEEDED",
    "FAILED",
    "PARTIAL",
    "TIMEOUT",
    "UNKNOWN_OUTCOME",
    "CRASH_BEFORE_EXECUTE",
    "CRASH_AFTER_EXECUTE",
    "STATE_MISMATCH",
]


class SimulatedProcessCrash(RuntimeError):
    """Raised by SimulatedExecutionAdapter to simulate abrupt process termination."""

    def __init__(self, code: str, *, executed_externally: bool) -> None:
        super().__init__(code)
        self.code = code
        self.executed_externally = executed_externally


class DispatchIntent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    checkpoint_id: UUID
    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    proposal_id: UUID
    proposal_version: str
    grant_id: UUID
    permit_id: UUID
    execution_id: UUID
    attempt_id: UUID
    action_id: str
    operation: OperationProposal
    effect_contract: EffectContract
    operation_fingerprint: Digest
    ledger_revision: int
    capture_artifact_id: UUID
    capture_digest: Digest
    executor: Principal
    retry_count: int = 0


@dataclass(frozen=True)
class ExternalExecutionOutcome:
    outcome_status: ExecutionOutcomeStatus
    external_authority: ExternalAuthorityResult
    partial_execution: bool = False
    unknown_outcome: bool = False
    reason: str | None = None


class ExecutionAdapter(Protocol):
    """Pluggable execution backend. Phase 3 uses SimulatedExecutionAdapter only."""

    async def execute(self, intent: DispatchIntent) -> ExternalExecutionOutcome: ...

    async def inspect(
        self,
        *,
        execution_id: UUID,
        operation_fingerprint: str,
        target_environment_id: str,
    ) -> ExternalAuthorityResult: ...


@dataclass
class _SimulatedRecord:
    execution_id: UUID
    operation_fingerprint: str
    target_environment_id: str
    attempt_ids: list[UUID] = field(default_factory=list)
    authority_status: ExternalAuthorityStatus = "NOT_FOUND"
    observed_state: dict[str, JsonValue] = field(default_factory=dict)
    raw_response: dict[str, JsonValue] = field(default_factory=dict)
    recorded_at: datetime = field(default_factory=lambda: datetime.now(UTC))


class SimulatedExecutionAdapter:
    """Deterministic in-memory fake external system for Phase 3 testing.

    Never touches `sandbox.*` PostgreSQL tables or real external services.
    """

    def __init__(
        self,
        *,
        system_name: str = "simulated-sandbox",
        default_mode: SimulatedFaultMode = "SUCCEEDED",
    ) -> None:
        self.system_name = system_name
        self.default_mode: SimulatedFaultMode = default_mode
        self._modes: list[SimulatedFaultMode] = []
        self._records: dict[UUID, _SimulatedRecord] = {}
        self.execute_calls: int = 0
        self.inspect_calls: int = 0

    def queue_modes(self, *modes: SimulatedFaultMode) -> None:
        self._modes.extend(modes)

    def set_external_state(
        self,
        execution_id: UUID,
        *,
        operation_fingerprint: str,
        target_environment_id: str,
        authority_status: ExternalAuthorityStatus,
        observed_state: dict[str, JsonValue] | None = None,
        raw_response: dict[str, JsonValue] | None = None,
    ) -> None:
        now = datetime.now(UTC)
        self._records[execution_id] = _SimulatedRecord(
            execution_id=execution_id,
            operation_fingerprint=operation_fingerprint,
            target_environment_id=target_environment_id,
            authority_status=authority_status,
            observed_state=dict(observed_state or {}),
            raw_response=dict(raw_response or {}),
            recorded_at=now,
        )

    async def execute(self, intent: DispatchIntent) -> ExternalExecutionOutcome:
        mode = self._modes.pop(0) if self._modes else self.default_mode
        now = datetime.now(UTC)

        if mode == "CRASH_BEFORE_EXECUTE":
            raise SimulatedProcessCrash(
                "SIMULATED_CRASH_BEFORE_EXECUTE", executed_externally=False
            )

        self.execute_calls += 1
        record = self._records.get(intent.execution_id)
        if record is None:
            record = _SimulatedRecord(
                execution_id=intent.execution_id,
                operation_fingerprint=intent.operation_fingerprint,
                target_environment_id=intent.operation.target.environment_id,
            )
            self._records[intent.execution_id] = record
        record.attempt_ids.append(intent.attempt_id)
        record.recorded_at = now

        if mode == "CRASH_AFTER_EXECUTE":
            record.authority_status = "COMMITTED"
            record.observed_state = {
                "active_deployment": intent.operation.parameters.get(
                    "target_deployment", "consumer-v1"
                ),
                "version": "v1",
                "simulated": True,
            }
            record.raw_response = {
                "accepted": True,
                "execution_id": str(intent.execution_id),
                "mode": "CRASH_AFTER_EXECUTE",
            }
            raise SimulatedProcessCrash(
                "SIMULATED_CRASH_AFTER_EXECUTE", executed_externally=True
            )

        if mode == "SUCCEEDED":
            record.authority_status = "COMMITTED"
            record.observed_state = {
                "active_deployment": intent.operation.parameters.get(
                    "target_deployment", "consumer-v1"
                ),
                "version": "v1",
                "simulated": True,
            }
            record.raw_response = {
                "accepted": True,
                "execution_id": str(intent.execution_id),
                "attempt_id": str(intent.attempt_id),
            }
            return ExternalExecutionOutcome(
                outcome_status="SUCCEEDED",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(intent.execution_id),
                    authority_status="COMMITTED",
                    observed_state=record.observed_state,
                    raw_response=record.raw_response,
                    recorded_at=now,
                    simulated=True,
                ),
                reason="SIMULATED_EXECUTION_COMMITTED",
            )

        if mode == "FAILED":
            record.authority_status = "FAILED"
            record.observed_state = {
                "active_deployment": "consumer-v2",
                "version": "v2",
            }
            record.raw_response = {
                "accepted": False,
                "error": "SIMULATED_EXECUTION_FAILED",
            }
            return ExternalExecutionOutcome(
                outcome_status="FAILED",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(intent.execution_id),
                    authority_status="FAILED",
                    observed_state=record.observed_state,
                    raw_response=record.raw_response,
                    recorded_at=now,
                    simulated=True,
                ),
                reason="SIMULATED_EXECUTION_FAILED",
            )

        if mode == "PARTIAL":
            record.authority_status = "PARTIAL"
            record.observed_state = {
                "active_deployment": "consumer-v1",
                "secondary_deployment": "consumer-v2",
                "partial": True,
            }
            record.raw_response = {"accepted": True, "partial": True}
            return ExternalExecutionOutcome(
                outcome_status="PARTIAL",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(intent.execution_id),
                    authority_status="PARTIAL",
                    observed_state=record.observed_state,
                    raw_response=record.raw_response,
                    recorded_at=now,
                    simulated=True,
                ),
                partial_execution=True,
                reason="SIMULATED_PARTIAL_EXECUTION",
            )

        if mode == "TIMEOUT":
            record.authority_status = "TIMEOUT"
            record.observed_state = {}
            record.raw_response = {"error": "SIMULATED_TIMEOUT"}
            return ExternalExecutionOutcome(
                outcome_status="TIMEOUT",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(intent.execution_id),
                    authority_status="TIMEOUT",
                    observed_state={},
                    raw_response=record.raw_response,
                    recorded_at=now,
                    simulated=True,
                ),
                unknown_outcome=True,
                reason="EXECUTION_TIMEOUT_UNKNOWN_OUTCOME",
            )

        if mode == "STATE_MISMATCH":
            record.authority_status = "STATE_MISMATCH"
            record.observed_state = {
                "active_deployment": "consumer-v2",
                "expected_deployment": "consumer-v1",
                "mismatch": True,
            }
            record.raw_response = {"accepted": True, "state_mismatch": True}
            return ExternalExecutionOutcome(
                outcome_status="UNKNOWN_OUTCOME",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(intent.execution_id),
                    authority_status="STATE_MISMATCH",
                    observed_state=record.observed_state,
                    raw_response=record.raw_response,
                    recorded_at=now,
                    simulated=True,
                ),
                unknown_outcome=True,
                reason="EXTERNAL_STATE_MISMATCH",
            )

        # UNKNOWN_OUTCOME
        record.authority_status = "UNKNOWN"
        record.observed_state = {}
        record.raw_response = {"status": "UNKNOWN"}
        return ExternalExecutionOutcome(
            outcome_status="UNKNOWN_OUTCOME",
            external_authority=ExternalAuthorityResult.build(
                system_name=self.system_name,
                external_operation_id=str(intent.execution_id),
                authority_status="UNKNOWN",
                observed_state={},
                raw_response=record.raw_response,
                recorded_at=now,
                simulated=True,
            ),
            unknown_outcome=True,
            reason="EXTERNAL_OUTCOME_UNKNOWN",
        )

    async def inspect(
        self,
        *,
        execution_id: UUID,
        operation_fingerprint: str,
        target_environment_id: str,
    ) -> ExternalAuthorityResult:
        self.inspect_calls += 1
        now = datetime.now(UTC)
        record = self._records.get(execution_id)
        if record is None:
            return ExternalAuthorityResult.build(
                system_name=self.system_name,
                external_operation_id=str(execution_id),
                authority_status="NOT_FOUND",
                observed_state={},
                raw_response={"found": False},
                recorded_at=now,
                simulated=True,
            )
        if (
            record.operation_fingerprint != operation_fingerprint
            or record.target_environment_id != target_environment_id
        ):
            return ExternalAuthorityResult.build(
                system_name=self.system_name,
                external_operation_id=str(execution_id),
                authority_status="STATE_MISMATCH",
                observed_state=record.observed_state,
                raw_response={"found": True, "binding_mismatch": True},
                recorded_at=record.recorded_at,
                simulated=True,
            )
        return ExternalAuthorityResult.build(
            system_name=self.system_name,
            external_operation_id=str(execution_id),
            authority_status=record.authority_status,
            observed_state=record.observed_state,
            raw_response=record.raw_response,
            recorded_at=record.recorded_at,
            simulated=True,
        )


@dataclass(frozen=True)
class _ResolvedAuthorizedContext:
    plan_version_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    proposal_id: UUID
    proposal_version: str
    grant_id: UUID
    permit: ExecutionPermit
    action_id: str
    operation_fingerprint: str
    ledger_revision: int
    capture_artifact_id: UUID
    capture_digest: str
    evidence_refs: tuple[UUID, ...]


@dataclass(frozen=True)
class DispatchResult:
    status: Literal[
        "DISPATCH_READY",
        "VERIFICATION_PENDING",
        "UNKNOWN_OUTCOME",
        "BLOCKED",
        "FAILED",
        "MANUAL_ESCALATION",
        "RECOVERY_REQUIRED",
        "ALREADY_EXECUTED",
    ]
    reason: str
    checkpoint: ExecutionCheckpoint
    receipt: ExecutionReceipt | None = None
    deduplicated: bool = False
    permit_consumed: bool = False


class RepairExecutionDispatcher:
    """Formal Phase 3 Dispatcher orchestrating Permit-bound execution and Checkpoints."""

    def __init__(
        self,
        *,
        authorization: RepairAuthorization,
        checkpoints: CheckpointStore,
        receipts: ExecutionReceiptStore,
        adapter: ExecutionAdapter,
        consume_permit: bool = False,
        lease_seconds: int = 30,
    ) -> None:
        if type(consume_permit) is not bool:
            raise ValueError("consume_permit must be an explicit boolean")
        self._authorization = authorization
        self._permission = authorization._permission
        self._runtime = authorization._permission._runtime
        self._checkpoints = checkpoints
        self._receipts = receipts
        self._adapter = adapter
        self._consume_permit = consume_permit
        self._lease_seconds = lease_seconds

    def _load_authorized_context_sync(
        self, session: Session, task_id: UUID, permit_id: UUID
    ) -> _ResolvedAuthorizedContext:
        self._runtime._task(session, task_id, lock=False)
        state_row = session.get(PermissionStateRow, task_id)
        if state_row is None:
            raise ValueError("PERMISSION_STATE_NOT_FOUND")
        state = PermissionState.model_validate_json(json.dumps(state_row.state))
        permit = state.execution_permits.get(permit_id)
        if permit is None or permit.task_id != task_id:
            raise ValueError("PERMIT_NOT_FOUND")
        grant = state.grants.get(permit.grant_id)
        if grant is None:
            raise ValueError("GRANT_NOT_FOUND")
        proposal_row = session.get(PermissionEventRow, permit.binding.proposal_id)
        if (
            proposal_row is None
            or proposal_row.task_id != task_id
            or proposal_row.kind != PREPARED_PROPOSAL_EVENT
        ):
            raise ValueError("PROPOSAL_NOT_FOUND")
        proposal = RepairProposal.model_validate_json(
            json.dumps(proposal_row.data.get("proposal"))
        )
        request = proposal.preparation.request
        action = session.get(ActionRow, request.action_node_id)
        if action is None:
            raise ValueError("ACTION_NOT_FOUND")
        ledger = session.scalar(
            select(LedgerRow).where(LedgerRow.action_node_id == request.action_node_id)
        )
        if ledger is None:
            raise ValueError("LEDGER_NOT_FOUND")
        decision = self._permission._repair.assess(permit.operation)
        if decision.effect_contract is None or decision.contract_status != "MATCHED":
            raise ValueError("CONTRACT_NOT_MATCHED")
        if permit.capture_artifact_id is None or permit.capture_digest is None:
            raise ValueError("CAPTURE_BINDING_REQUIRED")
        refs = tuple(dict.fromkeys([permit.capture_artifact_id, *grant.evidence_refs]))
        return _ResolvedAuthorizedContext(
            plan_version_id=action.plan_version_id,
            action_node_id=request.action_node_id,
            investigation_execution_id=request.investigation_execution_id,
            proposal_id=permit.binding.proposal_id,
            proposal_version=permit.binding.version,
            grant_id=permit.grant_id,
            permit=permit,
            action_id=registered_action_id(decision.effect_contract),
            operation_fingerprint=decision.payload_hash,
            ledger_revision=request.ledger_revision,
            capture_artifact_id=permit.capture_artifact_id,
            capture_digest=permit.capture_digest,
            evidence_refs=refs[:64],
        )

    async def verify_consumed_permit_for_recovery(
        self,
        *,
        checkpoint: ExecutionCheckpoint,
        operation: OperationProposal,
        principal: Principal,
    ) -> Result:
        """Strictly verify an already-CONSUMED Permit for recovering the exact same execution.

        Never consumes the Grant again and never permits any other execution_id,
        operation, proposal, or task to reuse a consumed Permit. Fails closed on
        revoked approval, expired deadline, ledger/capture/fingerprint drift, or
        missing/mismatched consumption audit event.
        """
        self._authorization._execution_actor(principal)
        if checkpoint.permit_id is None or checkpoint.execution_id is None:
            raise ValueError("CHECKPOINT_PERMIT_MISSING")
        permit_id = checkpoint.permit_id
        execution_id = checkpoint.execution_id
        operation = operation.model_copy(deep=True)

        def work(tx: _Transaction) -> Result:
            permit = tx.state.execution_permits.get(permit_id)
            if (
                permit is None
                or permit.task_id != tx.task
                or permit.execution_id != execution_id
                or permit.grant_id != checkpoint.grant_id
                or permit.binding.proposal_id != checkpoint.proposal_id
                or (
                    checkpoint.proposal_version is not None
                    and permit.binding.version != checkpoint.proposal_version
                )
                or permit.operation != operation
                or operation.target.environment_id not in principal.environments
            ):
                return self._authorization._result(tx, "CONSUMED_PERMIT_SCOPE_MISMATCH")
            if permit.status != "CONSUMED":
                return self._authorization._result(
                    tx, f"PERMIT_{permit.status}", permit=permit
                )
            consumed_event = tx.session.get(
                PermissionEventRow, uuid5(permit.permit_id, "consumption-v1")
            )
            if (
                consumed_event is None
                or consumed_event.task_id != tx.task
                or consumed_event.kind != "EXECUTION_PERMIT_CONSUMED"
                or consumed_event.data.get("actor") != principal.model_dump(mode="json")
                or consumed_event.data.get("permit_id") != str(permit.permit_id)
                or consumed_event.data.get("execution_id") != str(execution_id)
                or consumed_event.data.get("grant_id") != str(permit.grant_id)
            ):
                return self._authorization._result(
                    tx, "PERMIT_CONSUMPTION_UNVERIFIED", permit=permit
                )
            grant = tx.state.grants.get(permit.grant_id)
            if (
                grant is None
                or grant.task_id != tx.task
                or grant.status != "EXHAUSTED"
                or grant.used != 1
                or grant.scope.max_uses != 1
            ):
                return self._authorization._result(
                    tx, "CONSUMED_GRANT_UNAVAILABLE", permit=permit
                )
            if not tx.now < min(grant.expires_at, permit.expires_at):
                return self._authorization._result(tx, "PERMIT_EXPIRED", permit=permit)
            state = tx.state.proposal_authorizations.get(permit.binding.proposal_id)
            if grant.authorization_basis == "AUTONOMOUS_POLICY":
                # Recovery may inspect and converge receipts, but never redispatch
                # an autonomous write after its outcome becomes uncertain.
                return self._authorization._result(
                    tx, "AUTONOMOUS_REDISPATCH_FORBIDDEN", permit=permit
                )
            if (
                state is None
                or state.approver not in self._authorization._operators
                or not self._authorization._approval_matches(tx, grant, state)
            ):
                return self._authorization._result(
                    tx,
                    "HUMAN_APPROVAL_REVOKED_OR_UNVERIFIED",
                    state=state,
                    permit=permit,
                )
            try:
                decision, capture_binding = self._authorization._revalidate_grant(
                    tx, grant, permit.binding
                )
            except AuthorizationBlocked as exc:
                tx.sync_permits()
                return self._authorization._result(
                    tx, exc.reason, state=state, permit=permit
                )
            if (
                decision.payload_hash != checkpoint.operation_fingerprint
                or grant.fingerprint != checkpoint.operation_fingerprint
            ):
                return self._authorization._result(
                    tx, "OPERATION_FINGERPRINT_CHANGED", state=state, permit=permit
                )
            if (
                capture_binding.capture_artifact_id != checkpoint.capture_artifact_id
                or capture_binding.capture_digest != checkpoint.capture_digest
            ):
                return self._authorization._result(
                    tx, "CAPTURE_BINDING_CHANGED", state=state, permit=permit
                )
            if not self._authorization._permit_matches(
                tx,
                permit.model_copy(update={"status": "ISSUED"}),
                grant,
                state,
                decision,
                principal,
                capture_binding,
            ):
                return self._authorization._result(
                    tx, "PERMIT_BINDING_CHANGED", state=state, permit=permit
                )
            tx.emit(
                "EXECUTION_PERMIT_RECOVERY_VERIFIED",
                permit_id=permit.permit_id,
                execution_id=execution_id,
                grant_id=grant.grant_id,
                checkpoint_id=checkpoint.checkpoint_id,
            )
            return self._authorization._result(
                tx,
                "CONSUMED_PERMIT_RECOVERY_VALID",
                approved=True,
                state=state,
                permit=permit,
            )

        return await self._authorization._permit_transaction(
            checkpoint.task_id, permit_id, principal=principal, work=work
        )

    async def prepare_dispatch(
        self,
        *,
        task_id: UUID,
        permit_id: UUID,
        principal: Principal,
    ) -> DispatchResult:
        """Create/advance a persistent Checkpoint through PREPARED -> DISPATCH_READY."""
        self._authorization._execution_actor(principal)
        ctx = await self._runtime._run(
            lambda session: self._load_authorized_context_sync(
                session, task_id, permit_id
            )
        )
        permit_check = await self._authorization.check_permit(
            task_id,
            ctx.permit.permit_id,
            ctx.permit.execution_id,
            ctx.permit.operation,
            principal=principal,
            consume=False,
        )

        checkpoint = await self._checkpoints.get_by_proposal(
            task_id, ctx.action_node_id, ctx.proposal_id
        )
        if checkpoint is None:
            checkpoint = await self._checkpoints.save_initial(
                task_id=task_id,
                plan_version_id=ctx.plan_version_id,
                action_node_id=ctx.action_node_id,
                investigation_execution_id=ctx.investigation_execution_id,
                operation_fingerprint=ctx.operation_fingerprint,
                ledger_revision=ctx.ledger_revision,
                stage="PREPARED",
                execution_position="prepared",
                proposal_id=ctx.proposal_id,
                proposal_version=ctx.proposal_version,
                capture_artifact_id=ctx.capture_artifact_id,
                capture_digest=ctx.capture_digest,
                evidence_refs=ctx.evidence_refs,
                reason="PROPOSAL_PREPARED",
            )

        if permit_check.outcome != "APPROVED":
            if checkpoint.stage not in {
                "BLOCKED",
                "FAILED",
                "MANUAL_ESCALATION",
                "VERIFIED",
            }:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint.checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="authorization_blocked",
                    check_ledger_revision=False,
                    reason=permit_check.reason,
                )
            return DispatchResult(
                status="BLOCKED",
                reason=permit_check.reason,
                checkpoint=checkpoint,
            )

        transitions: list[tuple[str, str, dict[str, object]]] = [
            (
                "HUMAN_APPROVED",
                "human_approved",
                {"reason": "HUMAN_APPROVAL_VERIFIED"},
            ),
            (
                "GRANTED",
                "grant_verified",
                {"grant_id": ctx.grant_id, "reason": "GRANT_ACTIVE"},
            ),
            (
                "PERMIT_VALIDATED",
                "permit_validated",
                {
                    "permit_id": ctx.permit.permit_id,
                    "execution_id": ctx.permit.execution_id,
                    "reason": permit_check.reason,
                },
            ),
            (
                "DISPATCH_READY",
                "dispatch_ready",
                {"reason": "READY_FOR_DISPATCH"},
            ),
        ]
        order = {
            "PREPARED": 0,
            "HUMAN_APPROVED": 1,
            "GRANTED": 2,
            "PERMIT_VALIDATED": 3,
            "DISPATCH_READY": 4,
        }
        if checkpoint.stage in order:
            idx = order[checkpoint.stage]
            if (
                ctx.permit.policy_decision_id is not None
                and checkpoint.stage == "PREPARED"
            ):
                idx = 1
                target_stage, position, extra = transitions[1]
                transitions[1] = (
                    target_stage,
                    position,
                    {**extra, "reason": "AUTONOMOUS_POLICY_VERIFIED"},
                )
            for target_stage, position, extra in transitions[idx:]:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint.checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage=target_stage,  # type: ignore[arg-type]
                    execution_position=position,
                    transition_id=uuid5(
                        checkpoint.checkpoint_id, f"prepare-stage:{target_stage}"
                    ),
                    expected_operation_fingerprint=ctx.operation_fingerprint,
                    **extra,  # type: ignore[arg-type]
                )
        return DispatchResult(
            status="DISPATCH_READY",
            reason="DISPATCH_READY",
            checkpoint=checkpoint,
            permit_consumed=False,
        )

    async def dispatch(
        self,
        *,
        task_id: UUID,
        checkpoint_id: UUID,
        principal: Principal,
        worker_id: str | None = None,
        expected_operation: OperationProposal | None = None,
        recovered: bool = False,
        recovery_reason: str | None = None,
        lease: CheckpointLease | None = None,
    ) -> DispatchResult:
        """Execute a DISPATCH_READY (or RETRY_PENDING) checkpoint with full fencing."""
        self._authorization._execution_actor(principal)
        owns_lease = lease is None
        active_lease = lease
        if active_lease is None:
            active_lease = await self._checkpoints.acquire_lease(
                task_id,
                checkpoint_id,
                worker_id=worker_id or f"dispatcher:{principal.actor_id}",
                lease_seconds=self._lease_seconds,
            )

        keep_lease_on_crash = False
        try:
            checkpoint = await self._checkpoints.get(task_id, checkpoint_id)

            # Deduplicate already-completed executions: NEVER execute twice.
            if checkpoint.stage in {
                "EXECUTION_RECEIPT_RECORDED",
                "VERIFICATION_PENDING",
                "VERIFIED",
            }:
                receipt = (
                    await self._receipts.get(task_id, checkpoint.receipt_id)
                    if checkpoint.receipt_id is not None
                    else None
                )
                return DispatchResult(
                    status="ALREADY_EXECUTED",
                    reason="EXECUTION_ALREADY_RECORDED",
                    checkpoint=checkpoint,
                    receipt=receipt,
                    deduplicated=True,
                )

            if checkpoint.stage in {"BLOCKED", "FAILED", "MANUAL_ESCALATION"}:
                return DispatchResult(
                    status=checkpoint.stage,  # type: ignore[arg-type]
                    reason=checkpoint.last_reason or f"CHECKPOINT_{checkpoint.stage}",
                    checkpoint=checkpoint,
                )

            # Never blindly retry in-flight or unknown executions.
            if checkpoint.stage in {"EXECUTING", "UNKNOWN_OUTCOME", "RECOVERY_PENDING"}:
                return DispatchResult(
                    status="RECOVERY_REQUIRED",
                    reason="EXECUTION_OUTCOME_UNCONFIRMED_REQUIRES_RECOVERY",
                    checkpoint=checkpoint,
                )

            if checkpoint.stage not in {"DISPATCH_READY", "RETRY_PENDING"}:
                return DispatchResult(
                    status="BLOCKED",
                    reason=f"CHECKPOINT_NOT_DISPATCH_READY:{checkpoint.stage}",
                    checkpoint=checkpoint,
                )

            if checkpoint.permit_id is None or checkpoint.execution_id is None:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="permit_missing",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="CHECKPOINT_PERMIT_MISSING",
                )
                return DispatchResult(
                    status="BLOCKED",
                    reason="CHECKPOINT_PERMIT_MISSING",
                    checkpoint=checkpoint,
                )

            ctx = await self._runtime._run(
                lambda session: self._load_authorized_context_sync(
                    session, task_id, checkpoint.permit_id
                )
            )
            operation = expected_operation or ctx.permit.operation
            assessed = self._permission._repair.assess(operation)
            if (
                assessed.payload_hash != checkpoint.operation_fingerprint
                or ctx.operation_fingerprint != checkpoint.operation_fingerprint
                or operation != ctx.permit.operation
            ):
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="fingerprint_mismatch",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="OPERATION_FINGERPRINT_MISMATCH",
                )
                return DispatchResult(
                    status="BLOCKED",
                    reason="OPERATION_FINGERPRINT_MISMATCH",
                    checkpoint=checkpoint,
                )

            if (
                checkpoint.capture_artifact_id != ctx.capture_artifact_id
                or checkpoint.capture_digest != ctx.capture_digest
            ):
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="capture_mismatch",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason="CAPTURE_BINDING_MISMATCH",
                )
                return DispatchResult(
                    status="BLOCKED",
                    reason="CAPTURE_BINDING_MISMATCH",
                    checkpoint=checkpoint,
                )

            # Full live authorization check (Grant, Approval, Permit, CaptureBinding, Ledger, Plan B).
            # If this is a Recovery Worker retry of the exact same already-consumed execution
            # (`RETRY_PENDING` + `recovered=True` + `permit.status == "CONSUMED"`), verify the
            # consumed Permit's full binding without re-consuming the single-use Grant.
            # Fresh DISPATCH_READY dispatches NEVER bypass PERMIT_CONSUMED.
            permit_consumed_this_dispatch = False
            if (
                checkpoint.stage == "RETRY_PENDING"
                and recovered
                and ctx.permit.status == "CONSUMED"
            ):
                permit_result = await self.verify_consumed_permit_for_recovery(
                    checkpoint=checkpoint,
                    operation=operation,
                    principal=principal,
                )
                permit_consumed_this_dispatch = True
            else:
                permit_result = await self._authorization.check_permit(
                    task_id,
                    ctx.permit.permit_id,
                    ctx.permit.execution_id,
                    operation,
                    principal=principal,
                    consume=self._consume_permit,
                )
                permit_consumed_this_dispatch = (
                    self._consume_permit and permit_result.outcome == "APPROVED"
                )
            if permit_result.outcome != "APPROVED":
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="authorization_rejected",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=permit_result.reason,
                )
                return DispatchResult(
                    status="BLOCKED",
                    reason=permit_result.reason,
                    checkpoint=checkpoint,
                )

            # Check external authoritative state before dispatching to prevent duplicate execution.
            pre_inspect = await self._adapter.inspect(
                execution_id=ctx.permit.execution_id,
                operation_fingerprint=ctx.operation_fingerprint,
                target_environment_id=operation.target.environment_id,
            )
            if pre_inspect.authority_status == "COMMITTED":
                now = self._runtime.clock.utc_now()
                attempt_id = checkpoint.attempt_id or uuid5(
                    ctx.permit.execution_id, "external-already-committed"
                )
                receipt = ExecutionReceipt.build(
                    checkpoint_id=checkpoint.checkpoint_id,
                    task_id=task_id,
                    plan_version_id=checkpoint.plan_version_id,
                    action_node_id=checkpoint.action_node_id,
                    investigation_execution_id=checkpoint.investigation_execution_id,
                    executor=principal,
                    proposal_id=ctx.proposal_id,
                    proposal_version=ctx.proposal_version,
                    grant_id=ctx.grant_id,
                    permit_id=ctx.permit.permit_id,
                    execution_id=ctx.permit.execution_id,
                    attempt_id=attempt_id,
                    action_id=ctx.action_id,
                    operation=operation.operation,
                    target=operation.target,
                    operation_fingerprint=ctx.operation_fingerprint,
                    ledger_revision=checkpoint.ledger_revision,
                    capture_artifact_id=ctx.capture_artifact_id,
                    capture_digest=ctx.capture_digest,
                    started_stage=checkpoint.stage,
                    ended_stage="EXECUTION_RECEIPT_RECORDED",
                    started_at=now,
                    completed_at=now,
                    outcome_status="SUCCEEDED",
                    external_authority=pre_inspect,
                    partial_execution=False,
                    retried=checkpoint.retry_count > 0,
                    retry_count=checkpoint.retry_count,
                    recovered=True,
                    recovery_reason=recovery_reason or "EXTERNAL_ALREADY_COMMITTED",
                    unknown_outcome=False,
                    simulated=pre_inspect.simulated,
                )

                def converge_pre_committed(
                    session: Session,
                ) -> tuple[ExecutionReceipt, ExecutionCheckpoint]:
                    rec = self._receipts.record_in_session(session, receipt)
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="EXECUTION_PENDING",
                        execution_position="converging_external_commit",
                        lease=active_lease,
                        require_lease=True,
                        expected_operation_fingerprint=ctx.operation_fingerprint,
                        attempt_id=attempt_id,
                        reason="EXTERNAL_ALREADY_COMMITTED",
                    )
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=cp.version,
                        to_stage="EXECUTING",
                        execution_position="external_commit_observed",
                        lease=active_lease,
                        require_lease=True,
                        expected_operation_fingerprint=ctx.operation_fingerprint,
                        reason="EXTERNAL_ALREADY_COMMITTED",
                    )
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=cp.version,
                        to_stage="EXECUTION_RECEIPT_RECORDED",
                        execution_position="receipt_recorded",
                        lease=active_lease,
                        require_lease=True,
                        expected_operation_fingerprint=ctx.operation_fingerprint,
                        receipt_id=rec.receipt.receipt_id,
                        reason="EXTERNAL_ALREADY_COMMITTED",
                    )
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=cp.version,
                        to_stage="VERIFICATION_PENDING",
                        execution_position="awaiting_independent_verification",
                        lease=active_lease,
                        require_lease=True,
                        expected_operation_fingerprint=ctx.operation_fingerprint,
                        reason="AWAITING_INDEPENDENT_VERIFICATION",
                    )
                    return rec.receipt, cp

                persisted_receipt, checkpoint = await self._runtime._run(
                    converge_pre_committed
                )
                return DispatchResult(
                    status="VERIFICATION_PENDING",
                    reason="EXTERNAL_ALREADY_COMMITTED",
                    checkpoint=checkpoint,
                    receipt=persisted_receipt,
                    deduplicated=True,
                    permit_consumed=permit_consumed_this_dispatch,
                )

            attempt_id = uuid4()
            started_at = self._runtime.clock.utc_now()
            try:
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="EXECUTION_PENDING",
                    execution_position="execution_pending",
                    lease=active_lease,
                    require_lease=True,
                    expected_operation_fingerprint=ctx.operation_fingerprint,
                    attempt_id=attempt_id,
                    reason="DISPATCH_PENDING",
                )
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="EXECUTING",
                    execution_position="executing_external_adapter",
                    lease=active_lease,
                    require_lease=True,
                    expected_operation_fingerprint=ctx.operation_fingerprint,
                    reason="EXECUTING",
                )
            except CheckpointDriftError as drift:
                checkpoint = await self._checkpoints.get(task_id, checkpoint_id)
                checkpoint = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="BLOCKED",
                    execution_position="drift_blocked",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=drift.code,
                )
                return DispatchResult(
                    status="BLOCKED",
                    reason=drift.code,
                    checkpoint=checkpoint,
                )

            intent = DispatchIntent(
                checkpoint_id=checkpoint.checkpoint_id,
                task_id=task_id,
                plan_version_id=checkpoint.plan_version_id,
                action_node_id=checkpoint.action_node_id,
                investigation_execution_id=checkpoint.investigation_execution_id,
                proposal_id=ctx.proposal_id,
                proposal_version=ctx.proposal_version,
                grant_id=ctx.grant_id,
                permit_id=ctx.permit.permit_id,
                execution_id=ctx.permit.execution_id,
                attempt_id=attempt_id,
                action_id=ctx.action_id,
                operation=operation,
                effect_contract=ctx.permit.effect_contract,
                operation_fingerprint=ctx.operation_fingerprint,
                ledger_revision=checkpoint.ledger_revision,
                capture_artifact_id=ctx.capture_artifact_id,
                capture_digest=ctx.capture_digest,
                executor=principal,
                retry_count=checkpoint.retry_count,
            )

            try:
                outcome = await self._adapter.execute(intent)
            except SimulatedProcessCrash:
                # Leave checkpoint in EXECUTING with dangling lease to faithfully simulate crash.
                keep_lease_on_crash = True
                raise
            except Exception as exc:  # noqa: BLE001 - external adapter fault converts to UNKNOWN_OUTCOME
                completed_at = self._runtime.clock.utc_now()
                unknown_authority = ExternalAuthorityResult.build(
                    system_name="external-adapter",
                    external_operation_id=str(ctx.permit.execution_id),
                    authority_status="UNKNOWN",
                    observed_state={},
                    raw_response={"exception": type(exc).__name__},
                    recorded_at=completed_at,
                    simulated=True,
                )
                outcome = ExternalExecutionOutcome(
                    outcome_status="UNKNOWN_OUTCOME",
                    external_authority=unknown_authority,
                    unknown_outcome=True,
                    reason=f"ADAPTER_INTERRUPTED:{type(exc).__name__}",
                )

            completed_at = self._runtime.clock.utc_now()
            ended_stage: Literal[
                "EXECUTION_RECEIPT_RECORDED",
                "UNKNOWN_OUTCOME",
                "MANUAL_ESCALATION",
                "FAILED",
            ]
            if outcome.outcome_status == "SUCCEEDED":
                ended_stage = "EXECUTION_RECEIPT_RECORDED"
            elif outcome.outcome_status == "PARTIAL":
                ended_stage = "MANUAL_ESCALATION"
            elif (
                outcome.outcome_status in {"TIMEOUT", "UNKNOWN_OUTCOME"}
                or outcome.unknown_outcome
            ):
                ended_stage = "UNKNOWN_OUTCOME"
            else:
                ended_stage = "FAILED"

            receipt = ExecutionReceipt.build(
                checkpoint_id=checkpoint.checkpoint_id,
                task_id=task_id,
                plan_version_id=checkpoint.plan_version_id,
                action_node_id=checkpoint.action_node_id,
                investigation_execution_id=checkpoint.investigation_execution_id,
                executor=principal,
                proposal_id=ctx.proposal_id,
                proposal_version=ctx.proposal_version,
                grant_id=ctx.grant_id,
                permit_id=ctx.permit.permit_id,
                execution_id=ctx.permit.execution_id,
                attempt_id=attempt_id,
                action_id=ctx.action_id,
                operation=operation.operation,
                target=operation.target,
                operation_fingerprint=ctx.operation_fingerprint,
                ledger_revision=checkpoint.ledger_revision,
                capture_artifact_id=ctx.capture_artifact_id,
                capture_digest=ctx.capture_digest,
                started_stage="EXECUTING",
                ended_stage=ended_stage,
                started_at=started_at,
                completed_at=completed_at,
                outcome_status=outcome.outcome_status,
                external_authority=outcome.external_authority,
                partial_execution=outcome.partial_execution,
                retried=checkpoint.retry_count > 0,
                retry_count=checkpoint.retry_count,
                recovered=recovered,
                recovery_reason=recovery_reason,
                unknown_outcome=outcome.unknown_outcome
                or outcome.outcome_status in {"TIMEOUT", "UNKNOWN_OUTCOME"},
                simulated=outcome.external_authority.simulated,
            )
            next_stage: ExecutionStage
            next_position: str
            next_reason: str
            result_status: Literal[
                "VERIFICATION_PENDING",
                "MANUAL_ESCALATION",
                "UNKNOWN_OUTCOME",
                "FAILED",
            ]
            if outcome.outcome_status == "SUCCEEDED":
                # NEVER mark VERIFIED on handler success; independent verification is mandatory.
                next_stage = "VERIFICATION_PENDING"
                next_position = "awaiting_independent_verification"
                next_reason = "AWAITING_INDEPENDENT_VERIFICATION"
                result_status = "VERIFICATION_PENDING"
            elif outcome.outcome_status == "PARTIAL" or outcome.partial_execution:
                next_stage = "MANUAL_ESCALATION"
                next_position = "partial_execution_escalation"
                next_reason = outcome.reason or "PARTIAL_EXECUTION_REQUIRES_HUMAN"
                result_status = "MANUAL_ESCALATION"
            elif (
                outcome.outcome_status in {"TIMEOUT", "UNKNOWN_OUTCOME"}
                or outcome.unknown_outcome
            ):
                next_stage = "UNKNOWN_OUTCOME"
                next_position = "unknown_outcome_awaiting_recovery"
                next_reason = outcome.reason or "UNKNOWN_EXECUTION_OUTCOME"
                result_status = "UNKNOWN_OUTCOME"
            else:
                next_stage = "FAILED"
                next_position = "execution_failed"
                next_reason = outcome.reason or "EXECUTION_FAILED"
                result_status = "FAILED"

            # Atomically persist immutable ExecutionReceipt AND advance checkpoint in ONE
            # PostgreSQL transaction. For UNKNOWN_OUTCOME / TIMEOUT, the attempt receipt is
            # preserved immutably in the audit trail WITHOUT prematurely occupying the final
            # immutable `checkpoint.receipt_id` binding slot.
            def commit_receipt_and_checkpoint(
                session: Session,
            ) -> tuple[ExecutionReceipt, ExecutionCheckpoint]:
                rec = self._receipts.record_in_session(session, receipt)
                if result_status == "UNKNOWN_OUTCOME":
                    cp = self._checkpoints.advance_in_session(
                        session,
                        task_id=task_id,
                        checkpoint_id=checkpoint_id,
                        expected_version=checkpoint.version,
                        to_stage="UNKNOWN_OUTCOME",
                        execution_position=next_position,
                        lease=active_lease,
                        require_lease=True,
                        check_ledger_revision=False,
                        reason=next_reason,
                    )
                    return rec.receipt, cp
                cp = self._checkpoints.advance_in_session(
                    session,
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage="EXECUTION_RECEIPT_RECORDED",
                    execution_position="execution_receipt_recorded",
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    receipt_id=rec.receipt.receipt_id,
                    reason=outcome.reason or outcome.outcome_status,
                )
                cp = self._checkpoints.advance_in_session(
                    session,
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=cp.version,
                    to_stage=next_stage,
                    execution_position=next_position,
                    lease=active_lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    reason=next_reason,
                )
                return rec.receipt, cp

            persisted_receipt, checkpoint = await self._runtime._run(
                commit_receipt_and_checkpoint
            )
            return DispatchResult(
                status=result_status,
                reason=next_reason,
                checkpoint=checkpoint,
                receipt=persisted_receipt,
                permit_consumed=permit_consumed_this_dispatch,
            )
        finally:
            if owns_lease and active_lease is not None and not keep_lease_on_crash:
                try:
                    await self._checkpoints.release_lease(active_lease)
                except CheckpointError:
                    logging.getLogger(__name__).debug(
                        "Dispatcher checkpoint lease already released or expired"
                    )
