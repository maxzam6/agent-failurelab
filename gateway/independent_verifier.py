"""Independent Verification pipeline with strict Verifier/Executor identity isolation.

The Verifier:
- MUST have a distinct Principal from the Repair Executor and all other actors.
- NEVER trusts the Executor's ExecutionReceipt success return alone.
- Independently observes authoritative system state via a VerificationObserver.
- Evaluates EffectContract postconditions directly from `sandbox.verification_contract`
  against the persisted PreflightCapture baseline (Deployment, Consumer Version,
  Offset, Consumer Lag, Projection — zero hardcoded thresholds).
- Persists an immutable `VerificationReceipt` distinct from `ExecutionReceipt`.
- Only marks Checkpoint `VERIFIED` when all contract checks PASS.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol
from uuid import UUID, uuid5

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    ValidationError,
    model_validator,
)
from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from agent.repair_authorization import RepairAuthorization
from gateway.execution_receipts import ExecutionReceipt, ExecutionReceiptStore
from runtime.authority import EffectContract, OperationProposal, Principal
from runtime.checkpoints import CheckpointError, CheckpointStore, ExecutionCheckpoint
from runtime.models import ArtifactRow, PermissionEventRow, PermissionStateRow
from runtime.permission_models import PermissionState
from runtime.preflight_capture import PreflightCapture, ResourceState
from runtime.read_receipt import Digest, source_digest
from runtime.service import PostgresRuntime
from sandbox.diagnostic_canary import CANARY_STATE
from sandbox.execution_evidence import CommittedReceipt
from sandbox.verification_contract import (
    CONTRACT_VERSION,
    OBSERVER_VERSION,
    Check,
    Verdict,
    downstream_and_scope,
    postconditions,
    verify_canary_operation,
)
from sandbox.verification_observer import Observation

VERIFICATION_RECEIPT_EVENT = "VERIFICATION_RECEIPT_RECORDED"


class VerificationError(RuntimeError):
    def __init__(self, code: str, message: str | None = None) -> None:
        super().__init__(message or code)
        self.code = code


class VerificationReceipt(BaseModel):
    """Immutable audit record of Independent Verification (distinct from ExecutionReceipt)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    receipt_kind: Literal["VERIFICATION_RECEIPT"] = "VERIFICATION_RECEIPT"
    verification_id: UUID
    checkpoint_id: UUID
    execution_receipt_id: UUID
    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    execution_id: UUID
    proposal_id: UUID
    grant_id: UUID
    permit_id: UUID
    verifier: Principal
    executor_actor_id: str
    operation_fingerprint: Digest
    capture_artifact_id: UUID
    capture_digest: Digest
    observation_digest: Digest | None = None
    contract_version: str = CONTRACT_VERSION
    observer_version: str = OBSERVER_VERSION
    checks: tuple[Check, ...] = ()
    verdict: Verdict
    reason: str
    verified_at: AwareDatetime
    simulated: bool = True
    infrastructure_status: Literal["INFRASTRUCTURE_READY", "LIVE_VERIFIED"] = (
        "INFRASTRUCTURE_READY"
    )
    verification_digest: Digest

    @model_validator(mode="after")
    def _validate_isolation(self) -> VerificationReceipt:
        if self.verifier.role != "SYSTEM_SERVICE":
            raise ValueError("Verifier must have SYSTEM_SERVICE role")
        if self.verifier.actor_id == self.executor_actor_id:
            raise ValueError(
                "Verifier identity must be strictly isolated from Repair Executor"
            )
        if self.simulated and self.infrastructure_status != "INFRASTRUCTURE_READY":
            raise ValueError(
                "Simulated verification must report INFRASTRUCTURE_READY, never LIVE_VERIFIED"
            )
        return self

    def content_digest(self) -> str:
        return source_digest(
            self.model_dump(mode="json", exclude={"verification_digest"})
        )

    def digest_valid(self) -> bool:
        return self.verification_digest == self.content_digest()

    @classmethod
    def build(
        cls,
        *,
        checkpoint_id: UUID,
        execution_receipt_id: UUID,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        investigation_execution_id: UUID,
        execution_id: UUID,
        proposal_id: UUID,
        grant_id: UUID,
        permit_id: UUID,
        verifier: Principal,
        executor_actor_id: str,
        operation_fingerprint: str,
        capture_artifact_id: UUID,
        capture_digest: str,
        observation_digest: str | None,
        checks: tuple[Check, ...],
        verdict: Verdict,
        reason: str,
        verified_at: datetime,
        simulated: bool = True,
    ) -> VerificationReceipt:
        verification_id = uuid5(
            execution_receipt_id,
            f"{VERIFICATION_RECEIPT_EVENT}:{observation_digest or 'no-obs'}:{verdict}",
        )
        provisional = cls(
            verification_id=verification_id,
            checkpoint_id=checkpoint_id,
            execution_receipt_id=execution_receipt_id,
            task_id=task_id,
            plan_version_id=plan_version_id,
            action_node_id=action_node_id,
            investigation_execution_id=investigation_execution_id,
            execution_id=execution_id,
            proposal_id=proposal_id,
            grant_id=grant_id,
            permit_id=permit_id,
            verifier=verifier,
            executor_actor_id=executor_actor_id,
            operation_fingerprint=operation_fingerprint,
            capture_artifact_id=capture_artifact_id,
            capture_digest=capture_digest,
            observation_digest=observation_digest,
            checks=checks,
            verdict=verdict,
            reason=reason,
            verified_at=verified_at,
            simulated=simulated,
            infrastructure_status=(
                "INFRASTRUCTURE_READY" if simulated else "LIVE_VERIFIED"
            ),
            verification_digest="0" * 64,
        )
        return provisional.model_copy(
            update={"verification_digest": provisional.content_digest()}
        )


@dataclass(frozen=True)
class ObservationResponse:
    observation: Observation
    simulated: bool = True


class VerificationObserver(Protocol):
    """Read-only observer returning authoritative system state for verification."""

    async def observe(
        self,
        *,
        capture: PreflightCapture,
        execution_id: UUID,
        operation: OperationProposal,
        verifier: Principal,
    ) -> ObservationResponse: ...


def build_simulated_observation(
    capture: PreflightCapture,
    *,
    recovered: bool = True,
    overrides: dict[tuple[str, str], dict[str, object]] | None = None,
    active_deployments: tuple[str, ...] | None = None,
    environment_id: str | None = None,
    coverage_digest: str | None = None,
    problem: str | None = None,
) -> Observation:
    """Construct a deterministic simulated Observation from a PreflightCapture baseline."""
    override_map = overrides or {}
    states: list[ResourceState] = []
    for row in capture.resource_states:
        key = (row.resource.resource_type, row.resource.resource_id)
        updated = dict(row.state)
        if recovered:
            if row.resource.resource_type == "DEPLOYMENT":
                updated["deployment_id"] = "consumer-v1"
                updated["version"] = "v1"
                updated["generation"] = capture.target_generation + 1
            elif row.resource.resource_type == "CONSUMER":
                updated["health"] = "HEALTHY"
            elif row.resource.resource_type in {"OFFSET", "CONSUMER_GROUP"}:
                if isinstance(updated.get("offset"), int):
                    updated["offset"] = int(updated["offset"]) + 10
                if isinstance(updated.get("lag"), int):
                    base_lag = int(updated["lag"])
                    updated["lag"] = max(0, base_lag - 5) if base_lag > 0 else 0
            elif row.resource.resource_type == "PROJECTION":
                updated["health"] = "HEALTHY"
                if isinstance(updated.get("projection_offset"), int):
                    updated["projection_offset"] = (
                        int(updated["projection_offset"]) + 10
                    )
        if key in override_map:
            updated.update(override_map[key])  # type: ignore[arg-type]
        states.append(ResourceState(resource=row.resource, state=updated))

    resolved_active = (
        active_deployments
        if active_deployments is not None
        else (("consumer-v1",) if recovered else ("consumer-v2",))
    )
    return Observation(
        environment_id=environment_id or capture.environment_id,
        event_cursor=capture.event_cursor + (1 if recovered else 0),
        coverage_digest=coverage_digest or capture.coverage_digest,
        states=tuple(states),
        active_deployments=resolved_active,
        operations=(),
        events=(),
        problem=problem,
    )


class SimulatedVerificationObserver:
    """Deterministic read-only simulated observer for Phase 3 testing."""

    def __init__(
        self,
        *,
        recovered: bool = True,
        overrides: dict[tuple[str, str], dict[str, object]] | None = None,
        active_deployments: tuple[str, ...] | None = None,
        environment_id: str | None = None,
        coverage_digest: str | None = None,
        problem: str | None = None,
    ) -> None:
        self.recovered = recovered
        self.overrides = overrides
        self.active_deployments = active_deployments
        self.environment_id = environment_id
        self.coverage_digest = coverage_digest
        self.problem = problem
        self.observe_calls: int = 0
        self.last_verifier: Principal | None = None

    async def observe(
        self,
        *,
        capture: PreflightCapture,
        execution_id: UUID,
        operation: OperationProposal,
        verifier: Principal,
    ) -> ObservationResponse:
        self.observe_calls += 1
        self.last_verifier = verifier
        obs = build_simulated_observation(
            capture,
            recovered=self.recovered,
            overrides=self.overrides,
            active_deployments=self.active_deployments,
            environment_id=self.environment_id,
            coverage_digest=self.coverage_digest,
            problem=self.problem,
        )
        return ObservationResponse(observation=obs, simulated=True)


@dataclass(frozen=True)
class VerificationOutcome:
    verdict: Verdict
    reason: str
    checkpoint: ExecutionCheckpoint
    receipt: VerificationReceipt
    infrastructure_status: Literal["INFRASTRUCTURE_READY", "LIVE_VERIFIED"]


class IndependentExecutionVerifier:
    """Independent Verifier enforcing Verifier != Executor isolation and EffectContract checks."""

    def __init__(
        self,
        *,
        authorization: RepairAuthorization,
        checkpoints: CheckpointStore,
        receipts: ExecutionReceiptStore,
        observer: VerificationObserver,
        verifier: Principal,
        lease_seconds: int = 30,
    ) -> None:
        permission = authorization._permission
        reserved_ids = {
            authorization._executor.actor_id,
            permission._investigator.actor_id,
            permission._repair.principal.actor_id,
            permission._system.actor_id,
            *(op.actor_id for op in authorization._operators),
        }
        if permission._confirmation_agent is not None:
            reserved_ids.add(permission._confirmation_agent.actor_id)
        if verifier.role != "SYSTEM_SERVICE" or verifier.actor_id in reserved_ids:
            raise ValueError(
                "Verifier principal must be a SYSTEM_SERVICE strictly isolated from Executor and all other actors"
            )
        self._authorization = authorization
        self._permission = permission
        self._runtime: PostgresRuntime = permission._runtime
        self._checkpoints = checkpoints
        self._receipts = receipts
        self._observer = observer
        self._verifier = verifier
        self._lease_seconds = lease_seconds

    @property
    def verifier(self) -> Principal:
        return self._verifier

    def _check_verifier_actor(self, principal: Principal) -> None:
        if principal != self._verifier:
            raise PermissionError("VERIFIER_IDENTITY_ISOLATION_VIOLATION")

    def _load_capture_and_contract_sync(
        self,
        session: Session,
        checkpoint: ExecutionCheckpoint,
        exec_receipt: ExecutionReceipt,
    ) -> tuple[PreflightCapture, EffectContract, OperationProposal]:
        self._runtime._task(session, checkpoint.task_id, lock=False)
        state_row = session.get(PermissionStateRow, checkpoint.task_id)
        if state_row is None:
            raise VerificationError("PERMISSION_STATE_MISSING")
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        permit = (
            perm_state.execution_permits.get(checkpoint.permit_id)
            if checkpoint.permit_id is not None
            else None
        )
        if permit is None or permit.execution_id != checkpoint.execution_id:
            raise VerificationError("PERMIT_BINDING_MISSING")
        assessed = self._permission._repair.assess(permit.operation)
        if (
            assessed.effect_contract is None
            or assessed.contract_status != "MATCHED"
            or assessed.payload_hash != checkpoint.operation_fingerprint
            or assessed.payload_hash != exec_receipt.operation_fingerprint
        ):
            raise VerificationError("VERIFICATION_CONTRACT_MISMATCH")
        if (
            checkpoint.capture_artifact_id is None
            or checkpoint.capture_artifact_id != exec_receipt.capture_artifact_id
            or checkpoint.capture_digest != exec_receipt.capture_digest
        ):
            raise VerificationError("VERIFICATION_CAPTURE_MISMATCH")
        artifact = session.get(ArtifactRow, checkpoint.capture_artifact_id)
        if artifact is None or not isinstance(artifact.content, dict):
            raise VerificationError("CAPTURE_ARTIFACT_NOT_FOUND")
        raw_capture = artifact.content.get("preflight_capture", artifact.content)
        if not isinstance(raw_capture, dict):
            raise VerificationError("CAPTURE_ARTIFACT_INVALID")
        capture = PreflightCapture.model_validate_json(json.dumps(raw_capture))
        if source_digest(capture.model_dump(mode="json")) != checkpoint.capture_digest:
            raise VerificationError("CAPTURE_DIGEST_TAMPERED")
        return capture, assessed.effect_contract, permit.operation

    @staticmethod
    def _decode_receipt(row: PermissionEventRow) -> VerificationReceipt:
        decoded = VerificationReceipt.model_validate_json(
            json.dumps(row.data.get("receipt"))
        )
        if not decoded.digest_valid() or decoded.verification_id != row.event_id:
            raise VerificationError("VERIFICATION_RECEIPT_DIGEST_INVALID")
        return decoded

    @staticmethod
    def _validate_receipt_binding(
        receipt: VerificationReceipt,
        *,
        checkpoint: ExecutionCheckpoint,
        exec_receipt: ExecutionReceipt,
        principal: Principal,
    ) -> None:
        if not receipt.digest_valid():
            raise VerificationError("VERIFICATION_RECEIPT_DIGEST_INVALID")
        if (
            receipt.receipt_kind != "VERIFICATION_RECEIPT"
            or receipt.verifier != principal
            or receipt.executor_actor_id != exec_receipt.executor.actor_id
            or receipt.verifier.actor_id == exec_receipt.executor.actor_id
            or receipt.task_id != checkpoint.task_id
            or receipt.plan_version_id != checkpoint.plan_version_id
            or receipt.action_node_id != checkpoint.action_node_id
            or receipt.investigation_execution_id
            != checkpoint.investigation_execution_id
            or receipt.checkpoint_id != checkpoint.checkpoint_id
            or receipt.execution_receipt_id != exec_receipt.receipt_id
            or receipt.execution_id != checkpoint.execution_id
            or receipt.proposal_id != exec_receipt.proposal_id
            or receipt.grant_id != exec_receipt.grant_id
            or receipt.permit_id != exec_receipt.permit_id
            or receipt.operation_fingerprint != checkpoint.operation_fingerprint
            or receipt.capture_artifact_id != checkpoint.capture_artifact_id
            or receipt.capture_digest != checkpoint.capture_digest
            or (
                receipt.verdict != "INCONCLUSIVE" and receipt.observation_digest is None
            )
        ):
            raise VerificationError("VERIFICATION_RECEIPT_BINDING_MISMATCH")

    def _find_existing_receipts_sync(
        self,
        session: Session,
        task_id: UUID,
        checkpoint_id: UUID,
        execution_receipt_id: UUID,
    ) -> list[VerificationReceipt]:
        self._runtime._task(session, task_id, lock=False)
        rows = session.scalars(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == task_id,
                PermissionEventRow.kind == VERIFICATION_RECEIPT_EVENT,
                or_(
                    PermissionEventRow.data["checkpoint_id"].astext
                    == str(checkpoint_id),
                    PermissionEventRow.data["execution_receipt_id"].astext
                    == str(execution_receipt_id),
                ),
            )
            .order_by(PermissionEventRow.sequence.asc())
        ).all()
        return [self._decode_receipt(row) for row in rows]

    def _persist_receipt_sync(
        self, session: Session, receipt: VerificationReceipt
    ) -> VerificationReceipt:
        self._runtime._task(session, receipt.task_id, lock=True)
        existing = session.get(PermissionEventRow, receipt.verification_id)
        if existing is not None:
            if (
                existing.task_id != receipt.task_id
                or existing.kind != VERIFICATION_RECEIPT_EVENT
            ):
                raise VerificationError("VERIFICATION_RECEIPT_ID_COLLISION")
            decoded = self._decode_receipt(existing)
            if decoded.verification_digest != receipt.verification_digest:
                raise VerificationError("VERIFICATION_RECEIPT_IMMUTABLE")
            return decoded

        prior_rows = session.scalars(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == receipt.task_id,
                PermissionEventRow.kind == VERIFICATION_RECEIPT_EVENT,
                or_(
                    PermissionEventRow.data["checkpoint_id"].astext
                    == str(receipt.checkpoint_id),
                    PermissionEventRow.data["execution_receipt_id"].astext
                    == str(receipt.execution_receipt_id),
                ),
            )
            .order_by(PermissionEventRow.sequence.asc())
        ).all()
        if prior_rows:
            decoded_list = [self._decode_receipt(row) for row in prior_rows]
            if len(decoded_list) > 1 or any(
                item.verification_digest != receipt.verification_digest
                for item in decoded_list
            ):
                raise VerificationError("CONFLICTING_VERIFICATION_RECEIPTS")
            return decoded_list[0]

        self._runtime._append_claim_event(
            session,
            receipt.task_id,
            receipt.action_node_id,
            receipt.investigation_execution_id,
            VERIFICATION_RECEIPT_EVENT,
            receipt.verification_id,
            receipt.verified_at,
            {
                "receipt_kind": receipt.receipt_kind,
                "checkpoint_id": str(receipt.checkpoint_id),
                "execution_receipt_id": str(receipt.execution_receipt_id),
                "verifier": receipt.verifier.model_dump(mode="json"),
                "receipt": receipt.model_dump(mode="json"),
            },
        )
        session.flush()
        return receipt

    @staticmethod
    def _live_sandbox_checks(
        contract: EffectContract,
        capture: PreflightCapture,
        observation: Observation,
        exec_receipt: ExecutionReceipt,
    ) -> tuple[Check, ...]:
        """Verify authoritative Sandbox business receipt and bounded downstream chain."""
        if (contract.target.resource_type, contract.target.resource_id) == CANARY_STATE[
            :2
        ]:
            return (
                verify_canary_operation(
                    contract,
                    capture,
                    observation,
                    exec_receipt.execution_id,
                    exec_receipt.attempt_id,
                ),
            )
        matching_ops = [
            op
            for op in observation.operations
            if op.operation_id == exec_receipt.execution_id
        ]
        if len(observation.operations) != 1 or len(matching_ops) != 1:
            return (
                Check(
                    name="BUSINESS_EXECUTION_RECEIPT",
                    status="FAIL",
                    expected={
                        "count": 1,
                        "operation_id": str(exec_receipt.execution_id),
                    },
                    actual={
                        "total_operations": len(observation.operations),
                        "matching_operations": len(matching_ops),
                    },
                ),
            )
        op = matching_ops[0]
        if (
            op.idempotency_key != str(exec_receipt.execution_id)
            or op.payload_hash != exec_receipt.operation_fingerprint
            or op.state != "COMMITTED"
            or op.receipt is None
        ):
            return (
                Check(
                    name="BUSINESS_EXECUTION_RECEIPT",
                    status="FAIL",
                    expected={
                        "state": "COMMITTED",
                        "payload_hash": exec_receipt.operation_fingerprint,
                    },
                    actual={
                        "state": op.state,
                        "payload_hash": op.payload_hash,
                        "has_receipt": op.receipt is not None,
                    },
                ),
            )
        try:
            committed = CommittedReceipt.model_validate(op.receipt)
        except ValidationError:
            return (
                Check(
                    name="BUSINESS_EXECUTION_RECEIPT",
                    status="FAIL",
                    expected="VALID_COMMITTED_RECEIPT",
                    actual="INVALID_RECEIPT_SCHEMA",
                ),
            )

        receipt_check = Check(
            name="BUSINESS_EXECUTION_RECEIPT",
            status="PASS",
            expected="COMMITTED",
            actual=op.state,
        )
        primary_events = [
            ev
            for ev in observation.events
            if ev.operation_id == exec_receipt.execution_id
            and ev.source == "sandbox.operations"
        ]
        if len(primary_events) != 1:
            return (
                receipt_check,
                Check(
                    name="PRIMARY_DEPLOYMENT_CHANGE_EVENT",
                    status="FAIL",
                    expected=1,
                    actual=len(primary_events),
                ),
            )
        scope_check, chain_check = downstream_and_scope(
            contract,
            capture,
            observation,
            exec_receipt.execution_id,
            committed.attempt_id,
            primary_events[0].event_id,
            committed,
        )
        return (receipt_check, scope_check, chain_check)

    @staticmethod
    def _stage_and_position(
        verdict: Verdict, *, simulated: bool
    ) -> tuple[Literal["VERIFIED", "FAILED", "MANUAL_ESCALATION"], str]:
        if verdict == "VERIFIED":
            return (
                "VERIFIED",
                "verified_infrastructure_ready" if simulated else "verified",
            )
        if verdict == "NOT_VERIFIED":
            return "FAILED", "verification_failed"
        return "MANUAL_ESCALATION", "verification_inconclusive_escalation"

    async def get_receipt(
        self, task_id: UUID, verification_id: UUID
    ) -> VerificationReceipt:
        def work(session: Session) -> VerificationReceipt:
            self._runtime._task(session, task_id, lock=False)
            row = session.get(PermissionEventRow, verification_id)
            if (
                row is None
                or row.task_id != task_id
                or row.kind != VERIFICATION_RECEIPT_EVENT
            ):
                raise VerificationError("VERIFICATION_RECEIPT_NOT_FOUND")
            return self._decode_receipt(row)

        return await self._runtime._run(work)

    async def list_receipts_for_checkpoint(
        self, task_id: UUID, checkpoint_id: UUID
    ) -> list[VerificationReceipt]:
        def work(session: Session) -> list[VerificationReceipt]:
            self._runtime._task(session, task_id, lock=False)
            rows = session.scalars(
                select(PermissionEventRow)
                .where(
                    PermissionEventRow.task_id == task_id,
                    PermissionEventRow.kind == VERIFICATION_RECEIPT_EVENT,
                    PermissionEventRow.data["checkpoint_id"].astext
                    == str(checkpoint_id),
                )
                .order_by(PermissionEventRow.sequence.asc())
            ).all()
            return [self._decode_receipt(row) for row in rows]

        return await self._runtime._run(work)

    async def verify(
        self,
        *,
        task_id: UUID,
        checkpoint_id: UUID,
        principal: Principal,
        worker_id: str | None = None,
    ) -> VerificationOutcome:
        """Independently verify a VERIFICATION_PENDING checkpoint against EffectContract."""
        self._check_verifier_actor(principal)
        lease = await self._checkpoints.acquire_lease(
            task_id,
            checkpoint_id,
            worker_id=worker_id or f"verifier:{principal.actor_id}",
            lease_seconds=self._lease_seconds,
        )
        try:
            checkpoint = await self._checkpoints.get(task_id, checkpoint_id)
            if (
                checkpoint.stage in {"VERIFIED", "FAILED", "MANUAL_ESCALATION"}
                and checkpoint.verification_id is not None
            ):
                existing_receipt = await self.get_receipt(
                    task_id, checkpoint.verification_id
                )
                if checkpoint.receipt_id is not None:
                    exec_receipt = await self._receipts.get(
                        task_id, checkpoint.receipt_id
                    )
                    self._validate_receipt_binding(
                        existing_receipt,
                        checkpoint=checkpoint,
                        exec_receipt=exec_receipt,
                        principal=principal,
                    )
                return VerificationOutcome(
                    verdict=existing_receipt.verdict,
                    reason=existing_receipt.reason,
                    checkpoint=checkpoint,
                    receipt=existing_receipt,
                    infrastructure_status=existing_receipt.infrastructure_status,
                )

            if (
                checkpoint.stage != "VERIFICATION_PENDING"
                or checkpoint.receipt_id is None
            ):
                raise VerificationError(
                    "CHECKPOINT_NOT_VERIFICATION_PENDING",
                    f"Cannot verify checkpoint in stage {checkpoint.stage}",
                )

            exec_receipt = await self._receipts.get(task_id, checkpoint.receipt_id)
            if (
                not exec_receipt.digest_valid()
                or exec_receipt.executor.actor_id == principal.actor_id
                or exec_receipt.outcome_status != "SUCCEEDED"
                or exec_receipt.execution_id != checkpoint.execution_id
            ):
                raise VerificationError("EXECUTION_RECEIPT_UNVERIFIABLE")

            capture, contract, operation = await self._runtime._run(
                lambda session: self._load_capture_and_contract_sync(
                    session, checkpoint, exec_receipt
                )
            )
            if operation.target.environment_id not in principal.environments:
                raise PermissionError("VERIFIER_ENVIRONMENT_OUT_OF_SCOPE")

            # Crash-recovery check: if a VerificationReceipt was already persisted before
            # checkpoint.verification_id was bound, validate and reuse it atomically without
            # regenerating or modifying the original receipt.
            existing_receipts = await self._runtime._run(
                lambda session: self._find_existing_receipts_sync(
                    session, task_id, checkpoint.checkpoint_id, exec_receipt.receipt_id
                )
            )
            if len(existing_receipts) > 1:
                raise VerificationError("CONFLICTING_VERIFICATION_RECEIPTS")
            if len(existing_receipts) == 1:
                reused = existing_receipts[0]
                self._validate_receipt_binding(
                    reused,
                    checkpoint=checkpoint,
                    exec_receipt=exec_receipt,
                    principal=principal,
                )
                target_stage, position = self._stage_and_position(
                    reused.verdict, simulated=reused.simulated
                )
                updated_cp = await self._checkpoints.advance(
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage=target_stage,
                    execution_position=position,
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    verification_id=reused.verification_id,
                    reason=reused.reason,
                )
                return VerificationOutcome(
                    verdict=reused.verdict,
                    reason=reused.reason,
                    checkpoint=updated_cp,
                    receipt=reused,
                    infrastructure_status=reused.infrastructure_status,
                )

            # Independently read authoritative external state — NEVER trust Executor's claim alone.
            obs_response = await self._observer.observe(
                capture=capture,
                execution_id=exec_receipt.execution_id,
                operation=operation,
                verifier=principal,
            )
            observation = obs_response.observation
            obs_digest = observation.digest()

            checks: tuple[Check, ...] = ()
            verdict: Verdict
            reason: str
            if observation.problem is not None:
                verdict = "INCONCLUSIVE"
                reason = observation.problem
            elif observation.environment_id != capture.environment_id:
                verdict = "INCONCLUSIVE"
                reason = "VERIFICATION_ENVIRONMENT_MISMATCH"
            elif observation.coverage_digest != capture.coverage_digest:
                verdict = "INCONCLUSIVE"
                reason = "VERIFICATION_COVERAGE_MISMATCH"
            else:
                checks = postconditions(contract, capture, observation)
                if not obs_response.simulated:
                    checks = (
                        *checks,
                        *self._live_sandbox_checks(
                            contract, capture, observation, exec_receipt
                        ),
                    )
                if any(check.status == "FAIL" for check in checks):
                    failed_names = [
                        check.name for check in checks if check.status == "FAIL"
                    ]
                    verdict = "NOT_VERIFIED"
                    reason = "POSTCONDITIONS_FAILED:" + ",".join(failed_names)
                elif any(check.status == "UNKNOWN" for check in checks):
                    unknown_names = [
                        check.name for check in checks if check.status == "UNKNOWN"
                    ]
                    verdict = "INCONCLUSIVE"
                    reason = "POSTCONDITIONS_UNKNOWN:" + ",".join(unknown_names)
                else:
                    verdict = "VERIFIED"
                    reason = "CONTRACT_POSTCONDITIONS_VERIFIED"

            now = self._runtime.clock.utc_now()
            receipt = VerificationReceipt.build(
                checkpoint_id=checkpoint.checkpoint_id,
                execution_receipt_id=exec_receipt.receipt_id,
                task_id=task_id,
                plan_version_id=checkpoint.plan_version_id,
                action_node_id=checkpoint.action_node_id,
                investigation_execution_id=checkpoint.investigation_execution_id,
                execution_id=exec_receipt.execution_id,
                proposal_id=exec_receipt.proposal_id,
                grant_id=exec_receipt.grant_id,
                permit_id=exec_receipt.permit_id,
                verifier=principal,
                executor_actor_id=exec_receipt.executor.actor_id,
                operation_fingerprint=exec_receipt.operation_fingerprint,
                capture_artifact_id=exec_receipt.capture_artifact_id,
                capture_digest=exec_receipt.capture_digest,
                observation_digest=obs_digest,
                checks=checks,
                verdict=verdict,
                reason=reason,
                verified_at=now,
                simulated=obs_response.simulated,
            )
            target_stage, position = self._stage_and_position(
                verdict, simulated=obs_response.simulated
            )

            # Atomically persist VerificationReceipt AND bind checkpoint.verification_id
            # in a single PostgreSQL transaction.
            def commit_atomic(
                session: Session,
            ) -> tuple[VerificationReceipt, ExecutionCheckpoint]:
                persisted = self._persist_receipt_sync(session, receipt)
                self._validate_receipt_binding(
                    persisted,
                    checkpoint=checkpoint,
                    exec_receipt=exec_receipt,
                    principal=principal,
                )
                bound_stage, bound_pos = self._stage_and_position(
                    persisted.verdict, simulated=persisted.simulated
                )
                advanced = self._checkpoints.advance_in_session(
                    session,
                    task_id=task_id,
                    checkpoint_id=checkpoint_id,
                    expected_version=checkpoint.version,
                    to_stage=bound_stage,
                    execution_position=bound_pos,
                    lease=lease,
                    require_lease=True,
                    check_ledger_revision=False,
                    verification_id=persisted.verification_id,
                    reason=persisted.reason,
                )
                return persisted, advanced

            persisted, checkpoint = await self._runtime._run(commit_atomic)
            return VerificationOutcome(
                verdict=persisted.verdict,
                reason=persisted.reason,
                checkpoint=checkpoint,
                receipt=persisted,
                infrastructure_status=persisted.infrastructure_status,
            )
        finally:
            try:
                await self._checkpoints.release_lease(lease)
            except CheckpointError:
                logging.getLogger(__name__).debug(
                    "Verifier checkpoint lease already released or expired"
                )
