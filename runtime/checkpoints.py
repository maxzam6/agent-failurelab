"""Persistent PostgreSQL checkpoints with OCC, fenced worker leases, and drift checks.

Checkpoints record execution orchestration progress and recovery position only.
They never embed the Result Tree, full Artifact payloads, or Investigation Ledger
contents; only compact UUID references are stored.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from runtime.models import (
    ActionRow,
    ExecutionCheckpointRow,
    PermissionEventRow,
    PermissionStateRow,
    PlanRow,
)
from runtime.permission_models import PermissionState
from runtime.read_receipt import Digest
from runtime.repositories import LedgerRepository
from runtime.service import PostgresRuntime

ExecutionStage = Literal[
    "PREPARED",
    "HUMAN_APPROVED",
    "GRANTED",
    "PERMIT_VALIDATED",
    "DISPATCH_READY",
    "EXECUTION_PENDING",
    "EXECUTING",
    "EXECUTION_RECEIPT_RECORDED",
    "VERIFICATION_PENDING",
    "VERIFIED",
    "RETRY_PENDING",
    "RECOVERY_PENDING",
    "UNKNOWN_OUTCOME",
    "BLOCKED",
    "FAILED",
    "MANUAL_ESCALATION",
]

TERMINAL_STAGES: frozenset[ExecutionStage] = frozenset(
    {"VERIFIED", "FAILED", "MANUAL_ESCALATION"}
)

RECOVERABLE_STAGES: frozenset[ExecutionStage] = frozenset(
    {
        "DISPATCH_READY",
        "EXECUTION_PENDING",
        "EXECUTING",
        "EXECUTION_RECEIPT_RECORDED",
        "VERIFICATION_PENDING",
        "RETRY_PENDING",
        "RECOVERY_PENDING",
        "UNKNOWN_OUTCOME",
    }
)

ALLOWED_TRANSITIONS: dict[ExecutionStage, frozenset[ExecutionStage]] = {
    "PREPARED": frozenset({"HUMAN_APPROVED", "BLOCKED", "FAILED", "MANUAL_ESCALATION"}),
    "HUMAN_APPROVED": frozenset({"GRANTED", "BLOCKED", "FAILED", "MANUAL_ESCALATION"}),
    "GRANTED": frozenset(
        {"PERMIT_VALIDATED", "BLOCKED", "FAILED", "MANUAL_ESCALATION"}
    ),
    "PERMIT_VALIDATED": frozenset(
        {"DISPATCH_READY", "BLOCKED", "FAILED", "MANUAL_ESCALATION"}
    ),
    "DISPATCH_READY": frozenset(
        {
            "EXECUTION_PENDING",
            "RECOVERY_PENDING",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "EXECUTION_PENDING": frozenset(
        {
            "EXECUTING",
            "RECOVERY_PENDING",
            "RETRY_PENDING",
            "UNKNOWN_OUTCOME",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "EXECUTING": frozenset(
        {
            "EXECUTION_RECEIPT_RECORDED",
            "UNKNOWN_OUTCOME",
            "RECOVERY_PENDING",
            "RETRY_PENDING",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "EXECUTION_RECEIPT_RECORDED": frozenset(
        {
            "VERIFICATION_PENDING",
            "UNKNOWN_OUTCOME",
            "RECOVERY_PENDING",
            "RETRY_PENDING",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "VERIFICATION_PENDING": frozenset(
        {"VERIFIED", "RECOVERY_PENDING", "BLOCKED", "FAILED", "MANUAL_ESCALATION"}
    ),
    "RETRY_PENDING": frozenset(
        {
            "DISPATCH_READY",
            "EXECUTION_PENDING",
            "RECOVERY_PENDING",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "RECOVERY_PENDING": frozenset(
        {
            "DISPATCH_READY",
            "RETRY_PENDING",
            "EXECUTION_RECEIPT_RECORDED",
            "VERIFICATION_PENDING",
            "UNKNOWN_OUTCOME",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "UNKNOWN_OUTCOME": frozenset(
        {
            "RECOVERY_PENDING",
            "EXECUTION_RECEIPT_RECORDED",
            "VERIFICATION_PENDING",
            "BLOCKED",
            "FAILED",
            "MANUAL_ESCALATION",
        }
    ),
    "BLOCKED": frozenset({"MANUAL_ESCALATION"}),
    "VERIFIED": frozenset(),
    "FAILED": frozenset(),
    "MANUAL_ESCALATION": frozenset(),
}

CHECKPOINT_CREATED_EVENT = "EXECUTION_CHECKPOINT_CREATED"
CHECKPOINT_ADVANCED_EVENT = "EXECUTION_CHECKPOINT_ADVANCED"
CHECKPOINT_LEASE_ACQUIRED_EVENT = "EXECUTION_CHECKPOINT_LEASE_ACQUIRED"
CHECKPOINT_LEASE_TAKEN_OVER_EVENT = "EXECUTION_CHECKPOINT_LEASE_TAKEN_OVER"
CHECKPOINT_LEASE_RELEASED_EVENT = "EXECUTION_CHECKPOINT_LEASE_RELEASED"

MAX_EVIDENCE_REFS = 64


class CheckpointError(RuntimeError):
    """Base error for persistent execution checkpoint failures."""

    def __init__(self, code: str, message: str | None = None) -> None:
        super().__init__(message or code)
        self.code = code


class CheckpointNotFound(CheckpointError):
    pass


class CheckpointConflict(CheckpointError):
    pass


class CheckpointVersionConflict(CheckpointError):
    pass


class CheckpointLeaseConflict(CheckpointError):
    pass


class CheckpointLeaseLost(CheckpointError):
    pass


class CheckpointTransitionError(CheckpointError):
    pass


class CheckpointDriftError(CheckpointError):
    pass


class CheckpointLease(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    checkpoint_id: UUID
    task_id: UUID
    worker_id: str
    lease_token: UUID
    lease_generation: int = Field(ge=1)
    lease_expires_at: AwareDatetime


class ExecutionCheckpoint(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    checkpoint_id: UUID
    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    stage: ExecutionStage
    execution_position: str
    version: int = Field(ge=0)
    proposal_id: UUID | None = None
    proposal_version: str | None = None
    grant_id: UUID | None = None
    permit_id: UUID | None = None
    execution_id: UUID | None = None
    attempt_id: UUID | None = None
    capture_artifact_id: UUID | None = None
    capture_digest: Digest | None = None
    operation_fingerprint: Digest
    ledger_revision: int = Field(ge=0)
    evidence_refs: tuple[UUID, ...] = ()
    receipt_id: UUID | None = None
    verification_id: UUID | None = None
    retry_count: int = Field(ge=0)
    last_transition_id: UUID | None = None
    last_reason: str | None = None
    lease_owner: str | None = None
    lease_token: UUID | None = None
    lease_generation: int = Field(ge=0)
    lease_expires_at: AwareDatetime | None = None
    created_at: AwareDatetime
    updated_at: AwareDatetime

    @property
    def is_terminal(self) -> bool:
        return self.stage in TERMINAL_STAGES


def _to_model(row: ExecutionCheckpointRow) -> ExecutionCheckpoint:
    return ExecutionCheckpoint(
        checkpoint_id=row.checkpoint_id,
        task_id=row.task_id,
        plan_version_id=row.plan_version_id,
        action_node_id=row.action_node_id,
        investigation_execution_id=row.investigation_execution_id,
        stage=row.stage,  # type: ignore[arg-type]
        execution_position=row.execution_position,
        version=row.version,
        proposal_id=row.proposal_id,
        proposal_version=row.proposal_version,
        grant_id=row.grant_id,
        permit_id=row.permit_id,
        execution_id=row.execution_id,
        attempt_id=row.attempt_id,
        capture_artifact_id=row.capture_artifact_id,
        capture_digest=row.capture_digest,
        operation_fingerprint=row.operation_fingerprint,
        ledger_revision=row.ledger_revision,
        evidence_refs=tuple(UUID(ref) for ref in row.evidence_refs),
        receipt_id=row.receipt_id,
        verification_id=row.verification_id,
        retry_count=row.retry_count,
        last_transition_id=row.last_transition_id,
        last_reason=row.last_reason,
        lease_owner=row.lease_owner,
        lease_token=row.lease_token,
        lease_generation=row.lease_generation,
        lease_expires_at=row.lease_expires_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _normalize_evidence_refs(refs: Sequence[UUID]) -> list[str]:
    unique: list[str] = []
    seen: set[UUID] = set()
    for ref in refs:
        if not isinstance(ref, UUID):
            raise TypeError(
                "Checkpoint evidence_refs must contain UUID references only"
            )
        if ref not in seen:
            seen.add(ref)
            unique.append(str(ref))
    if len(unique) > MAX_EVIDENCE_REFS:
        raise ValueError(
            f"Checkpoint evidence_refs exceeds compact bound ({MAX_EVIDENCE_REFS})"
        )
    return unique


class CheckpointStore:
    """Stateless PostgreSQL-backed store for Repair execution checkpoints."""

    def __init__(self, runtime: PostgresRuntime) -> None:
        self._runtime = runtime

    def _lock_row(
        self, session: Session, task_id: UUID, checkpoint_id: UUID
    ) -> ExecutionCheckpointRow:
        self._runtime._task(session, task_id, lock=True)
        row = session.scalar(
            select(ExecutionCheckpointRow)
            .where(
                ExecutionCheckpointRow.task_id == task_id,
                ExecutionCheckpointRow.checkpoint_id == checkpoint_id,
            )
            .with_for_update()
        )
        if row is None:
            raise CheckpointNotFound("CHECKPOINT_NOT_FOUND")
        return row

    def _check_lease(
        self,
        row: ExecutionCheckpointRow,
        lease: CheckpointLease | None,
        now: datetime,
        *,
        require_lease: bool,
    ) -> None:
        active_lease = (
            row.lease_owner is not None
            and row.lease_token is not None
            and row.lease_expires_at is not None
            and row.lease_expires_at > now
        )
        if lease is None:
            if require_lease:
                raise CheckpointLeaseLost("CHECKPOINT_LEASE_REQUIRED")
            if active_lease:
                raise CheckpointLeaseConflict("CHECKPOINT_LEASE_HELD")
            return
        if (
            lease.checkpoint_id != row.checkpoint_id
            or lease.task_id != row.task_id
            or row.lease_owner != lease.worker_id
            or row.lease_token != lease.lease_token
            or row.lease_generation != lease.lease_generation
            or row.lease_expires_at is None
            or row.lease_expires_at <= now
        ):
            raise CheckpointLeaseLost("CHECKPOINT_LEASE_LOST")

    async def save_initial(
        self,
        *,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        investigation_execution_id: UUID,
        operation_fingerprint: str,
        ledger_revision: int,
        stage: Literal["PREPARED"] = "PREPARED",
        execution_position: str = "prepared",
        proposal_id: UUID | None = None,
        proposal_version: str | None = None,
        grant_id: UUID | None = None,
        permit_id: UUID | None = None,
        execution_id: UUID | None = None,
        capture_artifact_id: UUID | None = None,
        capture_digest: str | None = None,
        evidence_refs: Sequence[UUID] = (),
        reason: str | None = None,
    ) -> ExecutionCheckpoint:
        """Create or idempotently fetch the persistent PREPARED checkpoint for a proposal/action.

        Only initial stage `PREPARED` is permitted so callers cannot skip human
        approval or execution authorization stages at creation time.
        """
        if stage != "PREPARED":
            raise CheckpointTransitionError(
                "CHECKPOINT_INVALID_INITIAL_STAGE",
                f"Initial checkpoint stage must be PREPARED, got {stage!r}",
            )
        if grant_id is not None or permit_id is not None or execution_id is not None:
            raise CheckpointTransitionError(
                "CHECKPOINT_INITIAL_AUTHORIZATION_FORBIDDEN",
                "Initial PREPARED checkpoint cannot pre-bind grant_id, permit_id, or execution_id",
            )
        if not execution_position or not execution_position.strip():
            raise ValueError("execution_position must be non-empty")
        normalized_refs = _normalize_evidence_refs(evidence_refs)

        def work(session: Session) -> ExecutionCheckpoint:
            self._runtime._task(session, task_id, lock=True)
            action = self._runtime._action(session, action_node_id, task_id, lock=True)
            plan = session.get(PlanRow, plan_version_id)
            if (
                plan is None
                or plan.task_id != task_id
                or action.plan_version_id != plan_version_id
            ):
                raise CheckpointConflict("CHECKPOINT_PLAN_ACTION_MISMATCH")
            if normalized_refs:
                self._runtime._refs(
                    session, action, [UUID(ref) for ref in normalized_refs]
                )
            ledger = LedgerRepository(session).get(action_node_id)
            if ledger.revision != ledger_revision:
                raise CheckpointDriftError("LEDGER_REVISION_CHANGED")

            existing = None
            if proposal_id is not None:
                existing = session.scalar(
                    select(ExecutionCheckpointRow)
                    .where(
                        ExecutionCheckpointRow.task_id == task_id,
                        ExecutionCheckpointRow.action_node_id == action_node_id,
                        ExecutionCheckpointRow.proposal_id == proposal_id,
                    )
                    .with_for_update()
                )
            if existing is not None:
                if (
                    existing.plan_version_id != plan_version_id
                    or existing.investigation_execution_id != investigation_execution_id
                    or existing.operation_fingerprint != operation_fingerprint
                    or existing.ledger_revision != ledger_revision
                    or existing.capture_artifact_id != capture_artifact_id
                    or existing.capture_digest != capture_digest
                ):
                    raise CheckpointConflict("CHECKPOINT_BINDING_CONFLICT")
                return _to_model(existing)

            now = self._runtime.clock.utc_now()
            checkpoint_id = (
                uuid5(
                    proposal_id,
                    f"execution-checkpoint:{task_id}:{action_node_id}",
                )
                if proposal_id is not None
                else uuid4()
            )
            row = ExecutionCheckpointRow(
                checkpoint_id=checkpoint_id,
                task_id=task_id,
                plan_version_id=plan_version_id,
                action_node_id=action_node_id,
                investigation_execution_id=investigation_execution_id,
                stage=stage,
                execution_position=execution_position,
                version=0,
                proposal_id=proposal_id,
                proposal_version=proposal_version,
                grant_id=grant_id,
                permit_id=permit_id,
                execution_id=execution_id,
                attempt_id=None,
                capture_artifact_id=capture_artifact_id,
                capture_digest=capture_digest,
                operation_fingerprint=operation_fingerprint,
                ledger_revision=ledger_revision,
                evidence_refs=normalized_refs,
                receipt_id=None,
                verification_id=None,
                retry_count=0,
                last_transition_id=None,
                last_reason=reason,
                lease_owner=None,
                lease_token=None,
                lease_generation=0,
                lease_expires_at=None,
                created_at=now,
                updated_at=now,
            )
            session.add(row)
            session.flush()
            self._runtime._append_claim_event(
                session,
                task_id,
                action_node_id,
                investigation_execution_id,
                CHECKPOINT_CREATED_EVENT,
                uuid5(checkpoint_id, CHECKPOINT_CREATED_EVENT),
                now,
                {
                    "checkpoint_id": str(checkpoint_id),
                    "stage": stage,
                    "execution_position": execution_position,
                    "version": 0,
                    "proposal_id": str(proposal_id) if proposal_id else None,
                    "operation_fingerprint": operation_fingerprint,
                    "ledger_revision": ledger_revision,
                    "evidence_refs": normalized_refs,
                },
            )
            return _to_model(row)

        return await self._runtime._run(work)

    async def get(self, task_id: UUID, checkpoint_id: UUID) -> ExecutionCheckpoint:
        def work(session: Session) -> ExecutionCheckpoint:
            self._runtime._task(session, task_id, lock=False)
            row = session.scalar(
                select(ExecutionCheckpointRow).where(
                    ExecutionCheckpointRow.task_id == task_id,
                    ExecutionCheckpointRow.checkpoint_id == checkpoint_id,
                )
            )
            if row is None:
                raise CheckpointNotFound("CHECKPOINT_NOT_FOUND")
            return _to_model(row)

        return await self._runtime._run(work)

    async def get_by_proposal(
        self, task_id: UUID, action_node_id: UUID, proposal_id: UUID
    ) -> ExecutionCheckpoint | None:
        def work(session: Session) -> ExecutionCheckpoint | None:
            self._runtime._task(session, task_id, lock=False)
            row = session.scalar(
                select(ExecutionCheckpointRow).where(
                    ExecutionCheckpointRow.task_id == task_id,
                    ExecutionCheckpointRow.action_node_id == action_node_id,
                    ExecutionCheckpointRow.proposal_id == proposal_id,
                )
            )
            return _to_model(row) if row is not None else None

        return await self._runtime._run(work)

    async def list_unfinished(
        self,
        task_id: UUID,
        *,
        stages: Sequence[ExecutionStage] | None = None,
        limit: int = 50,
    ) -> list[ExecutionCheckpoint]:
        if limit <= 0 or limit > 200:
            raise ValueError("limit must be between 1 and 200")
        target_stages = (
            tuple(stages) if stages is not None else tuple(RECOVERABLE_STAGES)
        )

        def work(session: Session) -> list[ExecutionCheckpoint]:
            self._runtime._task(session, task_id, lock=False)
            rows = session.scalars(
                select(ExecutionCheckpointRow)
                .where(
                    ExecutionCheckpointRow.task_id == task_id,
                    ExecutionCheckpointRow.stage.in_(target_stages),
                )
                .order_by(
                    ExecutionCheckpointRow.updated_at.asc(),
                    ExecutionCheckpointRow.checkpoint_id.asc(),
                )
                .limit(limit)
            ).all()
            return [_to_model(row) for row in rows]

        return await self._runtime._run(work)

    async def acquire_lease(
        self,
        task_id: UUID,
        checkpoint_id: UUID,
        *,
        worker_id: str,
        lease_seconds: int = 30,
    ) -> CheckpointLease:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be an integer between 1 and 3600")

        def work(session: Session) -> CheckpointLease:
            row = self._lock_row(session, task_id, checkpoint_id)
            now = self._runtime.clock.utc_now()
            taken_over_from: str | None = None
            if (
                row.lease_owner is not None
                and row.lease_expires_at is not None
                and row.lease_expires_at > now
            ):
                raise CheckpointLeaseConflict(
                    "CHECKPOINT_LEASE_HELD",
                    f"Checkpoint lease already held by {row.lease_owner}",
                )
            if row.lease_owner is not None:
                taken_over_from = row.lease_owner

            token = uuid4()
            generation = row.lease_generation + 1
            expires_at = now + timedelta(seconds=lease_seconds)
            row.lease_owner = worker_id
            row.lease_token = token
            row.lease_generation = generation
            row.lease_expires_at = expires_at
            row.updated_at = now
            session.flush()

            kind = (
                CHECKPOINT_LEASE_TAKEN_OVER_EVENT
                if taken_over_from is not None
                else CHECKPOINT_LEASE_ACQUIRED_EVENT
            )
            self._runtime._append_claim_event(
                session,
                task_id,
                row.action_node_id,
                row.investigation_execution_id,
                kind,
                uuid4(),
                now,
                {
                    "checkpoint_id": str(checkpoint_id),
                    "worker_id": worker_id,
                    "previous_worker_id": taken_over_from,
                    "lease_generation": generation,
                    "lease_token": str(token),
                    "lease_expires_at": expires_at.isoformat(),
                },
            )
            return CheckpointLease(
                checkpoint_id=checkpoint_id,
                task_id=task_id,
                worker_id=worker_id,
                lease_token=token,
                lease_generation=generation,
                lease_expires_at=expires_at,
            )

        return await self._runtime._run(work)

    async def renew_lease(
        self, lease: CheckpointLease, *, lease_seconds: int = 30
    ) -> CheckpointLease:
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be an integer between 1 and 3600")

        def work(session: Session) -> CheckpointLease:
            row = self._lock_row(session, lease.task_id, lease.checkpoint_id)
            now = self._runtime.clock.utc_now()
            self._check_lease(row, lease, now, require_lease=True)
            expires_at = now + timedelta(seconds=lease_seconds)
            row.lease_expires_at = expires_at
            row.updated_at = now
            session.flush()
            return lease.model_copy(update={"lease_expires_at": expires_at})

        return await self._runtime._run(work)

    async def release_lease(self, lease: CheckpointLease) -> None:
        def work(session: Session) -> None:
            row = self._lock_row(session, lease.task_id, lease.checkpoint_id)
            now = self._runtime.clock.utc_now()
            self._check_lease(row, lease, now, require_lease=True)
            row.lease_owner = None
            row.lease_token = None
            row.lease_expires_at = None
            row.updated_at = now
            session.flush()
            self._runtime._append_claim_event(
                session,
                lease.task_id,
                row.action_node_id,
                row.investigation_execution_id,
                CHECKPOINT_LEASE_RELEASED_EVENT,
                uuid4(),
                now,
                {
                    "checkpoint_id": str(lease.checkpoint_id),
                    "worker_id": lease.worker_id,
                    "lease_generation": lease.lease_generation,
                },
            )

        await self._runtime._run(work)

    def advance_in_session(
        self,
        session: Session,
        *,
        task_id: UUID,
        checkpoint_id: UUID,
        expected_version: int,
        to_stage: ExecutionStage,
        execution_position: str,
        transition_id: UUID | None = None,
        lease: CheckpointLease | None = None,
        require_lease: bool = False,
        expected_operation_fingerprint: str | None = None,
        check_ledger_revision: bool = True,
        proposal_id: UUID | None = None,
        proposal_version: str | None = None,
        grant_id: UUID | None = None,
        permit_id: UUID | None = None,
        execution_id: UUID | None = None,
        attempt_id: UUID | None = None,
        capture_artifact_id: UUID | None = None,
        capture_digest: str | None = None,
        receipt_id: UUID | None = None,
        verification_id: UUID | None = None,
        evidence_refs: Sequence[UUID] | None = None,
        increment_retry: bool = False,
        reason: str | None = None,
    ) -> ExecutionCheckpoint:
        """Advance a checkpoint inside a caller-owned PostgreSQL transaction."""
        if not execution_position or not execution_position.strip():
            raise ValueError("execution_position must be non-empty")
        normalized_refs = (
            _normalize_evidence_refs(evidence_refs)
            if evidence_refs is not None
            else None
        )
        row = self._lock_row(session, task_id, checkpoint_id)
        now = self._runtime.clock.utc_now()
        self._check_lease(row, lease, now, require_lease=require_lease)

        # Idempotent retry of the exact same transition_id.
        if transition_id is not None and row.last_transition_id == transition_id:
            if (
                row.stage == to_stage
                and row.execution_position == execution_position
                and expected_version in (row.version - 1, row.version)
            ):
                return _to_model(row)
            raise CheckpointConflict("CHECKPOINT_TRANSITION_ID_CONFLICT")

        if row.version != expected_version:
            raise CheckpointVersionConflict(
                "CHECKPOINT_VERSION_CONFLICT",
                f"Expected version {expected_version}, found {row.version}",
            )

        if (
            expected_operation_fingerprint is not None
            and row.operation_fingerprint != expected_operation_fingerprint
        ):
            raise CheckpointDriftError("OPERATION_FINGERPRINT_CHANGED")

        if check_ledger_revision:
            ledger = LedgerRepository(session).get(row.action_node_id)
            if ledger.revision != row.ledger_revision:
                raise CheckpointDriftError("LEDGER_REVISION_CHANGED")

        current_stage: ExecutionStage = row.stage  # type: ignore[assignment]
        allowed = ALLOWED_TRANSITIONS[current_stage]
        policy_step = False
        if (
            current_stage == "PREPARED"
            and to_stage == "GRANTED"
            and grant_id is not None
        ):
            state_row = session.get(PermissionStateRow, task_id)
            state = (
                PermissionState.model_validate_json(json.dumps(state_row.state))
                if state_row
                else None
            )
            grant = state.grants.get(grant_id) if state else None
            audit = (
                session.get(PermissionEventRow, grant.decision_ref) if grant else None
            )
            policy_step = bool(
                grant
                and grant.status == "ACTIVE"
                and grant.authorization_basis == "AUTONOMOUS_POLICY"
                and grant.repair_proposal is not None
                and grant.repair_proposal.proposal_id == row.proposal_id
                and grant.repair_proposal.version == row.proposal_version
                and grant.capture_artifact_id == row.capture_artifact_id
                and grant.capture_digest == row.capture_digest
                and grant.fingerprint == row.operation_fingerprint
                and audit
                and audit.task_id == task_id
                and audit.kind == "RUNTIME_AUTHORITY_DECIDED"
                and audit.data.get("authorization_basis") == "AUTONOMOUS_POLICY"
                and audit.data.get("outcome") == "APPROVED"
                and audit.data.get("fingerprint") == row.operation_fingerprint
                and audit.data.get("capture_digest") == row.capture_digest
                and audit.data.get("grant_id") == str(grant_id)
            )
        if to_stage not in allowed and not policy_step:
            raise CheckpointTransitionError(
                "CHECKPOINT_INVALID_TRANSITION",
                f"Cannot transition checkpoint from {current_stage} to {to_stage}",
            )

        # Correlation IDs are monotonic once bound; never allow silent rebinding.
        for field_name, incoming in (
            ("proposal_id", proposal_id),
            ("proposal_version", proposal_version),
            ("grant_id", grant_id),
            ("permit_id", permit_id),
            ("execution_id", execution_id),
            ("capture_artifact_id", capture_artifact_id),
            ("capture_digest", capture_digest),
        ):
            if incoming is None:
                continue
            existing_val = getattr(row, field_name)
            if existing_val is not None and existing_val != incoming:
                raise CheckpointConflict(f"CHECKPOINT_{field_name.upper()}_IMMUTABLE")
            setattr(row, field_name, incoming)

        if attempt_id is not None:
            row.attempt_id = attempt_id
        if receipt_id is not None:
            if row.receipt_id is not None and row.receipt_id != receipt_id:
                raise CheckpointConflict("CHECKPOINT_RECEIPT_ID_IMMUTABLE")
            row.receipt_id = receipt_id
        if verification_id is not None:
            if (
                row.verification_id is not None
                and row.verification_id != verification_id
            ):
                raise CheckpointConflict("CHECKPOINT_VERIFICATION_ID_IMMUTABLE")
            row.verification_id = verification_id
        if normalized_refs is not None:
            action = session.get(ActionRow, row.action_node_id)
            assert action is not None
            if normalized_refs:
                self._runtime._refs(
                    session, action, [UUID(ref) for ref in normalized_refs]
                )
            row.evidence_refs = normalized_refs
        if increment_retry:
            row.retry_count += 1

        previous_stage = row.stage
        row.stage = to_stage
        row.execution_position = execution_position
        row.version += 1
        row.last_transition_id = transition_id
        row.last_reason = reason
        row.updated_at = now
        session.flush()

        event_id = (
            uuid5(checkpoint_id, f"transition:{transition_id}")
            if transition_id is not None
            else uuid4()
        )
        self._runtime._append_claim_event(
            session,
            task_id,
            row.action_node_id,
            row.investigation_execution_id,
            CHECKPOINT_ADVANCED_EVENT,
            event_id,
            now,
            {
                "checkpoint_id": str(checkpoint_id),
                "from_stage": previous_stage,
                "to_stage": to_stage,
                "execution_position": execution_position,
                "version": row.version,
                "transition_id": str(transition_id) if transition_id else None,
                "reason": reason,
                "worker_id": lease.worker_id if lease else None,
                "lease_generation": lease.lease_generation if lease else None,
                "receipt_id": str(row.receipt_id) if row.receipt_id else None,
                "verification_id": str(row.verification_id)
                if row.verification_id
                else None,
                "retry_count": row.retry_count,
            },
        )
        return _to_model(row)

    async def advance(
        self,
        *,
        task_id: UUID,
        checkpoint_id: UUID,
        expected_version: int,
        to_stage: ExecutionStage,
        execution_position: str,
        transition_id: UUID | None = None,
        lease: CheckpointLease | None = None,
        require_lease: bool = False,
        expected_operation_fingerprint: str | None = None,
        check_ledger_revision: bool = True,
        proposal_id: UUID | None = None,
        proposal_version: str | None = None,
        grant_id: UUID | None = None,
        permit_id: UUID | None = None,
        execution_id: UUID | None = None,
        attempt_id: UUID | None = None,
        capture_artifact_id: UUID | None = None,
        capture_digest: str | None = None,
        receipt_id: UUID | None = None,
        verification_id: UUID | None = None,
        evidence_refs: Sequence[UUID] | None = None,
        increment_retry: bool = False,
        reason: str | None = None,
    ) -> ExecutionCheckpoint:
        """Atomically advance a checkpoint with OCC, fencing, idempotency, and drift checks."""
        return await self._runtime._run(
            lambda session: self.advance_in_session(
                session,
                task_id=task_id,
                checkpoint_id=checkpoint_id,
                expected_version=expected_version,
                to_stage=to_stage,
                execution_position=execution_position,
                transition_id=transition_id,
                lease=lease,
                require_lease=require_lease,
                expected_operation_fingerprint=expected_operation_fingerprint,
                check_ledger_revision=check_ledger_revision,
                proposal_id=proposal_id,
                proposal_version=proposal_version,
                grant_id=grant_id,
                permit_id=permit_id,
                execution_id=execution_id,
                attempt_id=attempt_id,
                capture_artifact_id=capture_artifact_id,
                capture_digest=capture_digest,
                receipt_id=receipt_id,
                verification_id=verification_id,
                evidence_refs=evidence_refs,
                increment_retry=increment_retry,
                reason=reason,
            )
        )
