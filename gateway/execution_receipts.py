"""Immutable Execution Receipt persistence for Repair execution facts.

An ExecutionReceipt records *execution facts* (who ran what, under which
Proposal/Grant/Permit, what the external authority reported, whether partial
execution, retry, recovery, or unknown outcome occurred). It explicitly does
NOT prove recovery verification — independent verification produces a separate
VerificationReceipt.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid5

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    model_validator,
)
from sqlalchemy import select
from sqlalchemy.orm import Session

from runtime.authority import Principal, ResourceIdentity
from runtime.checkpoints import ExecutionStage
from runtime.models import PermissionEventRow
from runtime.read_receipt import Digest, source_digest
from runtime.service import PostgresRuntime

EXECUTION_RECEIPT_EVENT = "EXECUTION_RECEIPT_RECORDED"

ExecutionOutcomeStatus = Literal[
    "SUCCEEDED",
    "FAILED",
    "PARTIAL",
    "TIMEOUT",
    "UNKNOWN_OUTCOME",
    "REJECTED",
]

ExternalAuthorityStatus = Literal[
    "COMMITTED",
    "FAILED",
    "PARTIAL",
    "NOT_FOUND",
    "UNKNOWN",
    "TIMEOUT",
    "STATE_MISMATCH",
]


class ReceiptError(RuntimeError):
    def __init__(self, code: str, message: str | None = None) -> None:
        super().__init__(message or code)
        self.code = code


class ReceiptConflictError(ReceiptError):
    """Raised when a duplicate receipt attempts to overwrite immutable execution facts."""


class ReceiptNotFoundError(ReceiptError):
    pass


class ExternalAuthorityResult(BaseModel):
    """Authoritative result returned or inspected from Sandbox / external system."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    system_name: str = Field(min_length=1)
    external_operation_id: str | None = None
    authority_status: ExternalAuthorityStatus
    observed_state: dict[str, JsonValue] = Field(default_factory=dict)
    raw_response: dict[str, JsonValue] = Field(default_factory=dict)
    authoritative_digest: Digest
    recorded_at: AwareDatetime
    simulated: bool = True

    @classmethod
    def build(
        cls,
        *,
        system_name: str,
        authority_status: ExternalAuthorityStatus,
        recorded_at: datetime,
        external_operation_id: str | None = None,
        observed_state: dict[str, JsonValue] | None = None,
        raw_response: dict[str, JsonValue] | None = None,
        simulated: bool = True,
    ) -> ExternalAuthorityResult:
        state_payload = dict(observed_state or {})
        response_payload = dict(raw_response or {})
        digest = source_digest(
            {
                "system_name": system_name,
                "external_operation_id": external_operation_id,
                "authority_status": authority_status,
                "observed_state": state_payload,
                "raw_response": response_payload,
                "simulated": simulated,
            }
        )
        return cls(
            system_name=system_name,
            external_operation_id=external_operation_id,
            authority_status=authority_status,
            observed_state=state_payload,
            raw_response=response_payload,
            authoritative_digest=digest,
            recorded_at=recorded_at,
            simulated=simulated,
        )


class ExecutionReceipt(BaseModel):
    """Immutable record of Repair execution facts (distinct from VerificationReceipt)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    receipt_kind: Literal["EXECUTION_RECEIPT"] = "EXECUTION_RECEIPT"
    proves_repair_verified: Literal[False] = False
    receipt_id: UUID
    checkpoint_id: UUID
    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    executor: Principal
    proposal_id: UUID
    proposal_version: str
    grant_id: UUID
    permit_id: UUID
    execution_id: UUID
    attempt_id: UUID
    action_id: str
    operation: str
    target: ResourceIdentity
    operation_fingerprint: Digest
    ledger_revision: int = Field(ge=0)
    capture_artifact_id: UUID
    capture_digest: Digest
    started_stage: ExecutionStage
    ended_stage: ExecutionStage
    started_at: AwareDatetime
    completed_at: AwareDatetime
    outcome_status: ExecutionOutcomeStatus
    external_authority: ExternalAuthorityResult
    partial_execution: bool
    retried: bool
    retry_count: int = Field(ge=0)
    recovered: bool
    recovery_reason: str | None = None
    unknown_outcome: bool
    simulated: bool = True
    receipt_digest: Digest

    @model_validator(mode="after")
    def _validate_invariants(self) -> ExecutionReceipt:
        if not self.executor.can_execute or self.executor.role != "SYSTEM_SERVICE":
            raise ValueError(
                "ExecutionReceipt must be bound to a SYSTEM_SERVICE executor principal"
            )
        if self.completed_at < self.started_at:
            raise ValueError("completed_at must not precede started_at")
        if self.retried and self.retry_count < 1:
            raise ValueError("retried=True requires retry_count >= 1")
        if not self.retried and self.retry_count != 0:
            raise ValueError("retried=False requires retry_count == 0")
        if self.outcome_status == "PARTIAL" and not self.partial_execution:
            raise ValueError("PARTIAL outcome requires partial_execution=True")
        if self.outcome_status == "UNKNOWN_OUTCOME" and not self.unknown_outcome:
            raise ValueError("UNKNOWN_OUTCOME requires unknown_outcome=True")
        return self

    def content_digest(self) -> str:
        return source_digest(
            self.model_dump(mode="json", exclude={"receipt_digest"})
        )

    def digest_valid(self) -> bool:
        return self.receipt_digest == self.content_digest()

    @classmethod
    def deterministic_id(cls, execution_id: UUID, attempt_id: UUID) -> UUID:
        return uuid5(execution_id, f"{EXECUTION_RECEIPT_EVENT}:{attempt_id}")

    @classmethod
    def build(
        cls,
        *,
        checkpoint_id: UUID,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        investigation_execution_id: UUID,
        executor: Principal,
        proposal_id: UUID,
        proposal_version: str,
        grant_id: UUID,
        permit_id: UUID,
        execution_id: UUID,
        attempt_id: UUID,
        action_id: str,
        operation: str,
        target: ResourceIdentity,
        operation_fingerprint: str,
        ledger_revision: int,
        capture_artifact_id: UUID,
        capture_digest: str,
        started_stage: ExecutionStage,
        ended_stage: ExecutionStage,
        started_at: datetime,
        completed_at: datetime,
        outcome_status: ExecutionOutcomeStatus,
        external_authority: ExternalAuthorityResult,
        partial_execution: bool = False,
        retried: bool = False,
        retry_count: int = 0,
        recovered: bool = False,
        recovery_reason: str | None = None,
        unknown_outcome: bool = False,
        simulated: bool = True,
        receipt_id: UUID | None = None,
    ) -> ExecutionReceipt:
        resolved_id = receipt_id or cls.deterministic_id(execution_id, attempt_id)
        provisional = cls(
            receipt_id=resolved_id,
            checkpoint_id=checkpoint_id,
            task_id=task_id,
            plan_version_id=plan_version_id,
            action_node_id=action_node_id,
            investigation_execution_id=investigation_execution_id,
            executor=executor,
            proposal_id=proposal_id,
            proposal_version=proposal_version,
            grant_id=grant_id,
            permit_id=permit_id,
            execution_id=execution_id,
            attempt_id=attempt_id,
            action_id=action_id,
            operation=operation,
            target=target,
            operation_fingerprint=operation_fingerprint,
            ledger_revision=ledger_revision,
            capture_artifact_id=capture_artifact_id,
            capture_digest=capture_digest,
            started_stage=started_stage,
            ended_stage=ended_stage,
            started_at=started_at,
            completed_at=completed_at,
            outcome_status=outcome_status,
            external_authority=external_authority,
            partial_execution=partial_execution,
            retried=retried,
            retry_count=retry_count,
            recovered=recovered,
            recovery_reason=recovery_reason,
            unknown_outcome=unknown_outcome,
            simulated=simulated,
            receipt_digest="0" * 64,
        )
        return provisional.model_copy(
            update={"receipt_digest": provisional.content_digest()}
        )


@dataclass(frozen=True)
class RecordedReceipt:
    receipt: ExecutionReceipt
    replayed: bool


def validate_execution_receipt_binding(
    receipt: ExecutionReceipt,
    *,
    task_id: UUID,
    plan_version_id: UUID,
    action_node_id: UUID,
    investigation_execution_id: UUID,
    checkpoint_id: UUID,
    proposal_id: UUID,
    proposal_version: str | None,
    grant_id: UUID,
    permit_id: UUID,
    execution_id: UUID,
    operation_fingerprint: str,
    capture_artifact_id: UUID,
    capture_digest: str,
    ledger_revision: int,
    executor: Principal,
    expected_attempt_id: UUID | None = None,
) -> None:
    """Verify full Digest and every cross-entity binding field; fail-closed on any mismatch."""
    if not receipt.digest_valid():
        raise ReceiptConflictError("EXECUTION_RECEIPT_DIGEST_INVALID")
    if expected_attempt_id is not None and receipt.attempt_id != expected_attempt_id:
        raise ReceiptConflictError(
            "EXECUTION_RECEIPT_ATTEMPT_MISMATCH",
            "ExecutionReceipt attempt_id does not match current Checkpoint attempt_id",
        )
    if (
        receipt.receipt_kind != "EXECUTION_RECEIPT"
        or receipt.task_id != task_id
        or receipt.plan_version_id != plan_version_id
        or receipt.action_node_id != action_node_id
        or receipt.investigation_execution_id != investigation_execution_id
        or receipt.checkpoint_id != checkpoint_id
        or receipt.proposal_id != proposal_id
        or (
            proposal_version is not None
            and receipt.proposal_version != proposal_version
        )
        or receipt.grant_id != grant_id
        or receipt.permit_id != permit_id
        or receipt.execution_id != execution_id
        or receipt.operation_fingerprint != operation_fingerprint
        or receipt.capture_artifact_id != capture_artifact_id
        or receipt.capture_digest != capture_digest
        or receipt.ledger_revision != ledger_revision
        or receipt.executor != executor
    ):
        raise ReceiptConflictError(
            "EXECUTION_RECEIPT_BINDING_MISMATCH",
            "Persisted ExecutionReceipt binding does not match Task/Checkpoint/Execution/Proposal/Permit",
        )


class ExecutionReceiptStore:
    """Append-only PostgreSQL persistence for immutable ExecutionReceipts."""

    def __init__(self, runtime: PostgresRuntime) -> None:
        self._runtime = runtime

    @staticmethod
    def _decode(row: PermissionEventRow) -> ExecutionReceipt:
        raw = row.data.get("receipt")
        receipt = ExecutionReceipt.model_validate_json(json.dumps(raw))
        if not receipt.digest_valid() or receipt.receipt_id != row.event_id:
            raise ReceiptConflictError("EXECUTION_RECEIPT_DIGEST_INVALID")
        return receipt

    def record_in_session(
        self, session: Session, receipt: ExecutionReceipt
    ) -> RecordedReceipt:
        """Persist an ExecutionReceipt inside a caller-owned PostgreSQL transaction."""
        if not receipt.digest_valid():
            raise ReceiptConflictError("EXECUTION_RECEIPT_DIGEST_INVALID")
        self._runtime._task(session, receipt.task_id, lock=True)
        self._runtime._action(
            session, receipt.action_node_id, receipt.task_id, lock=False
        )
        existing_row = session.get(PermissionEventRow, receipt.receipt_id)
        if existing_row is not None:
            if (
                existing_row.task_id != receipt.task_id
                or existing_row.kind != EXECUTION_RECEIPT_EVENT
            ):
                raise ReceiptConflictError("EXECUTION_RECEIPT_ID_COLLISION")
            existing = self._decode(existing_row)
            if existing.receipt_digest != receipt.receipt_digest:
                raise ReceiptConflictError(
                    "EXECUTION_RECEIPT_IMMUTABLE",
                    "Duplicate receipt cannot overwrite original execution facts",
                )
            return RecordedReceipt(receipt=existing, replayed=True)

        # Guard against a different receipt_id trying to overwrite the same attempt.
        prior_same_attempt = session.scalar(
            select(PermissionEventRow).where(
                PermissionEventRow.task_id == receipt.task_id,
                PermissionEventRow.kind == EXECUTION_RECEIPT_EVENT,
                PermissionEventRow.data["receipt"]["execution_id"].astext
                == str(receipt.execution_id),
                PermissionEventRow.data["receipt"]["attempt_id"].astext
                == str(receipt.attempt_id),
            )
        )
        if prior_same_attempt is not None:
            existing = self._decode(prior_same_attempt)
            if existing.receipt_digest == receipt.receipt_digest:
                return RecordedReceipt(receipt=existing, replayed=True)
            raise ReceiptConflictError(
                "EXECUTION_RECEIPT_ATTEMPT_IMMUTABLE",
                "Cannot record conflicting receipt for an already-recorded attempt",
            )

        now = self._runtime.clock.utc_now()
        self._runtime._append_claim_event(
            session,
            receipt.task_id,
            receipt.action_node_id,
            receipt.investigation_execution_id,
            EXECUTION_RECEIPT_EVENT,
            receipt.receipt_id,
            now,
            {
                "receipt_kind": receipt.receipt_kind,
                "checkpoint_id": str(receipt.checkpoint_id),
                "execution_id": str(receipt.execution_id),
                "attempt_id": str(receipt.attempt_id),
                "executor": receipt.executor.model_dump(mode="json"),
                "receipt": receipt.model_dump(mode="json"),
            },
        )
        session.flush()
        return RecordedReceipt(receipt=receipt, replayed=False)

    async def record(self, receipt: ExecutionReceipt) -> RecordedReceipt:
        """Persist an ExecutionReceipt append-only; reject conflicting duplicates."""
        return await self._runtime._run(
            lambda session: self.record_in_session(session, receipt)
        )

    async def get(self, task_id: UUID, receipt_id: UUID) -> ExecutionReceipt:
        def work(session: Session) -> ExecutionReceipt:
            self._runtime._task(session, task_id, lock=False)
            row = session.get(PermissionEventRow, receipt_id)
            if (
                row is None
                or row.task_id != task_id
                or row.kind != EXECUTION_RECEIPT_EVENT
            ):
                raise ReceiptNotFoundError("EXECUTION_RECEIPT_NOT_FOUND")
            return self._decode(row)

        return await self._runtime._run(work)

    async def find_for_attempt(
        self, task_id: UUID, execution_id: UUID, attempt_id: UUID
    ) -> ExecutionReceipt | None:
        """Look up an already-persisted ExecutionReceipt by (task_id, execution_id, attempt_id)."""

        def work(session: Session) -> ExecutionReceipt | None:
            self._runtime._task(session, task_id, lock=False)
            rows = session.scalars(
                select(PermissionEventRow)
                .where(
                    PermissionEventRow.task_id == task_id,
                    PermissionEventRow.kind == EXECUTION_RECEIPT_EVENT,
                    PermissionEventRow.data["receipt"]["execution_id"].astext
                    == str(execution_id),
                    PermissionEventRow.data["receipt"]["attempt_id"].astext
                    == str(attempt_id),
                )
                .order_by(PermissionEventRow.sequence.asc())
            ).all()
            if not rows:
                return None
            if len(rows) > 1:
                raise ReceiptConflictError("EXECUTION_RECEIPT_MULTIPLE_FOR_ATTEMPT")
            return self._decode(rows[0])

        return await self._runtime._run(work)

    async def list_for_execution(
        self, task_id: UUID, execution_id: UUID
    ) -> list[ExecutionReceipt]:
        def work(session: Session) -> list[ExecutionReceipt]:
            self._runtime._task(session, task_id, lock=False)
            rows = session.scalars(
                select(PermissionEventRow)
                .where(
                    PermissionEventRow.task_id == task_id,
                    PermissionEventRow.kind == EXECUTION_RECEIPT_EVENT,
                    PermissionEventRow.data["execution_id"].astext == str(execution_id),
                )
                .order_by(PermissionEventRow.sequence.asc())
            ).all()
            return [self._decode(row) for row in rows]

        return await self._runtime._run(work)
