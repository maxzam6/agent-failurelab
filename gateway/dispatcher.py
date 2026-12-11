"""Host-only dispatch of Gateway intents in an isolated PostgreSQL Sandbox."""

import re
from datetime import timedelta
from typing import Literal
from uuid import UUID, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError
from sqlalchemy import Engine, select, text
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from sqlalchemy.orm import Session

from agent.repair_authorization import AuthorizationBlocked
from gateway.authorized_writes import (
    AuthorizedWriteGateway,
    ExecutionHandoff,
    GatewayWriteRequest,
    _handoff_id,
)
from runtime.authority import Principal, ResourceIdentity
from runtime.models import PermissionEventRow
from runtime.permission_models import ProposalBinding, Result
from runtime.permissions import _Transaction
from runtime.read_receipt import Digest, source_digest
from sandbox.authority import ROLLBACK
from sandbox.models import sandbox_fixture
from sandbox.operation_storage import (
    OperationRejected,
    _clock,
    _finish_reserved,
    _operation,
    _reserve_operation,
)
from sandbox.operations import OperationRequest
from sandbox.scenario import CONSUMER

CLAIM_EVENT = "SANDBOX_DISPATCH_CLAIMED"
RESULT_EVENT = "SANDBOX_EXECUTION_RESULT"
CANCEL_EVENT = "SANDBOX_DISPATCH_CANCELLED"
RETRY_CLAIM_EVENT = "SANDBOX_SAFE_RETRY_CLAIMED"
RECONCILE_EVENT = "SANDBOX_EXECUTION_RECONCILED"
STATE_EVENTS = (
    CLAIM_EVENT,
    RESULT_EVENT,
    CANCEL_EVENT,
    RETRY_CLAIM_EVENT,
    RECONCILE_EVENT,
)
DISPATCH_LEASE = timedelta(seconds=5)
NO_EFFECT = "AUTHORITATIVE_NO_EFFECT"
DispatchStatus = Literal[
    "PENDING_DISPATCH", "DISPATCHING", "SUCCEEDED", "FAILED", "UNKNOWN", "CANCELLED"
]


class ReceiptReference(BaseModel):
    operation_id: UUID
    digest: Digest


class DispatchRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    execution_id: UUID
    handoff_id: UUID
    task_id: UUID
    permit_id: UUID
    grant_id: UUID
    proposal: ProposalBinding
    action_id: str
    target: ResourceIdentity
    normalized_request_digest: Digest
    status: DispatchStatus = "PENDING_DISPATCH"
    started_at: AwareDatetime | None = None
    lease_expires_at: AwareDatetime | None = None
    completed_at: AwareDatetime | None = None
    attempt_id: UUID | None = None
    operation_id: UUID | None = None
    receipt: ReceiptReference | None = None
    error: str | None = None
    retry_blocked: bool = False


class DispatchResult(Result):
    execution: DispatchRecord | None = None


def _pending(handoff: ExecutionHandoff) -> DispatchRecord:
    return DispatchRecord(
        execution_id=handoff.execution_id,
        handoff_id=handoff.handoff_id,
        task_id=handoff.task_id,
        permit_id=handoff.permit_id,
        grant_id=handoff.grant_id,
        proposal=handoff.proposal,
        action_id=handoff.action_id,
        target=handoff.operation.target,
        normalized_request_digest=handoff.normalized_request_digest,
    )


def _journal_id(execution_id: UUID, kind: str) -> UUID:
    return uuid5(execution_id, kind + "-v1")


def _isolated(bind: object) -> bool:
    if not isinstance(bind, Engine):
        return False
    url = bind.url
    return (
        url.drivername == "postgresql+psycopg"
        and url.host == "127.0.0.1"
        and re.fullmatch(r"af_test_[0-9a-f]{32}", url.database or "") is not None
        and not url.query
    )


class SandboxDispatcher:
    """Serve an explicitly configured executor. No tool, HTTP, or remote writer."""

    def __init__(self, gateway: AuthorizedWriteGateway, *, executor: Principal) -> None:
        self._gateway = gateway
        self._authorization = gateway._authorization
        self._authorization._execution_actor(executor)
        self._executor = executor
        self._permission = self._authorization._permission
        if not _isolated(self._permission._runtime.sessions.kw.get("bind")):
            raise ValueError("Dispatch requires a dedicated loopback Sandbox test DB")

    def _handoff(
        self, session: Session, task_id: UUID, execution_id: UUID
    ) -> ExecutionHandoff | None:
        return self._gateway._read_event(
            session.get(PermissionEventRow, _handoff_id(execution_id)), task_id
        )

    @staticmethod
    def _latest_state_event(
        session: Session, handoff: ExecutionHandoff
    ) -> PermissionEventRow | None:
        return session.scalar(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == handoff.task_id,
                PermissionEventRow.kind.in_(STATE_EVENTS),
                PermissionEventRow.data["execution"]["execution_id"].astext
                == str(handoff.execution_id),
            )
            .order_by(PermissionEventRow.sequence.desc())
            .limit(1)
        )

    def _state(self, session: Session, handoff: ExecutionHandoff) -> DispatchRecord:
        row = self._latest_state_event(session, handoff)
        pending = _pending(handoff)
        if row is None:
            return pending
        actors = (
            self._authorization._operators
            if row.kind == CANCEL_EVENT
            else (self._executor,)
        )
        if all(
            row.data.get("actor") != principal.model_dump(mode="json")
            for principal in actors
        ):
            raise ValueError("Invalid execution journal binding")
        record = DispatchRecord.model_validate(row.data.get("execution"))
        if row.kind in {
            CLAIM_EVENT,
            RESULT_EVENT,
            CANCEL_EVENT,
        } and row.event_id != _journal_id(handoff.execution_id, row.kind):
            raise ValueError("Invalid execution journal identity")
        state_fields = {
            "status",
            "started_at",
            "lease_expires_at",
            "completed_at",
            "attempt_id",
            "operation_id",
            "receipt",
            "error",
            "retry_blocked",
        }
        if record.model_dump(exclude=state_fields) != pending.model_dump(
            exclude=state_fields
        ):
            raise ValueError("Invalid execution journal scope")
        return record

    @staticmethod
    def _claim_expires(record: DispatchRecord):
        # Stage 6A claims predate the persisted deadline.
        if record.lease_expires_at is not None:
            return record.lease_expires_at
        return (
            record.started_at + DISPATCH_LEASE
            if record.started_at is not None
            else None
        )

    @staticmethod
    def _record(tx: _Transaction, kind: str, record: DispatchRecord) -> None:
        tx.emit(
            kind,
            event_id=_journal_id(record.execution_id, kind),
            execution=record.model_dump(mode="json"),
        )

    @staticmethod
    def _result(
        record: DispatchRecord | None,
        reason: str,
        *,
        tx: _Transaction | None = None,
        accepted: bool = False,
        replayed: bool = False,
    ) -> DispatchResult:
        return DispatchResult(
            outcome="APPROVED" if accepted else "REJECTED",
            reason=reason,
            boundary_version=tx.state.boundary_version if tx else 0,
            clock_sample_id=tx.clock_sample.id if tx else None,
            grant_id=record.grant_id if record else None,
            execution=record,
            replayed=replayed,
        )

    async def query(self, task_id: UUID, execution_id: UUID) -> DispatchRecord | None:
        runtime = self._permission._runtime

        def work(session: Session) -> DispatchRecord | None:
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            runtime._task(session, task_id)
            handoff = self._handoff(session, task_id, execution_id)
            return self._state(session, handoff) if handoff else None

        return await runtime._run(work)

    def _claim(self, tx: _Transaction, execution_id: UUID) -> DispatchResult:
        handoff = self._handoff(tx.session, tx.task, execution_id)
        if handoff is None:
            return self._result(None, "GATEWAY_HANDOFF_REQUIRED", tx=tx)
        record = self._state(tx.session, handoff)
        if record.status != "PENDING_DISPATCH":
            return self._result(
                record,
                record.error or record.status,
                tx=tx,
                accepted=record.status == "SUCCEEDED",
                replayed=True,
            )
        claimed = record.model_copy(
            update={
                "status": "DISPATCHING",
                "started_at": tx.now,
                "lease_expires_at": tx.now + DISPATCH_LEASE,
                "attempt_id": _journal_id(execution_id, "sandbox-attempt"),
            }
        )
        self._record(tx, CLAIM_EVENT, claimed)
        return self._result(claimed, "DISPATCH_CLAIMED", tx=tx, accepted=True)

    def _verify(self, tx: _Transaction, intent: ExecutionHandoff) -> None:
        """Rebuild the authority from the consumed Permit and the original audit trail."""
        permit = tx.state.execution_permits.get(intent.permit_id)
        if (
            permit is None
            or permit.status != "CONSUMED"
            or permit.task_id != tx.task
            or permit.execution_id != intent.execution_id
            or permit.grant_id != intent.grant_id
            or permit.binding != intent.proposal
        ):
            raise AuthorizationBlocked("CONSUMED_PERMIT_MISMATCH")
        if (
            permit.action_id != intent.action_id
            or permit.operation.operation != intent.operation.operation
        ):
            raise AuthorizationBlocked("ACTION_MISMATCH")
        if permit.operation.target != intent.operation.target:
            raise AuthorizationBlocked("TARGET_RESOURCE_MISMATCH")
        expected = GatewayWriteRequest(
            permit_id=permit.permit_id,
            execution_id=permit.execution_id,
            action_id=permit.action_id,
            operation=permit.operation,
            effect_contract=permit.effect_contract,
        )
        actual = expected.model_copy(
            update={
                "operation": intent.operation,
                "effect_contract": intent.effect_contract,
            }
        )
        if any(
            source_digest(value.model_dump(mode="json"))
            != intent.normalized_request_digest
            for value in (expected, actual)
        ):
            raise AuthorizationBlocked("NORMALIZED_REQUEST_MISMATCH")
        consumed = tx.session.get(
            PermissionEventRow, uuid5(permit.permit_id, "consumption-v1")
        )
        if (
            consumed is None
            or consumed.task_id != tx.task
            or consumed.kind != "EXECUTION_PERMIT_CONSUMED"
            or consumed.occurred_at != intent.received_at
            or consumed.data.get("actor") != self._executor.model_dump(mode="json")
            or consumed.data.get("permit_id") != str(permit.permit_id)
            or consumed.data.get("execution_id") != str(intent.execution_id)
            or consumed.data.get("grant_id") != str(intent.grant_id)
        ):
            raise AuthorizationBlocked("PERMIT_CONSUMPTION_UNVERIFIED")
        grant = tx.state.grants.get(intent.grant_id)
        if (
            not grant
            or grant.task_id != tx.task
            or grant.status != "EXHAUSTED"
            or grant.used != 1
        ):
            raise AuthorizationBlocked("CONSUMED_GRANT_UNAVAILABLE")
        binding = intent.operation_binding
        if (
            binding.operation_id != intent.execution_id
            or binding.idempotency_key != str(intent.execution_id)
            or binding.dispatch_deadline != permit.expires_at
            or binding.payload_hash != grant.fingerprint
            or not grant.valid_from <= intent.received_at
            or not permit.issued_at <= intent.received_at
            or not tx.now < min(grant.expires_at, permit.expires_at)
        ):
            raise AuthorizationBlocked("EXECUTION_BINDING_OR_DEADLINE_INVALID")
        state = tx.state.proposal_authorizations.get(intent.proposal.proposal_id)
        if (
            state is None
            or state.approver not in self._authorization._operators
            or not self._authorization._approval_matches(tx, grant, state)
            or state.binding != intent.proposal
        ):
            raise AuthorizationBlocked("HUMAN_APPROVAL_UNVERIFIED")
        decision, capture_binding = self._authorization._revalidate_grant(
            tx, grant, intent.proposal
        )
        if not self._authorization._permit_matches(
            tx,
            permit.model_copy(update={"status": "ISSUED"}),
            grant,
            state,
            decision,
            self._executor,
            capture_binding,
        ):
            raise AuthorizationBlocked("PERMIT_BINDING_CHANGED")

    def _operation_request(
        self, session: Session, handoff: ExecutionHandoff, attempt_id: UUID
    ) -> OperationRequest:
        target = handoff.operation.target
        if (
            target.environment_id not in self._executor.environments
            or target.environment_id
            != session.scalar(select(sandbox_fixture.c.environment_id))
            or target.resource_type != "DEPLOYMENT"
            or target.resource_id != CONSUMER
            or handoff.operation.operation != ROLLBACK
        ):
            raise AuthorizationBlocked("SANDBOX_OPERATION_OUT_OF_SCOPE")
        binding = handoff.operation_binding
        request = OperationRequest.model_validate(
            {
                **handoff.operation.parameters,
                "environment_id": target.environment_id,
                "resource_id": target.resource_id,
                "action": ROLLBACK,
                "operation_id": binding.operation_id,
                "attempt_id": attempt_id,
                "idempotency_key": binding.idempotency_key,
                "payload_hash": binding.payload_hash,
                "deadline": binding.dispatch_deadline,
            }
        )
        if (
            request.expected_current_version != "v2"
            or request.target_version != "v1"
            or request.payload_hash != request.business().fingerprint()
        ):
            raise AuthorizationBlocked("SANDBOX_OPERATION_BINDING_MISMATCH")
        return request

    def _write(
        self, tx: _Transaction, handoff: ExecutionHandoff, attempt_id: UUID
    ) -> tuple[DispatchStatus, ReceiptReference | None, str | None]:
        """Internal Sandbox boundary. Read only the independently verified intent."""
        if not _isolated(tx.session.get_bind()) or tx.actor != self._executor:
            raise AuthorizationBlocked("SANDBOX_INTERNAL_IDENTITY_REQUIRED")
        if self._handoff(tx.session, tx.task, handoff.execution_id) != handoff:
            raise AuthorizationBlocked("GATEWAY_HANDOFF_REQUIRED")
        claim = self._state(tx.session, handoff)
        if claim.status != "DISPATCHING" or claim.attempt_id != attempt_id:
            raise AuthorizationBlocked("DISPATCH_CLAIM_REQUIRED")
        expires = self._claim_expires(claim)
        if expires is None or tx.now >= expires:
            raise AuthorizationBlocked("DISPATCH_LEASE_EXPIRED")
        if _operation(tx.session, handoff.execution_id) is not None:
            # Stage 6 always commits the Operation and its Runtime result together.
            return "UNKNOWN", None, "SANDBOX_OPERATION_WITHOUT_RESULT"
        self._verify(tx, handoff)
        request = self._operation_request(tx.session, handoff, attempt_id)
        # Preserve the transaction if a known deadline or identity rejection occurs
        # after the reservation has been inserted.
        with tx.session.begin_nested():
            if not _reserve_operation(tx.session, request):
                return "UNKNOWN", None, "SANDBOX_OPERATION_WITHOUT_RESULT"
            committed = _finish_reserved(tx.session, request)
            row = _operation(tx.session, request.operation_id)
            if row is None:
                raise RuntimeError("Committed operation row is missing")
            receipt = row["receipt"]
            return (
                "SUCCEEDED" if committed else "FAILED",
                ReceiptReference(
                    operation_id=request.operation_id, digest=source_digest(receipt)
                ),
                None if committed else receipt["reason"],
            )

    def _execute(
        self, tx: _Transaction, execution_id: UUID, attempt_id: UUID
    ) -> DispatchResult:
        handoff = self._handoff(tx.session, tx.task, execution_id)
        if handoff is None:
            return self._result(None, "GATEWAY_HANDOFF_REQUIRED", tx=tx)
        record = self._state(tx.session, handoff)
        if record.status != "DISPATCHING" or record.attempt_id != attempt_id:
            return self._result(
                record,
                record.error or record.status,
                tx=tx,
                accepted=record.status == "SUCCEEDED",
                replayed=True,
            )
        expires = self._claim_expires(record)
        if expires is None or tx.now >= expires:
            return self._result(record, "DISPATCH_LEASE_EXPIRED", tx=tx)
        result = self._finish_execution(tx, handoff, record, attempt_id)
        self._record(tx, RESULT_EVENT, result)
        # Execution receipts do not supersede preflight authorization decisions.
        tx.event_review_ref = None
        return self._result(
            result,
            result.error or result.status,
            tx=tx,
            accepted=result.status == "SUCCEEDED",
        )

    def _finish_execution(
        self,
        tx: _Transaction,
        handoff: ExecutionHandoff,
        record: DispatchRecord,
        attempt_id: UUID,
    ) -> DispatchRecord:
        try:
            status, receipt, reason = self._write(tx, handoff, attempt_id)
        except AuthorizationBlocked as fault:
            status, receipt, reason = "FAILED", None, fault.reason
        except OperationRejected as fault:
            status = "UNKNOWN" if fault.status_code == 409 else "FAILED"
            receipt, reason = None, fault.reason
        except ValidationError:
            status, receipt, reason = (
                "FAILED",
                None,
                "SANDBOX_OPERATION_BINDING_MISMATCH",
            )
        return record.model_copy(
            update={
                "status": status,
                "operation_id": receipt.operation_id if receipt else None,
                "receipt": receipt,
                "completed_at": _clock(tx.session),
                "error": reason,
            }
        )

    async def dispatch(self, task_id: UUID, execution_id: UUID) -> DispatchResult:
        """Claim once, then process only that claim under the same Task lock as cancellation."""
        claimed = None
        try:
            handoff = await self._gateway.query(task_id, execution_id)
            if handoff is None:
                return self._result(None, "GATEWAY_HANDOFF_REQUIRED")
            claim = await self._authorization._permit_transaction(
                task_id,
                handoff.permit_id,
                principal=self._executor,
                work=lambda tx: self._claim(tx, execution_id),
            )
            if not isinstance(claim, DispatchResult):
                return DispatchResult.model_validate(claim.model_dump())
            if claim.reason != "DISPATCH_CLAIMED":
                return claim
            claimed = claim.execution
            assert claimed is not None and claimed.attempt_id is not None
            attempt_id = claimed.attempt_id
            result = await self._authorization._permit_transaction(
                task_id,
                handoff.permit_id,
                principal=self._executor,
                work=lambda tx: self._execute(tx, execution_id, attempt_id),
            )
            if isinstance(result, DispatchResult):
                return result
            return await self._unconfirmed(
                task_id, execution_id, claimed, result.reason
            )
        except (PermissionError, NoResultFound):
            return self._result(None, "EXECUTION_TASK_UNAVAILABLE")
        except (SQLAlchemyError, ValueError):
            return await self._unconfirmed(
                task_id, execution_id, claimed, "SANDBOX_EXECUTION_UNCONFIRMED"
            )

    async def _unconfirmed(
        self,
        task_id: UUID,
        execution_id: UUID,
        claimed: DispatchRecord | None,
        reason: str,
    ) -> DispatchResult:
        def work(tx: _Transaction) -> DispatchResult:
            handoff = self._handoff(tx.session, tx.task, execution_id)
            if handoff is None:
                return self._result(None, reason, tx=tx)
            record = self._state(tx.session, handoff)
            # If the claim itself lost its acknowledgement, its worker ownership
            # cannot be established. Do not overwrite another worker's claim.
            if claimed is not None and record == claimed:
                record = record.model_copy(
                    update={
                        "status": "UNKNOWN",
                        "error": reason,
                        "completed_at": tx.now,
                    }
                )
                self._record(tx, RESULT_EVENT, record)
            return self._result(
                record,
                record.error or record.status,
                tx=tx,
                accepted=record.status == "SUCCEEDED",
                replayed=True,
            )

        try:
            result = await self._permission._run(task_id, work, actor=self._executor)
            if isinstance(result, DispatchResult):
                return result
        except (SQLAlchemyError, ValueError, NoResultFound, PermissionError):
            pass
        return self._result(
            claimed.model_copy(update={"status": "UNKNOWN", "error": reason})
            if claimed
            else None,
            reason,
        )

    async def cancel_pending(
        self, task_id: UUID, execution_id: UUID, *, credential: str
    ) -> Result:
        """A human may cancel an accepted intent until the Sandbox transaction commits."""
        operator = await self._authorization._operator(credential)

        def work(tx: _Transaction) -> DispatchResult:
            handoff = self._handoff(tx.session, tx.task, execution_id)
            if (
                handoff is None
                or handoff.operation.target.environment_id not in operator.environments
            ):
                return self._result(None, "GATEWAY_HANDOFF_REQUIRED", tx=tx)
            record = self._state(tx.session, handoff)
            if record.status == "CANCELLED":
                return self._result(
                    record, "CANCELLED", tx=tx, accepted=True, replayed=True
                )
            if record.status not in {"PENDING_DISPATCH", "DISPATCHING"} and not (
                record.status == "UNKNOWN" and record.error == NO_EFFECT
            ):
                return self._result(record, "DISPATCH_NO_LONGER_CANCELLABLE", tx=tx)
            record = record.model_copy(
                update={
                    "status": "CANCELLED",
                    "completed_at": tx.now,
                    "error": "CANCELLED_BY_OPERATOR",
                }
            )
            self._record(tx, CANCEL_EVENT, record)
            return self._result(record, "CANCELLED", tx=tx, accepted=True)

        return await self._permission._run(task_id, work, actor=operator)
