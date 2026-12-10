"""Host-only reconciliation using the Dispatcher Task lock as a transaction lease."""

from uuid import UUID, uuid5

from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from sqlalchemy.orm import Session

from agent.repair_authorization import AuthorizationBlocked
from gateway.authorized_writes import ExecutionHandoff, GatewayWriteRequest
from gateway.dispatcher import (
    DISPATCH_LEASE,
    NO_EFFECT,
    RECONCILE_EVENT,
    RETRY_CLAIM_EVENT,
    STATE_EVENTS,
    DispatchRecord,
    DispatchResult,
    ReceiptReference,
    SandboxDispatcher,
    _journal_id,
)
from runtime.models import PermissionEventRow
from runtime.permissions import _Transaction
from runtime.read_receipt import source_digest
from sandbox.execution_evidence import ExecutionEvidence, inspect_operation
from sandbox.operation_storage import _clock

UNAVAILABLE = "SANDBOX_INSPECTION_UNAVAILABLE"
RETRYABLE_UNCERTAINTY = {NO_EFFECT, UNAVAILABLE, "SANDBOX_EXECUTION_UNCONFIRMED"}


class ReconciliationResult(DispatchResult):
    evidence: ExecutionEvidence | None = None
    decision_id: UUID | None = None


class SandboxRecoveryWorker:
    def __init__(self, dispatcher: SandboxDispatcher):
        self._dispatcher = dispatcher

    async def reconcile(
        self, task_id: UUID, execution_id: UUID
    ) -> ReconciliationResult:
        """Verify execution facts without ever writing Sandbox business state."""
        return await self._run(task_id, execution_id, retry=False)

    async def safe_retry(
        self, task_id: UUID, execution_id: UUID
    ) -> ReconciliationResult:
        """Recheck proof of non-execution and re-use the original consumed authorization."""
        return await self._run(task_id, execution_id, retry=True)

    async def run_once(
        self, task_id: UUID, *, limit: int = 20
    ) -> list[ReconciliationResult]:
        """Inspect a bounded batch of unresolved claims, with the oldest decisions first."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Recovery batch limit must be between 1 and 100")
        dispatcher = self._dispatcher
        runtime = dispatcher._permission._runtime

        def scan(session: Session) -> list[UUID]:
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            runtime._task(session, task_id)
            key = PermissionEventRow.data["execution"]["execution_id"].astext
            latest = (
                select(
                    PermissionEventRow.event_id,
                    func.row_number()
                    .over(partition_by=key, order_by=PermissionEventRow.sequence.desc())
                    .label("rank"),
                )
                .where(
                    PermissionEventRow.task_id == task_id,
                    PermissionEventRow.kind.in_(STATE_EVENTS),
                )
                .subquery()
            )
            records = session.scalars(
                select(PermissionEventRow)
                .join(latest, latest.c.event_id == PermissionEventRow.event_id)
                .where(
                    latest.c.rank == 1,
                    PermissionEventRow.data["execution"]["status"].astext.in_(
                        ("DISPATCHING", "UNKNOWN")
                    ),
                )
                .order_by(PermissionEventRow.sequence)
            )
            now = _clock(session)
            candidates = []
            for row in records:
                record = DispatchRecord.model_validate(row.data.get("execution"))
                expiry = dispatcher._claim_expires(record)
                if record.status == "UNKNOWN" or (expiry is not None and expiry <= now):
                    candidates.append(record.execution_id)
                if len(candidates) == limit:
                    break
            return candidates

        try:
            candidates = await runtime._run(scan)
        except (NoResultFound, PermissionError, SQLAlchemyError, ValueError):
            return [self._result(None, "RECOVERY_QUEUE_UNAVAILABLE")]
        return [
            await self.reconcile(task_id, execution_id) for execution_id in candidates
        ]

    @staticmethod
    def _result(
        record: DispatchRecord | None,
        reason: str,
        *,
        tx: _Transaction | None = None,
        evidence: ExecutionEvidence | None = None,
        replayed: bool = False,
        decision_id: UUID | None = None,
    ) -> ReconciliationResult:
        base = SandboxDispatcher._result(
            record,
            reason,
            tx=tx,
            accepted=record is not None and record.status == "SUCCEEDED",
            replayed=replayed,
        )
        return ReconciliationResult(
            **base.model_dump(), evidence=evidence, decision_id=decision_id
        )

    async def _run(
        self, task_id: UUID, execution_id: UUID, *, retry: bool
    ) -> ReconciliationResult:
        dispatcher = self._dispatcher
        calculated: ReconciliationResult | None = None

        def work(tx: _Transaction) -> ReconciliationResult:
            nonlocal calculated
            calculated = self._recover(tx, execution_id, retry=retry)
            return calculated

        try:
            handoff = await dispatcher._gateway.query(task_id, execution_id)
            if handoff is None:
                return self._result(None, "GATEWAY_HANDOFF_REQUIRED")
            result = await dispatcher._authorization._permit_transaction(
                task_id,
                handoff.permit_id,
                principal=dispatcher._executor,
                work=work,
            )
            if isinstance(result, ReconciliationResult):
                return result
            return self._result(None, result.reason)
        except (NoResultFound, PermissionError):
            return self._result(None, "EXECUTION_TASK_UNAVAILABLE")
        except (SQLAlchemyError, ValueError):
            if calculated is not None and calculated.decision_id is not None:
                committed = await self._confirmed_decision(
                    task_id, calculated.decision_id
                )
                if committed:
                    return calculated.model_copy(update={"replayed": True})
            return self._result(
                None,
                UNAVAILABLE,
                evidence=ExecutionEvidence(verdict="UNKNOWN", reason=UNAVAILABLE),
            )

    async def _confirmed_decision(self, task_id: UUID, decision_id: UUID) -> bool:
        dispatcher = self._dispatcher
        runtime = dispatcher._permission._runtime

        def read(session: Session) -> bool:
            session.execute(text("SET TRANSACTION READ ONLY"))
            runtime._task(session, task_id)
            row = session.get(PermissionEventRow, decision_id)
            return bool(
                row
                and row.task_id == task_id
                and row.kind == RECONCILE_EVENT
                and row.data.get("actor")
                == dispatcher._executor.model_dump(mode="json")
            )

        try:
            return await runtime._run(read)
        except (NoResultFound, PermissionError, SQLAlchemyError):
            return False

    def _inspect(
        self,
        tx: _Transaction,
        handoff: ExecutionHandoff,
        attempt_id: UUID,
    ) -> ExecutionEvidence:
        try:
            with tx.session.begin_nested():
                canonical = GatewayWriteRequest(
                    permit_id=handoff.permit_id,
                    execution_id=handoff.execution_id,
                    action_id=handoff.action_id,
                    operation=handoff.operation,
                    effect_contract=handoff.effect_contract,
                )
                if (
                    source_digest(canonical.model_dump(mode="json"))
                    != handoff.normalized_request_digest
                    or handoff.operation_binding.idempotency_key
                    != str(handoff.execution_id)
                ):
                    raise AuthorizationBlocked("NORMALIZED_REQUEST_MISMATCH")
                request = self._dispatcher._operation_request(
                    tx.session, handoff, attempt_id
                )
                return inspect_operation(
                    tx.session, request, accepted_at=handoff.received_at
                )
        except SQLAlchemyError:
            return ExecutionEvidence(verdict="UNKNOWN", reason=UNAVAILABLE)
        except (AuthorizationBlocked, ValidationError):
            return ExecutionEvidence(
                verdict="UNKNOWN", reason="SANDBOX_EXECUTION_BINDING_UNVERIFIED"
            )

    def _recover(
        self, tx: _Transaction, execution_id: UUID, *, retry: bool
    ) -> ReconciliationResult:
        dispatcher = self._dispatcher
        handoff = dispatcher._handoff(tx.session, tx.task, execution_id)
        if handoff is None:
            return self._result(None, "GATEWAY_HANDOFF_REQUIRED", tx=tx)
        current = dispatcher._state(tx.session, handoff)
        if (
            current.status in {"CANCELLED", "PENDING_DISPATCH"}
            or current.attempt_id is None
        ):
            return self._result(current, current.status, tx=tx, replayed=True)
        expiry = dispatcher._claim_expires(current)
        if expiry is None or (current.status == "DISPATCHING" and tx.now < expiry):
            return self._result(current, "DISPATCH_LEASE_ACTIVE", tx=tx, replayed=True)

        evidence = self._inspect(tx, handoff, current.attempt_id)
        if (
            current.receipt
            and evidence.reason != UNAVAILABLE
            and (
                evidence.receipt_digest != current.receipt.digest
                or evidence.operation_id != current.receipt.operation_id
            )
        ):
            evidence = evidence.model_copy(
                update={
                    "verdict": "UNKNOWN",
                    "reason": "SANDBOX_RUNTIME_RECEIPT_MISMATCH",
                }
            )
        if evidence.verdict == "NOT_EXECUTED":
            if current.status == "FAILED" and current.operation_id is None:
                return self._publish(tx, handoff, current, evidence)
            if current.retry_blocked or (
                current.status != "DISPATCHING"
                and current.error not in RETRYABLE_UNCERTAINTY
            ):
                evidence = evidence.model_copy(
                    update={
                        "verdict": "UNKNOWN",
                        "reason": "HISTORICAL_EXECUTION_EVIDENCE_UNRESOLVED",
                    }
                )
            elif retry and tx.now >= expiry:
                return self._retry(tx, handoff, current, evidence)
        return self._publish(tx, handoff, self._project(current, evidence), evidence)

    @staticmethod
    def _project(record: DispatchRecord, evidence: ExecutionEvidence) -> DispatchRecord:
        if evidence.verdict not in {"SUCCEEDED", "FAILED"}:
            return record.model_copy(
                update={
                    "status": "UNKNOWN",
                    "error": evidence.reason,
                    "retry_blocked": (
                        record.retry_blocked
                        or record.receipt is not None
                        or (
                            record.status == "UNKNOWN"
                            and record.error not in RETRYABLE_UNCERTAINTY
                        )
                        or (
                            evidence.verdict == "UNKNOWN"
                            and evidence.reason != UNAVAILABLE
                        )
                    ),
                }
            )
        assert evidence.operation_id is not None and evidence.receipt_digest is not None
        if record.status == evidence.verdict and record.receipt is not None:
            return record
        return record.model_copy(
            update={
                "status": evidence.verdict,
                "completed_at": evidence.completed_at,
                "error": None if evidence.verdict == "SUCCEEDED" else evidence.reason,
                "operation_id": evidence.operation_id,
                "receipt": ReceiptReference(
                    operation_id=evidence.operation_id, digest=evidence.receipt_digest
                ),
            }
        )

    def _publish(
        self,
        tx: _Transaction,
        handoff: ExecutionHandoff,
        record: DispatchRecord,
        evidence: ExecutionEvidence,
    ) -> ReconciliationResult:
        prior = self._dispatcher._latest_state_event(tx.session, handoff)
        body = record.model_dump(mode="json")
        inspected = evidence.model_dump(mode="json")
        if (
            prior is not None
            and prior.kind == RECONCILE_EVENT
            and prior.data.get("execution") == body
            and prior.data.get("inspection") == inspected
        ):
            decision_id, replayed = prior.event_id, True
        else:
            decision_id, replayed = (
                tx.emit(RECONCILE_EVENT, execution=body, inspection=inspected),
                False,
            )
        return self._result(
            record,
            record.error or evidence.reason,
            tx=tx,
            evidence=evidence,
            replayed=replayed,
            decision_id=decision_id,
        )

    def _retry(
        self,
        tx: _Transaction,
        handoff: ExecutionHandoff,
        stale: DispatchRecord,
        proof: ExecutionEvidence,
    ) -> ReconciliationResult:
        # The Task lock covers both proof and the new claim. No disconnected worker
        # can commit under this claim. A crash rolls back the claim and all writes.
        assert stale.attempt_id is not None
        attempt_id = uuid5(stale.attempt_id, "safe-retry")
        claim = stale.model_copy(
            update={
                "status": "DISPATCHING",
                "attempt_id": attempt_id,
                "started_at": tx.now,
                "lease_expires_at": tx.now + DISPATCH_LEASE,
                "completed_at": None,
                "error": None,
            }
        )
        tx.emit(
            RETRY_CLAIM_EVENT,
            event_id=_journal_id(attempt_id, RETRY_CLAIM_EVENT),
            execution=claim.model_dump(mode="json"),
            inspection=proof.model_dump(mode="json"),
            fenced_attempt_id=stale.attempt_id,
        )
        result = self._dispatcher._finish_execution(tx, handoff, claim, attempt_id)
        evidence = self._inspect(tx, handoff, attempt_id)
        # A rejected reauthorization has no Operation and is a known no-effect failure.
        if result.receipt is not None and evidence.verdict != result.status:
            result = self._project(result, evidence)
        published = self._publish(tx, handoff, result, evidence)
        tx.event_review_ref = None
        return published
