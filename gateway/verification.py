"""Host-owned independent verification and append-only recovery audit."""

import json
from datetime import timedelta
from uuid import UUID, uuid5

from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError
from sqlalchemy import select, text
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from sqlalchemy.orm import Session

from agent.repair_authorization import (
    APPROVAL_EVENT,
    ISSUED_EVENT,
    AuthorizationBlocked,
)
from agent.repair_planner import RepairProposal, registered_action_id
from gateway.authorized_writes import (
    HANDOFF_EVENT,
    ExecutionHandoff,
    GatewayWriteRequest,
)
from gateway.dispatcher import (
    CLAIM_EVENT,
    RETRY_CLAIM_EVENT,
    ReceiptReference,
    SandboxDispatcher,
)
from runtime.authority import EffectContract, Principal
from runtime.models import PermissionEventRow, PermissionStateRow
from runtime.permission_models import ExecutionPermit, PermissionState, ProposalBinding
from runtime.permissions import PREPARED_PROPOSAL_EVENT
from runtime.preflight_capture import PreflightCapture, ResourceState
from runtime.read_receipt import Digest, source_digest
from sandbox.execution_evidence import CommittedReceipt, _matches_change
from sandbox.operation_storage import _clock
from sandbox.preflight import CaptureUnavailable
from sandbox.verification_contract import (
    CONTRACT_VERSION,
    OBSERVER_VERSION,
    Check,
    Verdict,
    downstream_and_scope,
    postconditions,
    same,
)
from sandbox.verification_observer import observe

VERIFICATION_EVENT = "SANDBOX_RECOVERY_VERIFICATION_RECORDED"
MAX_AGE = timedelta(seconds=30)


class VerificationInput(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    task_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    execution_id: UUID | None = None


class VerificationEvidence(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    scope: VerificationInput
    proposal: ProposalBinding | None = None
    approval_id: UUID | None = None
    permit_id: UUID | None = None
    grant_id: UUID | None = None
    capture_artifact_id: UUID | None = None
    capture_digest: Digest | None = None
    invalid_artifact_ids: tuple[UUID, ...] = ()
    first_observation_digest: Digest | None = None
    operation_id: UUID | None = None
    attempts: tuple[UUID, ...] = ()
    receipt: ReceiptReference | None = None
    change_event_ids: tuple[UUID, ...] = ()
    contract: EffectContract | None = None
    capture_cursor: int | None = None
    observation_cursor: int | None = None
    observation_digest: Digest | None = None
    baseline: tuple[ResourceState, ...] = ()
    observed: tuple[ResourceState, ...] = ()
    postconditions: tuple[Check, ...] = ()
    invariants: tuple[Check, ...] = ()
    verdict: Verdict = "INCONCLUSIVE"
    reason: str
    contract_version: str = CONTRACT_VERSION
    observer_version: str = OBSERVER_VERSION


class VerificationRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    verification_id: UUID
    observed_at: AwareDatetime
    verified_at: AwareDatetime
    input_digest: Digest
    evidence: VerificationEvidence


class RecoveryVerifier:
    def __init__(self, dispatcher: SandboxDispatcher, *, observer: Principal) -> None:
        dispatcher._authorization._execution_actor(observer)
        self._dispatcher = dispatcher
        self._observer = observer
        self._runtime = dispatcher._permission._runtime

    def _row(self, session: Session, task_id: UUID, event_id: UUID, kind: str):
        row = session.get(PermissionEventRow, event_id)
        if row is None or row.task_id != task_id or row.kind != kind:
            raise ValueError("Unverified execution journal binding")
        return row

    def _binding(self, session, scope, handoff, source):
        row = self._row(
            session,
            scope.task_id,
            handoff.proposal.proposal_id,
            PREPARED_PROPOSAL_EVENT,
        )
        payload = row.data["proposal"]
        proposal = RepairProposal.model_validate_json(json.dumps(payload))
        request = proposal.preparation.request
        digest = source_digest(payload)
        if (
            digest != handoff.proposal.version
            or row.event_id
            != uuid5(
                scope.investigation_execution_id, f"{PREPARED_PROPOSAL_EVENT}:{digest}"
            )
            or request.investigation_execution_id != scope.investigation_execution_id
            or request.action_node_id != scope.action_node_id
            or request.task_id != scope.task_id
            or proposal.preparation.preparation_result != "PREPARED"
            or proposal.preparation.blockers
            or request.candidate != handoff.operation
        ):
            raise ValueError("Unverified prepared proposal")
        authority = self._dispatcher._permission._repair.assess(handoff.operation)
        contract = authority.effect_contract
        if (
            contract is None
            or authority.contract_status != "MATCHED"
            or contract != handoff.effect_contract
            or authority != proposal.preparation.authority
            or registered_action_id(contract) != handoff.action_id
            or authority.payload_hash != handoff.operation_binding.payload_hash
        ):
            raise ValueError("Unverified action catalog binding")
        state_row = session.get_one(PermissionStateRow, scope.task_id)
        state = PermissionState.model_validate_json(json.dumps(state_row.state))
        permit = state.execution_permits[handoff.permit_id]
        grant = state.grants[handoff.grant_id]
        issued = self._row(session, scope.task_id, permit.permit_id, ISSUED_EVENT)
        approval = self._row(session, scope.task_id, permit.approval_id, APPROVAL_EVENT)
        consumed = self._row(
            session,
            scope.task_id,
            uuid5(permit.permit_id, "consumption-v1"),
            "EXECUTION_PERMIT_CONSUMED",
        )
        recorded = ExecutionPermit.model_validate_json(
            json.dumps(issued.data["permit"])
        )
        request_digest = source_digest(
            GatewayWriteRequest(
                permit_id=permit.permit_id,
                execution_id=permit.execution_id,
                action_id=permit.action_id,
                operation=permit.operation,
                effect_contract=permit.effect_contract,
            ).model_dump(mode="json")
        )
        observer = self._observer.model_dump(mode="json")
        if (
            recorded != permit.model_copy(update={"status": "ISSUED"})
            or issued.data.get("actor") != observer
            or consumed.data.get("actor") != observer
            or permit.status != "CONSUMED"
            or permit.task_id != scope.task_id
            or permit.execution_id != handoff.execution_id
            or permit.binding != handoff.proposal
            or permit.operation != handoff.operation
            or permit.effect_contract != contract
            or permit.grant_id != grant.grant_id
            or permit.action_id != handoff.action_id
            or grant.task_id != scope.task_id
            or grant.repair_proposal != handoff.proposal
            or grant.human_approval_id != approval.event_id
            or grant.used != 1
            or grant.scope.proposal != handoff.operation
            or grant.effect_contract != contract
            or grant.fingerprint != authority.payload_hash
            or handoff.normalized_request_digest != request_digest
            or handoff.operation_binding.idempotency_key != str(handoff.execution_id)
            or handoff.operation_binding.dispatch_deadline != permit.expires_at
            or consumed.occurred_at != handoff.received_at
            or consumed.data.get("permit_id") != str(permit.permit_id)
            or consumed.data.get("grant_id") != str(grant.grant_id)
            or consumed.data.get("execution_id") != str(handoff.execution_id)
            or approval.data.get("decision") != "APPROVED"
            or approval.data.get("proposal") != handoff.proposal.model_dump(mode="json")
            or Principal.model_validate_json(json.dumps(approval.data["actor"]))
            not in self._dispatcher._authorization._operators
            or not approval.occurred_at
            <= issued.occurred_at
            <= consumed.occurred_at
            < permit.expires_at
        ):
            raise ValueError("Unverified historical approval binding")
        snapshot = session.scalar(
            select(PermissionEventRow).where(
                PermissionEventRow.task_id == scope.task_id,
                PermissionEventRow.kind == "PREFLIGHT_RECORDED",
                PermissionEventRow.data["snapshot_id"].astext == str(grant.snapshot_id),
            )
        )
        if snapshot is None:
            raise ValueError("Missing approved preflight Capture")
        artifact_id = UUID(str(snapshot.data["capture_artifact_id"]))
        artifacts = {artifact.artifact_id: artifact for artifact in source.artifacts}
        if not set(grant.evidence_refs).union({artifact_id}) <= (
            artifacts.keys() - source.invalid_artifact_ids
        ):
            raise ValueError("Approved evidence unavailable or revoked")
        capture = PreflightCapture.model_validate(
            artifacts[artifact_id].content["preflight_capture"]
        )
        if (
            str(capture.capture_ref) != snapshot.data.get("capture_ref")
            or capture.task_id != scope.task_id
            or capture.target != contract.target
            or capture.environment_id != contract.target.environment_id
            or not capture.deployment_eligible
            or capture.contract_id != contract.contract_id
            or capture.contract_version != contract.version
            or capture.operation_fingerprint != authority.payload_hash
            or capture.target_generation
            != handoff.operation.parameters.get("expected_generation")
            or capture.capture_time.finished_at > approval.occurred_at
        ):
            raise ValueError("Capture binding invalid")
        return approval.event_id, artifact_id, capture, contract

    def _attempts(
        self, session: Session, scope: VerificationInput, handoff: ExecutionHandoff
    ) -> tuple[UUID, ...]:
        rows = session.scalars(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == scope.task_id,
                PermissionEventRow.kind.in_((CLAIM_EVENT, RETRY_CLAIM_EVENT)),
                PermissionEventRow.data["execution"]["execution_id"].astext
                == str(handoff.execution_id),
            )
            .order_by(PermissionEventRow.sequence)
        )
        ids = []
        for row in rows:
            data = row.data["execution"]
            if not isinstance(data, dict):
                raise TypeError("Invalid attempt record")
            if (
                row.data.get("actor") != self._observer.model_dump(mode="json")
                or data["handoff_id"] != str(handoff.handoff_id)
                or data["task_id"] != str(scope.task_id)
                or data["normalized_request_digest"]
                != handoff.normalized_request_digest
                or data["permit_id"] != str(handoff.permit_id)
                or data["status"] != "DISPATCHING"
            ):
                raise ValueError("Unverified attempt")
            ids.append(UUID(str(data["attempt_id"])))
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate attempt identity")
        return tuple(ids)

    def _observe(
        self, session: Session, scope: VerificationInput
    ) -> VerificationEvidence:
        runtime = self._runtime
        runtime._task(session, scope.task_id)
        source = runtime._repair_source(
            session,
            scope.task_id,
            scope.action_node_id,
            scope.investigation_execution_id,
        )
        if source.execution is None:
            return VerificationEvidence(
                scope=scope, reason="INVESTIGATION_EXECUTION_UNAVAILABLE"
            )
        handoff = (
            self._dispatcher._handoff(session, scope.task_id, scope.execution_id)
            if scope.execution_id is not None
            else None
        )
        if handoff is None:
            prior = session.scalar(
                select(PermissionEventRow.event_id)
                .where(
                    PermissionEventRow.task_id == scope.task_id,
                    PermissionEventRow.kind.in_((HANDOFF_EVENT, ISSUED_EVENT)),
                )
                .limit(1)
            )
            state = session.get(PermissionStateRow, scope.task_id)
            if prior is None and not (state and state.state.get("grants")):
                return VerificationEvidence(
                    scope=scope,
                    verdict="NOT_EXECUTED",
                    reason="NO_AUTHORIZATION_OR_HANDOFF",
                )
            return VerificationEvidence(
                scope=scope, reason="EXECUTION_HANDOFF_UNVERIFIED"
            )

        base = VerificationEvidence(
            scope=scope,
            proposal=handoff.proposal,
            permit_id=handoff.permit_id,
            grant_id=handoff.grant_id,
            invalid_artifact_ids=tuple(sorted(source.invalid_artifact_ids)),
            reason="VERIFICATION_INPUT_UNVERIFIED",
        )
        try:
            approval, artifact, capture, contract = self._binding(
                session, scope, handoff, source
            )
        except (ValueError, KeyError, NoResultFound):
            return base
        base = base.model_copy(
            update={
                "approval_id": approval,
                "capture_artifact_id": artifact,
                "contract": contract,
                "capture_digest": source_digest(capture.model_dump(mode="json")),
                "capture_cursor": capture.event_cursor,
                "baseline": capture.resource_states,
            }
        )
        state = self._dispatcher._state(session, handoff)
        attempts = self._attempts(session, scope, handoff)
        observation = observe(
            session, capture, handoff.execution_id, handoff.operation.parameters
        )
        base = base.model_copy(
            update={
                "attempts": attempts,
                "receipt": state.receipt,
                "operation_id": state.operation_id,
                "change_event_ids": tuple(
                    event.event_id for event in observation.events
                ),
                "observation_cursor": observation.event_cursor,
                "observation_digest": observation.digest(),
                "observed": observation.states,
                "postconditions": postconditions(contract, capture, observation),
            }
        )
        if observation.problem is not None:
            return base.model_copy(update={"reason": observation.problem})
        if state.status != "SUCCEEDED":
            return base.model_copy(
                update={
                    "reason": "EXECUTION_NOT_CONFIRMED"
                    if state.status not in {"FAILED", "CANCELLED"}
                    else "EXECUTION_DID_NOT_SUCCEED",
                    "verdict": "NOT_VERIFIED"
                    if state.status in {"FAILED", "CANCELLED"}
                    else "INCONCLUSIVE",
                }
            )
        attempt_id = state.attempt_id
        if attempt_id is None or attempt_id not in attempts or state.receipt is None:
            return base.model_copy(update={"reason": "ATTEMPT_OR_RECEIPT_UNVERIFIED"})
        expected = self._dispatcher._operation_request(session, handoff, attempt_id)
        return self._evaluate(
            base, observation, contract, capture, expected, handoff, state.receipt
        )

    @staticmethod
    def _evaluate(base, observation, contract, capture, expected, handoff, reference):
        matches = [
            item
            for item in observation.operations
            if item.operation_id == handoff.execution_id
        ]
        others = [
            item
            for item in observation.operations
            if item.operation_id != handoff.execution_id
        ]
        if any(item.state == "COMMITTED" for item in others):
            return base.model_copy(
                update={
                    "verdict": "NOT_VERIFIED",
                    "reason": "ADDITIONAL_BUSINESS_OPERATION",
                    "invariants": (
                        Check(
                            name="OPERATION_UNIQUENESS",
                            status="FAIL",
                            actual=[str(item.operation_id) for item in others],
                        ),
                    ),
                }
            )
        if len(matches) != 1 or any(item.state == "RESERVED" for item in others):
            return base.model_copy(update={"reason": "OPERATION_INVENTORY_UNVERIFIED"})
        [operation] = matches
        if (
            operation.state != "COMMITTED"
            or operation.receipt is None
            or operation.operation_id != reference.operation_id
            or operation.idempotency_key != expected.idempotency_key
            or operation.deadline != expected.deadline
            or operation.payload_hash != expected.payload_hash
            or not same(operation.request, expected.business().model_dump(mode="json"))
            or source_digest(operation.receipt) != reference.digest
            or not handoff.received_at <= operation.accepted_at < expected.deadline
        ):
            return base.model_copy(update={"reason": "OPERATION_OR_RECEIPT_MISMATCH"})
        receipt = CommittedReceipt.model_validate(operation.receipt)
        before = next(
            row.state
            for row in capture.resource_states
            if row.resource == contract.target
        )
        if (
            receipt.attempt_id != expected.attempt_id
            or receipt.before.deployment_id != before.get("deployment_id")
            or receipt.before.version != before.get("version")
            or receipt.before.generation != capture.target_generation
            or receipt.after.deployment_id != "consumer-v1"
            or receipt.after.version != expected.target_version
            or receipt.after.generation != capture.target_generation + 1
            or receipt.committed_at < operation.accepted_at
        ):
            return base.model_copy(update={"reason": "RECEIPT_BASELINE_MISMATCH"})
        events = [
            event
            for event in observation.events
            if event.operation_id == expected.operation_id
            and event.event_type == "DEPLOYMENT_CHANGED"
        ]
        if len(events) > 1:
            return base.model_copy(
                update={
                    "verdict": "NOT_VERIFIED",
                    "reason": "DUPLICATE_DEPLOYMENT_CHANGE",
                    "invariants": (
                        Check(name="DEPLOYMENT_EVENT_UNIQUENESS", status="FAIL"),
                    ),
                }
            )
        if len(events) != 1 or not _matches_change(
            events[0].model_dump(), expected, receipt
        ):
            return base.model_copy(update={"reason": "CHANGE_EVENT_UNVERIFIED"})
        invariants = (
            Check(name="OPERATION_UNIQUENESS", status="PASS"),
            Check(name="DEPLOYMENT_EVENT_UNIQUENESS", status="PASS"),
            *downstream_and_scope(
                contract,
                capture,
                observation,
                expected.operation_id,
                expected.attempt_id,
                events[0].event_id,
                receipt,
            ),
        )
        checks = (*base.postconditions, *invariants)
        if any(check.status == "FAIL" for check in checks):
            verdict, reason = "NOT_VERIFIED", "REQUIRED_CHECK_FAILED"
        elif any(check.status == "UNKNOWN" for check in checks):
            verdict, reason = "INCONCLUSIVE", "OBSERVATION_UNCERTAIN"
        else:
            verdict, reason = "VERIFIED", "INDEPENDENT_RECOVERY_VERIFIED"
        return base.model_copy(
            update={"invariants": invariants, "verdict": verdict, "reason": reason}
        )

    def _read(self, scope: VerificationInput):
        with self._runtime.sessions.begin() as reader:
            reader.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            at = _clock(reader)
            try:
                with reader.begin_nested():
                    result = self._observe(reader, scope)
            except (
                NoResultFound,
                SQLAlchemyError,
                CaptureUnavailable,
                AuthorizationBlocked,
                ValidationError,
                KeyError,
                ValueError,
                TypeError,
                StopIteration,
            ):
                result = VerificationEvidence(
                    scope=scope, reason="AUTHORITATIVE_OBSERVATION_UNAVAILABLE"
                )
            return at, result

    async def verify(self, scope: VerificationInput) -> VerificationRecord:
        scope = scope.model_copy(deep=True)
        first_at, first = await self._runtime._run(lambda _: self._read(scope))

        def persist(session: Session) -> VerificationRecord:
            self._runtime._task(session, scope.task_id, lock=True)
            second_at, current = self._read(scope)
            now = _clock(session)
            if not first_at <= second_at <= now or now - first_at > MAX_AGE:
                current = current.model_copy(
                    update={
                        "verdict": "INCONCLUSIVE",
                        "reason": "OBSERVATION_STALE",
                        "first_observation_digest": source_digest(
                            first.model_dump(mode="json")
                        ),
                    }
                )
            elif first != current:
                current = current.model_copy(
                    update={
                        "verdict": "INCONCLUSIVE",
                        "reason": "OBSERVATION_CHANGED_DURING_VERIFICATION",
                        "first_observation_digest": source_digest(
                            first.model_dump(mode="json")
                        ),
                    }
                )
            digest = source_digest(current.model_dump(mode="json"))
            verification_id = uuid5(scope.task_id, f"{VERIFICATION_EVENT}:{digest}")
            prior = session.get(PermissionEventRow, verification_id)
            if prior is not None:
                return self._read_record(prior, scope.task_id)
            record = VerificationRecord(
                verification_id=verification_id,
                observed_at=second_at,
                verified_at=now,
                input_digest=digest,
                evidence=current,
            )
            self._runtime._action(
                session, scope.action_node_id, scope.task_id, lock=False
            )
            self._runtime._append_claim_event(
                session,
                scope.task_id,
                scope.action_node_id,
                scope.investigation_execution_id,
                VERIFICATION_EVENT,
                verification_id,
                now,
                {
                    "actor": self._observer.model_dump(mode="json"),
                    "verification": record.model_dump(mode="json"),
                },
            )
            return record

        return await self._runtime._run(persist)

    def _read_record(
        self, row: PermissionEventRow, task_id: UUID
    ) -> VerificationRecord:
        record = VerificationRecord.model_validate_json(
            json.dumps(row.data.get("verification"))
        )
        if (
            row.kind != VERIFICATION_EVENT
            or row.task_id != task_id
            or row.data.get("actor") != self._observer.model_dump(mode="json")
            or record.verified_at != row.occurred_at
            or record.verification_id != row.event_id
            or record.evidence.scope.task_id != task_id
            or record.input_digest
            != source_digest(record.evidence.model_dump(mode="json"))
            or row.event_id
            != uuid5(task_id, f"{VERIFICATION_EVENT}:{record.input_digest}")
        ):
            raise ValueError("Invalid verification audit record")
        return record

    async def history(self, task_id: UUID) -> list[VerificationRecord]:
        def read(session: Session) -> list[VerificationRecord]:
            session.execute(text("SET TRANSACTION READ ONLY"))
            self._runtime._task(session, task_id)
            rows = session.scalars(
                select(PermissionEventRow)
                .where(
                    PermissionEventRow.task_id == task_id,
                    PermissionEventRow.kind == VERIFICATION_EVENT,
                )
                .order_by(PermissionEventRow.sequence)
            )
            return [self._read_record(row, task_id) for row in rows]

        return await self._runtime._run(read)
