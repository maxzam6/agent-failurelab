"""Trusted Gateway admission. Accept an intent without dispatching a Sandbox write."""

import json
from typing import Annotated, Literal
from uuid import UUID, uuid5

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationError,
)
from sqlalchemy import text
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from sqlalchemy.orm import Session

from agent.repair_authorization import RepairAuthorization
from gateway.contracts import OperationBinding
from runtime.authority import EffectContract, OperationProposal, Principal
from runtime.models import PermissionEventRow
from runtime.permission_models import ProposalBinding, Result
from runtime.permissions import _Transaction
from runtime.read_receipt import Digest, source_digest

HANDOFF_EVENT = "GATEWAY_EXECUTION_ACCEPTED"
DENIAL_EVENT = "GATEWAY_WRITE_REJECTED"
MAX_REQUEST_BYTES = 32_768


class GatewayWriteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    permit_id: UUID | None = None
    execution_id: UUID
    action_id: Annotated[str, Field(min_length=1, max_length=300, pattern=r"^\S+$")]
    operation: OperationProposal
    effect_contract: EffectContract


class ExecutionHandoff(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    handoff_id: UUID
    task_id: UUID
    execution_id: UUID
    permit_id: UUID
    grant_id: UUID
    proposal: ProposalBinding
    action_id: str
    operation: OperationProposal
    effect_contract: EffectContract
    normalized_request_digest: Digest
    operation_binding: OperationBinding
    received_at: AwareDatetime
    authorization_result: Literal["PERMIT_CONSUMED"] = "PERMIT_CONSUMED"
    dispatch_state: Literal["PENDING_DISPATCH"] = "PENDING_DISPATCH"


class GatewayWriteResult(Result):
    handoff: ExecutionHandoff | None = None


def _unique_object(items: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    fields = dict(items)
    if len(fields) != len(items):
        raise ValueError("Duplicate request field")
    return fields


def _parse(request: object) -> GatewayWriteRequest:
    if isinstance(request, GatewayWriteRequest):
        request = request.model_dump(mode="json")
    raw = request if isinstance(request, str) else json.dumps(request, allow_nan=False)
    if len(raw.encode("utf-8")) > MAX_REQUEST_BYTES:
        raise ValueError("Gateway request too large")
    fields = json.loads(raw, object_pairs_hook=_unique_object)
    # Strict JSON mode accepts serialized UUIDs and rejects nested aliases and coercion.
    return GatewayWriteRequest.model_validate_json(json.dumps(fields, allow_nan=False))


def _handoff_id(execution_id: UUID) -> UUID:
    return uuid5(execution_id, "gateway-execution-handoff-v1")


class AuthorizedWriteGateway:
    """Host-bound write admission. No transport, writer credentials, or tool registration."""

    def __init__(
        self, authorization: RepairAuthorization, *, executor: Principal
    ) -> None:
        authorization._execution_actor(executor)
        self._authorization = authorization
        self._executor = executor

    @staticmethod
    def _deny(
        tx: _Transaction, reason: str, request: GatewayWriteRequest | None
    ) -> GatewayWriteResult:
        # Record only validated IDs and fixed reason codes. Never persist rejected parameters.
        tx.emit(
            DENIAL_EVENT,
            reason=reason,
            permit_id=request.permit_id if request else None,
            execution_id=request.execution_id if request else None,
        )
        return GatewayWriteResult(
            outcome="REJECTED",
            reason=reason,
            boundary_version=tx.state.boundary_version,
            clock_sample_id=tx.clock_sample.id,
        )

    def _read_event(
        self, row: PermissionEventRow | None, task_id: UUID
    ) -> ExecutionHandoff | None:
        if (
            row is None
            or row.task_id != task_id
            or row.kind != HANDOFF_EVENT
            or row.data.get("actor") != self._executor.model_dump(mode="json")
        ):
            return None
        try:
            handoff = ExecutionHandoff.model_validate_json(
                json.dumps(row.data.get("handoff"))
            )
        except ValidationError:
            return None
        if (
            handoff.task_id != task_id
            or handoff.handoff_id != row.event_id
            or handoff.handoff_id != _handoff_id(handoff.execution_id)
            or handoff.operation_binding.operation_id != handoff.execution_id
            or handoff.received_at != row.occurred_at
        ):
            return None
        return handoff

    def _admit(
        self, tx: _Transaction, request: GatewayWriteRequest
    ) -> GatewayWriteResult:
        if request.permit_id is None:
            return self._deny(tx, "EXECUTION_PERMIT_REQUIRED", request)
        permit = tx.state.execution_permits.get(request.permit_id)
        if permit is None or permit.task_id != tx.task:
            return self._deny(tx, "EXECUTION_PERMIT_NOT_FOUND", request)
        if request.execution_id != permit.execution_id:
            return self._deny(tx, "EXECUTION_ID_MISMATCH", request)
        if (
            request.action_id != permit.action_id
            or request.operation.operation != permit.operation.operation
        ):
            return self._deny(tx, "ACTION_MISMATCH", request)
        if request.operation.target != permit.operation.target:
            return self._deny(tx, "TARGET_RESOURCE_MISMATCH", request)
        # JSON digests distinguish bool, integer and float even where Python equality does not.
        if source_digest(request.operation.model_dump(mode="json")) != source_digest(
            permit.operation.model_dump(mode="json")
        ):
            return self._deny(tx, "OPERATION_PARAMETERS_MISMATCH", request)
        if source_digest(
            request.effect_contract.model_dump(mode="json")
        ) != source_digest(permit.effect_contract.model_dump(mode="json")):
            return self._deny(tx, "EFFECT_CONTRACT_MISMATCH", request)

        digest = source_digest(request.model_dump(mode="json"))
        handoff_id = _handoff_id(permit.execution_id)
        recorded = tx.session.get(PermissionEventRow, handoff_id)
        if recorded is not None:
            previous = self._read_event(recorded, tx.task)
            if (
                previous is None
                or previous.normalized_request_digest != digest
                or previous.permit_id != permit.permit_id
                or previous.grant_id != permit.grant_id
                or previous.proposal != permit.binding
                or permit.status != "CONSUMED"
            ):
                return self._deny(tx, "EXECUTION_REQUEST_CONFLICT", request)
            # This acknowledges an existing row. It never grants another dispatch.
            return GatewayWriteResult(
                outcome="APPROVED",
                reason="GATEWAY_HANDOFF_ALREADY_ACCEPTED",
                boundary_version=tx.state.boundary_version,
                handoff=previous,
                grant_id=previous.grant_id,
                replayed=True,
            )

        result = self._authorization._check_permit_in_transaction(
            tx,
            permit.permit_id,
            permit.execution_id,
            request.operation,
            principal=self._executor,
            consume=True,
        )
        if result.outcome != "APPROVED":
            return self._deny(tx, result.reason, request)
        # The Permission transaction owns both the consumption and this journal row.
        grant = tx.state.grants[permit.grant_id]
        handoff = ExecutionHandoff(
            handoff_id=handoff_id,
            task_id=tx.task,
            execution_id=permit.execution_id,
            permit_id=permit.permit_id,
            grant_id=grant.grant_id,
            proposal=permit.binding,
            action_id=permit.action_id,
            operation=permit.operation,
            effect_contract=permit.effect_contract,
            normalized_request_digest=digest,
            received_at=tx.now,
            operation_binding=OperationBinding(
                operation_id=permit.execution_id,
                idempotency_key=str(permit.execution_id),
                payload_hash=grant.fingerprint,
                dispatch_deadline=permit.expires_at,
            ),
        )
        tx.emit(
            HANDOFF_EVENT, event_id=handoff_id, handoff=handoff.model_dump(mode="json")
        )
        return GatewayWriteResult(
            outcome="APPROVED",
            reason="GATEWAY_HANDOFF_ACCEPTED",
            boundary_version=tx.state.boundary_version,
            handoff=handoff,
            grant_id=grant.grant_id,
            clock_sample_id=tx.clock_sample.id,
        )

    async def admit(self, task_id: UUID, value: object) -> GatewayWriteResult:
        try:
            request = _parse(value)
        except (TypeError, ValueError, RecursionError):
            request = None

        def work(tx: _Transaction) -> GatewayWriteResult:
            if request is None:
                return self._deny(tx, "INVALID_GATEWAY_WRITE_REQUEST", None)
            return self._admit(tx, request)

        try:
            result = await self._authorization._permit_transaction(
                task_id,
                request.permit_id if request else None,
                principal=self._executor,
                work=work,
            )
        except (PermissionError, NoResultFound):
            return GatewayWriteResult(
                outcome="REJECTED",
                reason="GATEWAY_TASK_UNAVAILABLE",
                boundary_version=0,
            )
        except SQLAlchemyError:
            # A lost commit acknowledgement is resolved by querying/retrying the same ID.
            return GatewayWriteResult(
                outcome="REJECTED",
                reason="GATEWAY_HANDOFF_UNCONFIRMED",
                boundary_version=0,
            )
        return (
            result
            if isinstance(result, GatewayWriteResult)
            else GatewayWriteResult.model_validate(result.model_dump())
        )

    async def query(self, task_id: UUID, execution_id: UUID) -> ExecutionHandoff | None:
        """Read a recorded intent by scoped execution ID without granting dispatch."""
        runtime = self._authorization._permission._runtime

        def work(session: Session) -> ExecutionHandoff | None:
            session.execute(text("SET TRANSACTION READ ONLY"))
            runtime._task(session, task_id)
            return self._read_event(
                session.get(PermissionEventRow, _handoff_id(execution_id)), task_id
            )

        return await runtime._run(work)
