"""Real isolated PostgreSQL Sandbox ExecutionAdapter and VerificationObserver for Phase 4.

Bridges Phase 3's RepairExecutionDispatcher (`consume_permit=True`) and
IndependentExecutionVerifier to the existing isolated PostgreSQL Sandbox
(`sandbox.operation_storage`, `sandbox.simulation`, `sandbox.verification_observer`)
without bypassing authorization, weakening isolation, or modifying frozen Plan B
or Phase 2.2 authorization modules.
"""

from __future__ import annotations

import json
import re
from datetime import timedelta
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Engine, select, text
from sqlalchemy.orm import Session

from gateway.execution_lifecycle import DispatchIntent, ExternalExecutionOutcome
from gateway.execution_receipts import ExternalAuthorityResult
from gateway.independent_verifier import ObservationResponse
from runtime.authority import OperationProposal, Principal
from runtime.models import ExecutionCheckpointRow, PermissionStateRow
from runtime.permission_models import PermissionState
from runtime.preflight_capture import PreflightCapture
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
    read_canary,
)
from sandbox.events import DEPLOYMENT
from sandbox.execution_evidence import CanaryReceipt, CommittedReceipt, NoEffectReceipt
from sandbox.models import (
    change_events,
    deployments,
    sandbox_fixture,
    services,
)
from sandbox.operation_storage import (
    OperationRejected,
    _clock,
    _finish_reserved,
    _operation,
    _reserve_operation,
)
from sandbox.operations import CanaryOperationRequest, OperationRequest
from sandbox.scenario import CONSUMER
from sandbox.simulation import tick
from sandbox.verification_observer import observe as observe_sandbox

ISOLATED_DB_PATTERN = re.compile(r"^(af_test_[0-9a-f]{32}|af_sandbox_[0-9a-z_]{8,48})$")


def is_isolated_sandbox_engine(bind: object) -> bool:
    """Confirm the PostgreSQL target is strictly a local isolated Sandbox database."""
    if not isinstance(bind, Engine):
        return False
    url = bind.url
    return (
        url.drivername == "postgresql+psycopg"
        and url.host in {"127.0.0.1", "localhost"}
        and ISOLATED_DB_PATTERN.fullmatch(url.database or "") is not None
        and not url.query
    )


class SandboxExecutionAdapter:
    """Real isolated PostgreSQL Sandbox writer implementing Phase 3 ExecutionAdapter."""

    def __init__(
        self,
        runtime: PostgresRuntime,
        *,
        post_commit_ticks: int = 3,
        system_name: str = "isolated-postgresql-sandbox",
    ) -> None:
        if type(post_commit_ticks) is not int or not 0 <= post_commit_ticks <= 20:
            raise ValueError("post_commit_ticks must be an integer from 0 to 20")
        self._runtime = runtime
        self._post_commit_ticks = post_commit_ticks
        self.system_name = system_name
        self.execute_calls: int = 0
        self.inspect_calls: int = 0

    def _build_operation_request(
        self, session: Session, intent: DispatchIntent
    ) -> OperationRequest | CanaryOperationRequest:
        target = intent.operation.target
        fixture_env = session.scalar(select(sandbox_fixture.c.environment_id))
        target_key = (target.resource_type, target.resource_id)
        rollback = (
            target_key == DEPLOYMENT[:2] and intent.operation.operation == ROLLBACK
        )
        canary = target_key == CANARY_STATE[:2] and intent.operation.operation in (
            RESTORE_CANARY_COLLECTION,
            PAUSE_CANARY_COLLECTION,
        )
        if fixture_env != target.environment_id or not (rollback or canary):
            raise ValueError("SANDBOX_OPERATION_OUT_OF_SCOPE")

        state_row = session.get(PermissionStateRow, intent.task_id)
        if state_row is None:
            raise ValueError("PERMISSION_STATE_NOT_FOUND")
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        permit = perm_state.execution_permits.get(intent.permit_id)
        if permit is None or permit.execution_id != intent.execution_id:
            raise ValueError("PERMIT_NOT_FOUND")
        if canary and (
            permit.status != "CONSUMED"
            or permit.approval_id is not None
            or permit.policy_decision_id is None
            or permit.operation != intent.operation
        ):
            raise ValueError("CONSUMED_AUTONOMOUS_PERMIT_REQUIRED")
        if canary:
            checkpoint = session.get(ExecutionCheckpointRow, intent.checkpoint_id)
            if (
                checkpoint is None
                or checkpoint.stage != "EXECUTING"
                or checkpoint.task_id != intent.task_id
                or checkpoint.permit_id != permit.permit_id
                or checkpoint.execution_id != intent.execution_id
                or checkpoint.attempt_id != intent.attempt_id
                or checkpoint.operation_fingerprint != intent.operation_fingerprint
            ):
                raise ValueError("ACTIVE_AUTONOMOUS_DISPATCH_REQUIRED")

        now = _clock(session)
        # Prefer the Permit's exact deadline when aligned with the DB clock; fail closed if expired.
        deadline = permit.expires_at
        if deadline > now + timedelta(minutes=15):
            raise ValueError("DEADLINE_OUT_OF_BOUNDS")

        model = CanaryOperationRequest if canary else OperationRequest
        request = model.model_validate(
            {
                **intent.operation.parameters,
                "environment_id": target.environment_id,
                "resource_id": target.resource_id,
                "action": intent.operation.operation,
                "operation_id": intent.execution_id,
                "attempt_id": intent.attempt_id,
                "idempotency_key": str(intent.execution_id),
                "payload_hash": intent.operation_fingerprint,
                "deadline": deadline,
            }
        )
        if request.payload_hash != request.business().fingerprint() or (
            isinstance(request, OperationRequest)
            and (
                request.expected_current_version != "v2"
                or request.target_version != "v1"
            )
        ):
            raise ValueError("SANDBOX_OPERATION_BINDING_MISMATCH")
        return request

    async def execute(self, intent: DispatchIntent) -> ExternalExecutionOutcome:
        """Execute a real controlled Consumer v2 -> v1 rollback in the isolated Sandbox."""
        self.execute_calls += 1

        def work(session: Session) -> ExternalExecutionOutcome:
            if not is_isolated_sandbox_engine(session.get_bind()):
                raise PermissionError("ISOLATED_SANDBOX_DATABASE_REQUIRED")
            request = self._build_operation_request(session, intent)
            now = _clock(session)
            try:
                reserved = _reserve_operation(session, request)
            except OperationRejected as exc:
                if exc.reason == "OPERATION_BINDING_CONFLICT":
                    return ExternalExecutionOutcome(
                        outcome_status="UNKNOWN_OUTCOME",
                        external_authority=ExternalAuthorityResult.build(
                            system_name=self.system_name,
                            external_operation_id=str(intent.execution_id),
                            authority_status="STATE_MISMATCH",
                            observed_state={},
                            raw_response={
                                "error": exc.reason,
                                "status_code": exc.status_code,
                            },
                            recorded_at=now,
                            simulated=False,
                        ),
                        unknown_outcome=True,
                        reason=exc.reason,
                    )
                return ExternalExecutionOutcome(
                    outcome_status="FAILED",
                    external_authority=ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(intent.execution_id),
                        authority_status="FAILED",
                        observed_state={},
                        raw_response={
                            "error": exc.reason,
                            "status_code": exc.status_code,
                        },
                        recorded_at=now,
                        simulated=False,
                    ),
                    reason=exc.reason,
                )

            if reserved:
                committed = _finish_reserved(session, request)
                if (
                    committed
                    and isinstance(request, OperationRequest)
                    and self._post_commit_ticks > 0
                ):
                    for _ in range(self._post_commit_ticks):
                        tick(session)

            row = _operation(session, request.operation_id)
            finished_at = _clock(session)
            if row is None or row["receipt"] is None:
                return ExternalExecutionOutcome(
                    outcome_status="UNKNOWN_OUTCOME",
                    external_authority=ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(request.operation_id),
                        authority_status="UNKNOWN",
                        observed_state={},
                        raw_response={"state": row["state"] if row else None},
                        recorded_at=finished_at,
                        simulated=False,
                    ),
                    unknown_outcome=True,
                    reason="SANDBOX_RECEIPT_MISSING",
                )

            receipt_data = dict(row["receipt"])
            if row["state"] == "COMMITTED":
                receipt_type = (
                    CanaryReceipt
                    if isinstance(request, CanaryOperationRequest)
                    else CommittedReceipt
                )
                parsed = receipt_type.model_validate(receipt_data)
                return ExternalExecutionOutcome(
                    outcome_status="SUCCEEDED",
                    external_authority=ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(request.operation_id),
                        authority_status="COMMITTED",
                        observed_state=parsed.after.model_dump(mode="json"),
                        raw_response=receipt_data,
                        recorded_at=parsed.committed_at,
                        simulated=False,
                    ),
                    reason=(
                        {
                            RESTORE_CANARY_COLLECTION: "SANDBOX_CANARY_RESTORED",
                            PAUSE_CANARY_COLLECTION: "SANDBOX_CANARY_PAUSED",
                            ROLLBACK: "SANDBOX_ROLLBACK_COMMITTED",
                        }[request.action]
                    ),
                )
            if row["state"] == "CLOSED_NO_EFFECT":
                closed = NoEffectReceipt.model_validate(receipt_data)
                return ExternalExecutionOutcome(
                    outcome_status="FAILED",
                    external_authority=ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(request.operation_id),
                        authority_status="FAILED",
                        observed_state={},
                        raw_response=receipt_data,
                        recorded_at=closed.closed_at,
                        simulated=False,
                    ),
                    reason=closed.reason,
                )
            return ExternalExecutionOutcome(
                outcome_status="UNKNOWN_OUTCOME",
                external_authority=ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(request.operation_id),
                    authority_status="UNKNOWN",
                    observed_state={},
                    raw_response={"state": row["state"], "receipt": receipt_data},
                    recorded_at=finished_at,
                    simulated=False,
                ),
                unknown_outcome=True,
                reason=f"SANDBOX_UNEXPECTED_STATE:{row['state']}",
            )

        return await self._runtime._run(work)

    async def inspect(
        self,
        *,
        execution_id: UUID,
        operation_fingerprint: str,
        target_environment_id: str,
    ) -> ExternalAuthorityResult:
        """Authoritatively inspect `sandbox.operations` and deployment state."""
        self.inspect_calls += 1

        def work(session: Session) -> ExternalAuthorityResult:
            session.execute(text("SET TRANSACTION READ ONLY"))
            if not is_isolated_sandbox_engine(session.get_bind()):
                raise PermissionError("ISOLATED_SANDBOX_DATABASE_REQUIRED")
            now = _clock(session)
            fixture_env = session.scalar(select(sandbox_fixture.c.environment_id))
            if fixture_env != target_environment_id:
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="STATE_MISMATCH",
                    observed_state={"environment_id": fixture_env},
                    raw_response={"expected_environment_id": target_environment_id},
                    recorded_at=now,
                    simulated=False,
                )

            row = _operation(session, execution_id)
            if (row is None and read_canary(session) is not None) or (
                row is not None
                and row["request"].get("action")
                in (RESTORE_CANARY_COLLECTION, PAUSE_CANARY_COLLECTION)
            ):
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="UNKNOWN",
                    observed_state={},
                    raw_response={
                        "reason": "AUTONOMOUS_OPERATION_REQUIRES_MANUAL_RECONCILIATION"
                    },
                    recorded_at=now,
                    simulated=False,
                )
            if row is None:
                service = (
                    session.execute(
                        select(services).where(services.c.service_id == CONSUMER)
                    )
                    .mappings()
                    .one_or_none()
                )
                active_deps = list(
                    session.scalars(
                        select(deployments.c.deployment_id)
                        .where(
                            deployments.c.service_id == CONSUMER,
                            deployments.c.status == "ACTIVE",
                        )
                        .order_by(deployments.c.deployment_id)
                    ).all()
                )
                linked_events = session.execute(
                    select(change_events.c.event_id).where(
                        change_events.c.operation_id == execution_id
                    )
                ).all()
                if (
                    not linked_events
                    and service is not None
                    and service["current_deployment_id"] == "consumer-v2"
                    and active_deps == ["consumer-v2"]
                ):
                    return ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(execution_id),
                        authority_status="NOT_FOUND",
                        observed_state={
                            "deployment_id": service["current_deployment_id"],
                            "generation": service["generation"],
                        },
                        raw_response={"found": False},
                        recorded_at=now,
                        simulated=False,
                    )
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="STATE_MISMATCH",
                    observed_state={
                        "active_deployments": active_deps,
                        "current_deployment_id": service["current_deployment_id"]
                        if service
                        else None,
                    },
                    raw_response={
                        "found": False,
                        "linked_event_count": len(linked_events),
                    },
                    recorded_at=now,
                    simulated=False,
                )

            req_data = dict(row["request"] or {})
            if (
                row["payload_hash"] != operation_fingerprint
                or req_data.get("environment_id") != target_environment_id
                or row["idempotency_key"] != str(execution_id)
            ):
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="STATE_MISMATCH",
                    observed_state={},
                    raw_response={"binding_mismatch": True, "state": row["state"]},
                    recorded_at=now,
                    simulated=False,
                )

            receipt_data = dict(row["receipt"]) if row["receipt"] is not None else {}
            if row["state"] == "COMMITTED":
                try:
                    parsed = CommittedReceipt.model_validate(receipt_data)
                except ValidationError:
                    return ExternalAuthorityResult.build(
                        system_name=self.system_name,
                        external_operation_id=str(execution_id),
                        authority_status="UNKNOWN",
                        observed_state={},
                        raw_response={"error": "INVALID_COMMITTED_RECEIPT"},
                        recorded_at=now,
                        simulated=False,
                    )
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="COMMITTED",
                    observed_state=parsed.after.model_dump(mode="json"),
                    raw_response=receipt_data,
                    recorded_at=parsed.committed_at,
                    simulated=False,
                )
            if row["state"] == "CLOSED_NO_EFFECT":
                return ExternalAuthorityResult.build(
                    system_name=self.system_name,
                    external_operation_id=str(execution_id),
                    authority_status="FAILED",
                    observed_state={},
                    raw_response=receipt_data,
                    recorded_at=now,
                    simulated=False,
                )
            return ExternalAuthorityResult.build(
                system_name=self.system_name,
                external_operation_id=str(execution_id),
                authority_status="UNKNOWN",
                observed_state={},
                raw_response={"state": row["state"]},
                recorded_at=now,
                simulated=False,
            )

        return await self._runtime._run(work)


class SandboxVerificationObserver:
    """Read-only MVCC observer reading actual isolated Sandbox state for Independent Verification."""

    def __init__(self, runtime: PostgresRuntime) -> None:
        self._runtime = runtime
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

        def work(session: Session) -> ObservationResponse:
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            if not is_isolated_sandbox_engine(session.get_bind()):
                raise PermissionError("ISOLATED_SANDBOX_DATABASE_REQUIRED")
            obs = observe_sandbox(session, capture, execution_id, operation.parameters)
            return ObservationResponse(observation=obs, simulated=False)

        return await self._runtime._run(work)
