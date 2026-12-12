"""Formal Host lifecycle, Trusted Confirmation Runner, and FastAPI approval app.

Stops strictly at Permit VALIDATED (`consume=False`): never mounts or invokes
Dispatcher, Sandbox write execution, or real Repair actions. Never embeds
hardcoded credentials or test-only operator identities.
"""

from __future__ import annotations

import json
import os
import secrets
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session

from agent.canary_evidence import CanaryEvidenceError, validate_canary_acknowledgements
from agent.dashboard_routes import dashboard_router
from agent.repair import (
    RepairPreparation,
    RepairPrepareRequest,
    prepare_repair,
)
from agent.repair_approval_routes import repair_approval_router
from agent.repair_authorization import (
    DEFAULT_LIMITS,
    AuthorizationLimits,
    OperatorAuthentication,
    RepairAuthorization,
)
from agent.repair_confirmation import (
    ConfirmationInput,
    revalidate_confirmed_repair,
    run_confirmation_turn,
)
from agent.repair_host_bridge import (
    ExecutionIdentities,
    PublishedRepairProposal,
    publish_prepared_proposal,
)
from agent.repair_planner import (
    DEFAULT_PLANNING_LIMITS,
    PlanningLimits,
    PlanningModel,
    PlanningOutcome,
    ProposeRepair,
    RepairPlanningScope,
    run_repair_planner,
)
from gateway.execution_lifecycle import (
    ExecutionAdapter,
    RepairExecutionDispatcher,
)
from gateway.execution_receipts import ExecutionReceiptStore
from gateway.executor import ToolExecutor
from gateway.independent_verifier import (
    IndependentExecutionVerifier,
    VerificationObserver,
)
from gateway.recovery_worker import ExecutionRecoveryWorker
from runtime.authority import (
    AuthorityDecision,
    OperationAuthority,
    OperationProposal,
    Principal,
)
from runtime.checkpoints import CheckpointStore
from runtime.confirmation_store import ConfirmationRejected
from runtime.permission_models import (
    AutonomyPolicy,
    ConfirmationIdentityBinding,
    ProposalBinding,
    Result,
    Snapshot,
)
from runtime.permissions import ConfirmationExecutionContext, PermissionRuntime
from runtime.preflight_capture import PreflightCapture
from runtime.preflight_review import EventReview
from runtime.repair_confirmation import AttestationProposal, ConfirmationBatch
from runtime.result_store import ReferenceError as RuntimeReferenceError
from runtime.service import PostgresRuntime

ConfirmationCallback = Callable[
    [ConfirmationInput], Awaitable[Sequence[AttestationProposal]]
]


@dataclass(frozen=True)
class ExecutionInfrastructure:
    """Host-wired Phase 3 execution infrastructure bundle (default consume_permit=False)."""

    checkpoints: CheckpointStore
    receipts: ExecutionReceiptStore
    dispatcher: RepairExecutionDispatcher
    recovery_worker: ExecutionRecoveryWorker
    verifier: IndependentExecutionVerifier


class HostHealthResponse(BaseModel):
    status: Literal["alive", "ready"]


@dataclass(frozen=True)
class HostPrepareOutcome:
    status: Literal["PREPARED", "CONFIRMATION_REQUIRED", "BLOCKED"]
    preparation: RepairPreparation
    published: PublishedRepairProposal | None = None
    confirmation_binding: ConfirmationIdentityBinding | None = None
    execution_authorization: Literal["NOT_GRANTED"] = "NOT_GRANTED"


class TrustedConfirmationRunner:
    """Host-registered, immutable runner binding a Confirmation Agent Principal to a ToolExecutor.

    The inner handler never receives the Runtime execution context or Principal
    and cannot declare or forge its own execution identity. All fields are
    immutable once constructed so callers cannot swap the handler or identity.
    """

    __slots__ = ("_gateway", "_handler", "_locked", "_principal", "_runner_id")

    def __init__(
        self,
        *,
        principal: Principal,
        gateway: ToolExecutor,
        handler: ConfirmationCallback,
    ) -> None:
        if principal.role != "INVESTIGATION_AGENT":
            raise ValueError(
                "TrustedConfirmationRunner requires an INVESTIGATION_AGENT principal"
            )
        if not isinstance(gateway, ToolExecutor):
            raise TypeError("TrustedConfirmationRunner requires a ToolExecutor gateway")
        if not callable(handler):
            raise TypeError("TrustedConfirmationRunner requires a callable handler")
        object.__setattr__(self, "_principal", principal)
        object.__setattr__(self, "_gateway", gateway)
        object.__setattr__(self, "_handler", handler)
        object.__setattr__(self, "_runner_id", uuid4())
        object.__setattr__(self, "_locked", True)

    @property
    def principal(self) -> Principal:
        return self._principal

    @property
    def runner_id(self) -> UUID:
        return self._runner_id

    def __setattr__(self, name: str, value: object) -> None:
        if getattr(self, "_locked", False):
            raise AttributeError(
                "TrustedConfirmationRunner is immutable after initialization"
            )
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        raise AttributeError(
            "TrustedConfirmationRunner is immutable after initialization"
        )

    async def execute(
        self,
        store: PostgresRuntime,
        batch: ConfirmationBatch,
        *,
        context: ConfirmationExecutionContext,
    ) -> None:
        """Execute one Plan B confirmation turn strictly under a Runtime-minted context."""
        if not isinstance(context, ConfirmationExecutionContext):
            raise PermissionError("CONFIRMATION_EXECUTION_CONTEXT_REQUIRED")
        if context.principal != self._principal:
            raise PermissionError("CONFIRMATION_RUNNER_PRINCIPAL_MISMATCH")
        if (
            context.task_id != batch.task_id
            or context.action_node_id != batch.action_node_id
            or context.investigation_execution_id != batch.execution_id
            or context.batch_id != batch.batch_id
            or context.batch_digest != batch.batch_digest
            or context.operation_fingerprint != batch.operation_fingerprint
            or context.source_ledger_revision != batch.source_ledger_revision
        ):
            raise PermissionError("CONFIRMATION_CONTEXT_BATCH_MISMATCH")

        async def investigate(view: ConfirmationInput) -> Sequence[AttestationProposal]:
            proposed = await self._handler(view)
            try:
                validate_canary_acknowledgements(view.batch, view.source, proposed)
            except CanaryEvidenceError as exc:
                raise ConfirmationRejected(str(exc)) from exc
            return proposed

        await run_confirmation_turn(
            store,
            batch,
            gateway=self._gateway,
            investigate=investigate,
        )


def bearer_operator_authenticator(
    tokens_by_operator: Mapping[Principal, str],
) -> OperatorAuthentication:
    """Constant-time Bearer authenticator for configured HUMAN_OPERATOR principals."""
    if not tokens_by_operator:
        raise ValueError(
            "At least one configured human operator credential is required"
        )
    entries: list[tuple[Principal, bytes]] = []
    for principal, token in tokens_by_operator.items():
        if not principal.can_approve:
            raise ValueError(
                "Operator authenticator accepts HUMAN_OPERATOR principals only"
            )
        if not isinstance(token, str) or not token.strip():
            raise ValueError("Operator credential token must be non-empty")
        entries.append((principal, f"Bearer {token}".encode()))

    async def authenticate(credential: str) -> Principal | None:
        if not credential or not credential.startswith("Bearer "):
            return None
        candidate = credential.encode()
        matched: Principal | None = None
        for principal, expected in entries:
            if secrets.compare_digest(candidate, expected):
                matched = principal
        return matched

    return authenticate


def load_operator_tokens_from_env(
    env_var: str = "FAILURELAB_OPERATOR_TOKENS_JSON",
) -> dict[Principal, str]:
    """Load operator principals and Bearer tokens from JSON environment configuration."""
    raw = os.getenv(env_var, "").strip()
    if not raw:
        raise ValueError(f"{env_var} is not configured")
    parsed = json.loads(raw)
    if not isinstance(parsed, list) or not parsed:
        raise ValueError(f"{env_var} must be a non-empty JSON list")
    tokens: dict[Principal, str] = {}
    for entry in parsed:
        if not isinstance(entry, dict):
            raise TypeError("Operator config entry must be a JSON object")
        token = entry.get("token")
        principal = Principal.model_validate_json(
            json.dumps(
                {
                    "actor_id": entry.get("actor_id"),
                    "role": entry.get("role", "HUMAN_OPERATOR"),
                    "environments": entry.get("environments"),
                }
            )
        )
        if not principal.can_approve or not isinstance(token, str) or not token.strip():
            raise ValueError(
                "Each operator entry requires HUMAN_OPERATOR and non-empty token"
            )
        tokens[principal] = token
    return tokens


class RepairHost:
    """Formal Host owning PermissionRuntime, RepairAuthorization, and Plan B bridging.

    Default main path runs with Evaluator disabled and stops at Permit VALIDATED
    (`consume=False`). Confirmation turns require a registered
    `TrustedConfirmationRunner` backed by a Runtime-minted execution context;
    arbitrary external callbacks fail closed.
    """

    _IMMUTABLE_ATTRS = frozenset(
        {
            "store",
            "authority",
            "identities",
            "trusted_sources",
            "permission",
            "authorization",
            "_confirmation_runner",
            "_confirmation_runner_id",
            "_locked",
        }
    )

    def __init__(
        self,
        *,
        store: PostgresRuntime,
        authority: OperationAuthority,
        identities: ExecutionIdentities,
        policy: AutonomyPolicy,
        verify_snapshot: Callable[[Session, Snapshot], bool],
        event_verifier: Callable[
            [Session, PreflightCapture, AuthorityDecision, datetime], EventReview
        ],
        authenticate_operator: OperatorAuthentication,
        operators: frozenset[Principal],
        trusted_sources: frozenset[tuple[str, str]],
        confirmation_runner: TrustedConfirmationRunner | None = None,
        limits: AuthorizationLimits = DEFAULT_LIMITS,
    ) -> None:
        if store.actor_id != identities.investigator.actor_id:
            raise ValueError(
                "PostgresRuntime actor_id must match trusted investigator identity"
            )
        if authority.principal != identities.repair_agent:
            raise ValueError(
                "OperationAuthority principal must match trusted repair agent identity"
            )
        if identities.human_approver not in operators:
            raise ValueError(
                "Trusted human approver identity must be included in configured operators"
            )
        if confirmation_runner is not None:
            if not isinstance(confirmation_runner, TrustedConfirmationRunner):
                raise TypeError(
                    "confirmation_runner must be a TrustedConfirmationRunner"
                )
            if confirmation_runner.principal != identities.confirmation_agent:
                raise ValueError(
                    "Trusted confirmation runner principal must match confirmation_agent identity"
                )
        object.__setattr__(self, "_locked", False)
        self.store = store
        self.authority = authority
        self.identities = identities
        self.trusted_sources = frozenset(trusted_sources)
        self._confirmation_runner = confirmation_runner
        self._confirmation_runner_id: UUID | None = (
            confirmation_runner.runner_id if confirmation_runner is not None else None
        )
        self.permission = PermissionRuntime(
            store,
            repair=authority,
            investigator=identities.investigator,
            confirmation_agent=identities.confirmation_agent,
            policy=policy,
            verify_snapshot=verify_snapshot,
            event_verifier=event_verifier,
        )
        self.authorization = RepairAuthorization(
            self.permission,
            authenticate_operator=authenticate_operator,
            operators=operators,
            executor=identities.repair_executor,
            confirmation_agent=identities.confirmation_agent,
            require_confirmation_agent=True,
            limits=limits,
        )
        object.__setattr__(self, "_locked", True)

    @property
    def confirmation_runner_id(self) -> UUID | None:
        return self._confirmation_runner_id

    def __setattr__(self, name: str, value: object) -> None:
        if getattr(self, "_locked", False) and name in self._IMMUTABLE_ATTRS:
            raise AttributeError(
                f"RepairHost.{name} is immutable after Host initialization"
            )
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if name in self._IMMUTABLE_ATTRS:
            raise AttributeError(
                f"RepairHost.{name} is immutable after Host initialization"
            )
        object.__delattr__(self, name)

    def _resolve_confirmation_runner(self) -> TrustedConfirmationRunner:
        active = self._confirmation_runner
        if not isinstance(active, TrustedConfirmationRunner):
            raise PermissionError("TRUSTED_CONFIRMATION_RUNNER_REQUIRED")
        if (
            self._confirmation_runner_id is None
            or active.runner_id != self._confirmation_runner_id
        ):
            raise PermissionError("CONFIRMATION_RUNNER_IDENTITY_MISMATCH")
        if active.principal != self.identities.confirmation_agent:
            raise PermissionError("CONFIRMATION_RUNNER_PRINCIPAL_MISMATCH")
        return active

    async def check_ready(self) -> bool:
        def ping(session: Session) -> bool:
            return session.execute(text("SELECT 1")).scalar() == 1

        try:
            return await self.store._run(ping)
        except Exception:  # noqa: BLE001 - health check converts DB faults to 503
            return False

    async def scope_from_completed_investigation(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        investigation_execution_id: UUID,
    ) -> RepairPlanningScope:
        """Derive a pinned RepairPlanningScope directly from a completed Investigation."""
        source = await self.store.read_repair_source(
            task_id=task_id,
            action_node_id=action_node_id,
            execution_id=investigation_execution_id,
        )
        execution = source.execution
        if (
            execution is None
            or execution.execution_id != investigation_execution_id
            or execution.execution_id != source.action.latest_execution_id
            or execution.execution_status != "SUCCEEDED"
            or execution.end_reason != "COMPLETED"
            or execution.completed_at is None
        ):
            raise RuntimeReferenceError("Completed Investigation execution required")
        report = next(
            (
                artifact
                for artifact in source.artifacts
                if str(artifact.artifact_id) in execution.output_refs
                and artifact.artifact_id not in source.invalid_artifact_ids
                and artifact.execution_id == execution.execution_id
                and artifact.artifact_type == "CONCLUSION"
                and artifact.producer_kind == "AGENT"
                and isinstance(artifact.content, dict)
                and artifact.content.get("scope") == "READ_ONLY_DIAGNOSIS"
            ),
            None,
        )
        if report is None:
            raise RuntimeReferenceError(
                "Completed Investigation report artifact required"
            )
        return RepairPlanningScope(
            task_id=task_id,
            action_node_id=action_node_id,
            investigation_execution_id=investigation_execution_id,
            ledger_revision=source.ledger.revision,
            report_artifact_id=report.artifact_id,
        )

    async def run_confirmation(
        self,
        batch: ConfirmationBatch,
    ) -> ConfirmationIdentityBinding:
        """Trusted Confirmation Agent entry point using only the Host-registered Runner."""
        active = self._resolve_confirmation_runner()
        ctx = await self.permission.open_confirmation_context(
            batch.task_id,
            batch.batch_id,
            principal=active.principal,
        )
        try:
            await active.execute(self.store, batch, context=ctx)
            return await self.permission.bind_confirmation_turn(
                batch.task_id,
                batch.batch_id,
                execution_context=ctx,
            )
        finally:
            self.permission.close_confirmation_context(ctx)

    async def plan_repair(
        self,
        scope: RepairPlanningScope,
        model: PlanningModel,
        *,
        limits: PlanningLimits = DEFAULT_PLANNING_LIMITS,
    ) -> PlanningOutcome:
        """Formal Host Planner entry point wired to publish_prepared_proposal()."""
        handler = None
        if self._confirmation_runner is not None:
            self._resolve_confirmation_runner()

            async def handle_confirmation(batch: ConfirmationBatch) -> None:
                await self.run_confirmation(batch)

            handler = handle_confirmation

        return await run_repair_planner(
            self.store,
            self.authority,
            scope,
            model,
            trusted_sources=self.trusted_sources,
            limits=limits,
            permission=self.permission,
            confirmation_handler=handler,
        )

    async def plan_from_completed_investigation(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        investigation_execution_id: UUID,
        model: PlanningModel,
        limits: PlanningLimits = DEFAULT_PLANNING_LIMITS,
    ) -> PlanningOutcome:
        """Bridge a completed Investigation directly into formal RepairPlanning and Bridge."""
        scope = await self.scope_from_completed_investigation(
            task_id=task_id,
            action_node_id=action_node_id,
            investigation_execution_id=investigation_execution_id,
        )
        return await self.plan_repair(
            scope,
            model,
            limits=limits,
        )

    async def prepare_and_publish(
        self,
        request: RepairPrepareRequest,
        *,
        draft: ProposeRepair | None = None,
        timeout_seconds: float = 30.0,
    ) -> HostPrepareOutcome:
        """Formal deterministic Host Prepare -> optional Confirmation -> Proposal Bridge path."""
        active_runner: TrustedConfirmationRunner | None = (
            self._resolve_confirmation_runner()
            if self._confirmation_runner is not None
            else None
        )
        preparation = await prepare_repair(
            self.store,
            self.authority,
            request,
            trusted_sources=self.trusted_sources,
        )
        confirmation_batch_id: UUID | None = None
        confirmation_binding: ConfirmationIdentityBinding | None = None
        if (
            preparation.preparation_result == "CONFIRMATION_REQUIRED"
            and preparation.confirmation_batch is not None
            and active_runner is not None
        ):
            batch = preparation.confirmation_batch
            confirmation_binding = await self.run_confirmation(batch)
            updated_source = await self.store.read_repair_source(
                task_id=request.task_id,
                action_node_id=request.action_node_id,
                execution_id=request.investigation_execution_id,
            )
            reval_request = request.model_copy(
                update={"ledger_revision": updated_source.ledger.revision}
            )
            preparation = await revalidate_confirmed_repair(
                self.store,
                self.authority,
                reval_request,
                batch_id=batch.batch_id,
                trusted_sources=self.trusted_sources,
            )
            confirmation_batch_id = batch.batch_id
        if preparation.preparation_result != "PREPARED" or preparation.blockers:
            return HostPrepareOutcome(
                status=preparation.preparation_result,
                preparation=preparation,
                published=None,
                confirmation_binding=confirmation_binding,
            )
        published = await publish_prepared_proposal(
            self.store,
            self.authority,
            self.permission,
            preparation,
            trusted_sources=self.trusted_sources,
            confirmation_batch_id=confirmation_batch_id,
            draft=draft,
            draft_mode="STRICT",
            publish_snapshot=True,
            timeout_seconds=timeout_seconds,
        )
        return HostPrepareOutcome(
            status="PREPARED",
            preparation=published.proposal.preparation,
            published=published,
            confirmation_binding=confirmation_binding,
        )

    async def authorize_autonomous(
        self, task_id: UUID, proposal_id: UUID, proposal_version: str
    ) -> Result:
        return await self.authorization.authorize_autonomous(
            task_id,
            ProposalBinding(proposal_id=proposal_id, version=proposal_version),
            principal=self.permission._system,
        )

    async def issue_permit(self, task_id: UUID, grant_id: UUID) -> Result:
        """Issue an ExecutionPermit bound strictly to the trusted Repair Executor principal."""
        return await self.authorization.issue_permit(
            task_id, grant_id, principal=self.identities.repair_executor
        )

    async def validate_permit(
        self,
        task_id: UUID,
        permit_id: UUID,
        execution_id: UUID,
        operation: OperationProposal,
    ) -> Result:
        """Validate a Permit without consuming or executing Repair (`consume=False`)."""
        return await self.authorization.check_permit(
            task_id,
            permit_id,
            execution_id,
            operation,
            principal=self.identities.repair_executor,
            consume=False,
        )

    def create_execution_infrastructure(
        self,
        *,
        adapter: ExecutionAdapter,
        observer: VerificationObserver,
        verifier: Principal,
        worker_id: str = "recovery-worker-1",
        consume_permit: bool = False,
        max_retries: int = 2,
        lease_seconds: int = 30,
    ) -> ExecutionInfrastructure:
        """Assemble Phase 3 execution infrastructure bound to this Host's authorization chain."""
        checkpoints = CheckpointStore(self.store)
        receipts = ExecutionReceiptStore(self.store)
        dispatcher = RepairExecutionDispatcher(
            authorization=self.authorization,
            checkpoints=checkpoints,
            receipts=receipts,
            adapter=adapter,
            consume_permit=consume_permit,
            lease_seconds=lease_seconds,
        )
        recovery_worker = ExecutionRecoveryWorker(
            worker_id=worker_id,
            authorization=self.authorization,
            checkpoints=checkpoints,
            receipts=receipts,
            adapter=adapter,
            dispatcher=dispatcher,
            principal=self.identities.repair_executor,
            max_retries=max_retries,
            lease_seconds=lease_seconds,
        )
        independent_verifier = IndependentExecutionVerifier(
            authorization=self.authorization,
            checkpoints=checkpoints,
            receipts=receipts,
            observer=observer,
            verifier=verifier,
            lease_seconds=lease_seconds,
        )
        return ExecutionInfrastructure(
            checkpoints=checkpoints,
            receipts=receipts,
            dispatcher=dispatcher,
            recovery_worker=recovery_worker,
            verifier=independent_verifier,
        )

    def create_app(self) -> FastAPI:
        return create_host_app(self)


def create_host_app(host: RepairHost, *, lifespan=None) -> FastAPI:
    """Create the formal Host FastAPI application with the human approval router mounted."""
    app = FastAPI(title="Agent FailureLab Host", lifespan=lifespan)
    app.state.repair_host = host
    app.include_router(repair_approval_router(host.authorization))
    app.include_router(
        dashboard_router(
            host.store,
            host.authorization,
            proposal_seconds=host.authorization._limits.proposal_seconds,
        )
    )

    @app.get("/health/live")
    async def liveness() -> HostHealthResponse:
        return HostHealthResponse(status="alive")

    @app.get("/health/ready", responses={503: {"description": "Database unavailable"}})
    async def readiness() -> HostHealthResponse:
        if not await host.check_ready():
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database unavailable",
            )
        return HostHealthResponse(status="ready")

    return app
