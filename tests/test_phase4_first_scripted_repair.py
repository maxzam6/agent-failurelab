"""Phase 4 First Scripted Repair integration tests against isolated PostgreSQL 17.11 Sandbox.

Tests real isolated Sandbox writes (`Consumer v2 -> v1`, `consume_permit=True`,
`SandboxExecutionAdapter`, `SandboxVerificationObserver`, `LIVE_VERIFIED`).
Note: These are automated isolated test-suite runs using a test operator token;
they are distinct from Max's real manual approval in the live R2 Sandbox run.

Covers the 6 required Phase 4 integration cases:
1. Full approval -> Permit consumed once -> real Sandbox v2->v1 -> LIVE_VERIFIED.
2. Unapproved proposal cannot execute (sandbox.operations == 0, still v2).
3. Permit can only be consumed once (duplicate dispatch & reuse rejected).
4. Crash after Permit consumption / before Sandbox write recovers via SAFE_RETRY -> LIVE_VERIFIED.
5. Executor vs Verifier strict identity isolation on real Sandbox.
6. Actual Sandbox state failing postconditions CANNOT reach VERIFIED (despite Executor SUCCEEDED).
"""

from __future__ import annotations

import json
from datetime import timedelta
from uuid import UUID

import httpx
import pytest
from sqlalchemy import func, select
from test_phase22_security_closure import OP_HEADER, _configure_host_env, _setup_case

from agent.main import HostSettings, create_application
from agent.repair_host import ExecutionInfrastructure, RepairHost
from gateway.execution_lifecycle import SimulatedProcessCrash
from gateway.independent_verifier import IndependentExecutionVerifier
from gateway.sandbox_adapter import SandboxExecutionAdapter, SandboxVerificationObserver
from runtime.authority import Principal
from runtime.models import (
    ExecutionCheckpointRow,
    PermissionEventRow,
    PermissionStateRow,
)
from runtime.permission_models import AuthorizationResult, PermissionState
from sandbox.models import deployments, operations, services
from sandbox.scenario import CONSUMER

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


def _sandbox_snapshot(database) -> tuple[str, int, list[str], int]:
    with database[1].begin() as session:
        svc = (
            session.execute(
                select(services.c.current_deployment_id, services.c.generation).where(
                    services.c.service_id == CONSUMER
                )
            )
            .mappings()
            .one()
        )
        active = list(
            session.scalars(
                select(deployments.c.deployment_id)
                .where(
                    deployments.c.service_id == CONSUMER,
                    deployments.c.status == "ACTIVE",
                )
                .order_by(deployments.c.deployment_id)
            ).all()
        )
        op_count = session.execute(
            select(func.count()).select_from(operations)
        ).scalar_one()
        return svc["current_deployment_id"], svc["generation"], active, op_count


def _permit_stats(database, task_id: UUID) -> tuple[int, int]:
    with database[1].begin() as session:
        consumed = session.execute(
            select(func.count())
            .select_from(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == task_id,
                PermissionEventRow.kind == "EXECUTION_PERMIT_CONSUMED",
            )
        ).scalar_one()
        state_row = session.get(PermissionStateRow, task_id)
        assert state_row is not None
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        max_used = max((g.used for g in perm_state.grants.values()), default=0)
        return consumed, max_used


class _CrashOnceBeforeSandboxWriteAdapter(SandboxExecutionAdapter):
    """Wraps real SandboxExecutionAdapter to inject one crash before the first Sandbox write."""

    def __init__(self, runtime, *, post_commit_ticks: int = 3) -> None:
        super().__init__(runtime, post_commit_ticks=post_commit_ticks)
        self._crashed_once = False

    async def execute(self, intent):
        if not self._crashed_once:
            self._crashed_once = True
            raise SimulatedProcessCrash(
                "PHASE4_CRASH_BEFORE_SANDBOX_WRITE", executed_externally=False
            )
        return await super().execute(intent)


async def _bootstrap_real_sandbox(
    database,
    monkeypatch,
    *,
    approve: bool = True,
    post_commit_ticks: int = 3,
    adapter_cls=SandboxExecutionAdapter,
):
    case = await _setup_case(database, "direct")
    _configure_host_env(monkeypatch, database, case)
    settings = HostSettings.from_env()
    app = create_application(
        settings,
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )
    env_id = case.request.candidate.target.environment_id
    verifier_principal = Principal(
        actor_id="phase4-independent-verifier-service",
        role="SYSTEM_SERVICE",
        environments=(env_id,),
    )

    async with app.router.lifespan_context(app):
        host: RepairHost = app.state.repair_host
        prepared = await host.prepare_and_publish(case.request)
        assert prepared.status == "PREPARED" and prepared.published is not None
        proposal_id = prepared.published.proposal_id
        proposal_version = prepared.published.version

        adapter = adapter_cls(host.store, post_commit_ticks=post_commit_ticks)
        observer = SandboxVerificationObserver(host.store)
        infra: ExecutionInfrastructure = host.create_execution_infrastructure(
            adapter=adapter,
            observer=observer,
            verifier=verifier_principal,
            worker_id="phase4-recovery-worker-1",
            consume_permit=True,
            max_retries=2,
        )

        grant_id = None
        permit = None
        checkpoint = None
        if approve:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://host"
            ) as client:
                resp = await client.post(
                    f"/tasks/{case.request.task_id}/repair-proposals/{proposal_id}/decision",
                    headers=OP_HEADER,
                    json={
                        "version": proposal_version,
                        "decision": "APPROVED",
                        "reason": "Automated Phase 4 test approval",
                    },
                )
                assert resp.status_code == 200, resp.text
                approved = AuthorizationResult.model_validate_json(resp.content)
                assert approved.outcome == "APPROVED" and approved.grant_id is not None
                grant_id = approved.grant_id

            issued = await host.issue_permit(case.request.task_id, grant_id)
            assert issued.outcome == "APPROVED" and issued.permit is not None
            permit = issued.permit

            ready = await infra.dispatcher.prepare_dispatch(
                task_id=case.request.task_id,
                permit_id=permit.permit_id,
                principal=host.identities.repair_executor,
            )
            assert ready.status == "DISPATCH_READY"
            checkpoint = ready.checkpoint

        yield {
            "case": case,
            "host": host,
            "app": app,
            "infra": infra,
            "adapter": adapter,
            "observer": observer,
            "verifier": verifier_principal,
            "proposal_id": proposal_id,
            "proposal_version": proposal_version,
            "grant_id": grant_id,
            "permit": permit,
            "checkpoint": checkpoint,
        }


async def test_phase4_01_full_approval_to_real_sandbox_verified(database, monkeypatch):
    async for fx in _bootstrap_real_sandbox(database, monkeypatch):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # Initial Sandbox state MUST be Consumer v2, generation 2, 0 operations.
        assert _sandbox_snapshot(database) == ("consumer-v2", 2, ["consumer-v2"], 0)

        # Real controlled dispatch (consume_permit=True) switches v2 -> v1 in isolated Sandbox.
        dispatched = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert dispatched.status == "VERIFICATION_PENDING"
        assert dispatched.permit_consumed is True
        assert dispatched.receipt is not None
        assert dispatched.receipt.simulated is False
        assert dispatched.receipt.outcome_status == "SUCCEEDED"
        assert dispatched.receipt.external_authority.authority_status == "COMMITTED"
        assert _sandbox_snapshot(database) == ("consumer-v1", 3, ["consumer-v1"], 1)
        assert _permit_stats(database, case.request.task_id) == (1, 1)

        # Independent Verifier reads real Sandbox MVCC snapshot and verifies all postconditions + receipt.
        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED", verified.receipt.checks
        assert verified.checkpoint.stage == "VERIFIED"
        assert verified.infrastructure_status == "LIVE_VERIFIED"
        assert verified.receipt.simulated is False
        assert verified.receipt.verifier != host.identities.repair_executor
        check_names = {c.name for c in verified.receipt.checks}
        assert "BUSINESS_EXECUTION_RECEIPT" in check_names
        assert "UNIQUE_ACTIVE_DEPLOYMENT" in check_names
        assert "EFFECT_SCOPE" in check_names
        assert "DOWNSTREAM_EVENT_CHAIN" in check_names
        assert all(c.status == "PASS" for c in verified.receipt.checks)


async def test_phase4_02_unapproved_cannot_execute_real_sandbox(database, monkeypatch):
    async for fx in _bootstrap_real_sandbox(database, monkeypatch, approve=False):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        assert _sandbox_snapshot(database) == ("consumer-v2", 2, ["consumer-v2"], 0)

        # Cannot issue Permit without human approval.
        denied = await host.issue_permit(case.request.task_id, fx["proposal_id"])
        assert denied.outcome == "REJECTED"

        # Cannot prepare dispatch without an approved Permit.
        with pytest.raises(ValueError, match="PERMIT_NOT_FOUND|PERMISSION_STATE_NOT_FOUND"):
            await infra.dispatcher.prepare_dispatch(
                task_id=case.request.task_id,
                permit_id=fx["proposal_id"],
                principal=host.identities.repair_executor,
            )

        # Sandbox remains completely untouched on Consumer v2.
        assert _sandbox_snapshot(database) == ("consumer-v2", 2, ["consumer-v2"], 0)
        assert fx["adapter"].execute_calls == 0


async def test_phase4_03_permit_consumed_only_once_on_real_sandbox(
    database, monkeypatch
):
    async for fx in _bootstrap_real_sandbox(database, monkeypatch):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        first = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert first.status == "VERIFICATION_PENDING"
        assert _permit_stats(database, case.request.task_id) == (1, 1)
        assert _sandbox_snapshot(database) == ("consumer-v1", 3, ["consumer-v1"], 1)

        # Duplicate dispatch deduplicates without executing again.
        dup = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert dup.status == "ALREADY_EXECUTED"
        assert dup.deduplicated is True
        assert fx["adapter"].execute_calls == 1

        # Direct check_permit(consume=True) rejects PERMIT_CONSUMED.
        recheck = await host.authorization.check_permit(
            case.request.task_id,
            fx["permit"].permit_id,
            fx["permit"].execution_id,
            fx["permit"].operation,
            principal=host.identities.repair_executor,
            consume=True,
        )
        assert recheck.outcome == "REJECTED"
        assert recheck.reason == "PERMIT_CONSUMED"
        assert _permit_stats(database, case.request.task_id) == (1, 1)
        assert _sandbox_snapshot(database) == ("consumer-v1", 3, ["consumer-v1"], 1)


async def test_phase4_04_crash_before_real_sandbox_write_recovers_and_verifies(
    database, monkeypatch
):
    async for fx in _bootstrap_real_sandbox(
        database,
        monkeypatch,
        adapter_cls=_CrashOnceBeforeSandboxWriteAdapter,
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Permit consumed once, then process crashes BEFORE touching Sandbox.
        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )
        assert _permit_stats(database, case.request.task_id) == (1, 1)
        assert _sandbox_snapshot(database) == ("consumer-v2", 2, ["consumer-v2"], 0)

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        # 2. Recovery Worker inspects real Sandbox (NOT_FOUND) -> SAFE_RETRY -> real v2->v1 commit.
        recovered = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.receipt is not None
        assert recovered.receipt.recovered is True
        assert recovered.receipt.retried is True
        assert _permit_stats(database, case.request.task_id) == (1, 1)
        assert _sandbox_snapshot(database) == ("consumer-v1", 3, ["consumer-v1"], 1)

        # 3. Independent Verifier confirms LIVE_VERIFIED on real Sandbox tables.
        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        assert verified.infrastructure_status == "LIVE_VERIFIED"


async def test_phase4_05_executor_and_verifier_identity_isolation_on_real_sandbox(
    database, monkeypatch
):
    async for fx in _bootstrap_real_sandbox(database, monkeypatch):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(ValueError):
            IndependentExecutionVerifier(
                authorization=host.authorization,
                checkpoints=infra.checkpoints,
                receipts=infra.receipts,
                observer=fx["observer"],
                verifier=host.identities.repair_executor,
            )

        await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        with pytest.raises(PermissionError, match="VERIFIER_IDENTITY_ISOLATION_VIOLATION"):
            await infra.verifier.verify(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )

        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.receipt.verifier.actor_id != verified.receipt.executor_actor_id


async def test_phase4_06_unmet_postconditions_cannot_reach_verified_on_real_sandbox(
    database, monkeypatch
):
    # post_commit_ticks=0 switches deployment v2 -> v1, but downstream consumer/offset/lag/projection
    # have NOT recovered yet. Independent Verifier MUST NOT mark VERIFIED!
    async for fx in _bootstrap_real_sandbox(
        database, monkeypatch, post_commit_ticks=0
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        dispatched = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert dispatched.status == "VERIFICATION_PENDING"
        assert dispatched.receipt is not None
        assert dispatched.receipt.outcome_status == "SUCCEEDED"
        assert _sandbox_snapshot(database) == ("consumer-v1", 3, ["consumer-v1"], 1)

        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "NOT_VERIFIED"
        assert verified.checkpoint.stage == "FAILED"
        assert verified.receipt.simulated is False
        failed = {c.name for c in verified.receipt.checks if c.status == "FAIL"}
        assert "CONSUMER/order-event-consumer/health" in failed
        assert "CONSUMER_GROUP/order-consumers/order-events/0/offset" in failed
        assert "CONSUMER_GROUP/order-consumers/order-events/0/lag" in failed
        assert "PROJECTION/order-projection/health" in failed
