"""Phase 3 Execution Infrastructure PostgreSQL integration & fault-injection tests.

Covers all 15 mandatory Phase 3 scenarios with strict safety boundary assertions
(`sandbox.operations == 0`, `EXECUTION_PERMIT_CONSUMED == 0`, `grant.used == 0`,
stopping at `INFRASTRUCTURE_READY`):
1. Full lifecycle: PREPARED -> HUMAN_APPROVED -> GRANTED -> PERMIT_VALIDATED ->
   DISPATCH_READY -> EXECUTION_PENDING -> EXECUTING -> EXECUTION_RECEIPT_RECORDED ->
   VERIFICATION_PENDING -> VERIFIED (INFRASTRUCTURE_READY).
2. Checkpoint cross-process restart recovery.
3. Worker concurrency & expired lease takeover.
4. Duplicate Dispatch deduplication + Agent bypass rejection.
5. Execution interrupted (crash before execute -> SAFE_RETRY; crash after commit -> EXTERNAL_COMPLETED_CONVERGE).
6. Unknown outcome & timeout -> NEVER blindly retries; Recovery classifies UNKNOWN_OUTCOME_INVESTIGATE.
7. Execution Receipt persistence answering all 10 required questions; handler success != VERIFIED.
8. Duplicate Receipt idempotency & immutable overwrite rejection.
9. Independent Verifier contract checks (FAIL on unrecovered state despite executor success,
   INCONCLUSIVE on observer problem, VERIFIED on full EffectContract postconditions).
10. Executor vs Verifier strict identity isolation.
11. Ledger Revision drift blocks Dispatch & Recovery (EVIDENCE_OR_LEDGER_CHANGED).
12. Capture / Snapshot drift blocks Dispatch & Recovery (EVIDENCE_OR_LEDGER_CHANGED).
13. Permit revoked or expired blocks Dispatch & Recovery (PERMIT_INVALID).
14. External state vs local ExecutionReceipt inconsistency -> MANUAL_ESCALATION.
15. Partial execution, retry budget exhaustion -> MANUAL_ESCALATION, and Fingerprint drift -> BLOCKED.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import func, select
from test_phase22_security_closure import OP_HEADER, _configure_host_env, _setup_case

from agent.main import HostSettings, create_application
from agent.repair_host import ExecutionInfrastructure, RepairHost
from gateway.execution_lifecycle import (
    SimulatedExecutionAdapter,
    SimulatedProcessCrash,
)
from gateway.execution_receipts import (
    ExecutionReceipt,
    ReceiptConflictError,
)
from gateway.independent_verifier import (
    IndependentExecutionVerifier,
    SimulatedVerificationObserver,
)
from gateway.recovery_worker import RECOVERY_DECIDED_EVENT, ExecutionRecoveryWorker
from runtime.authority import Principal
from runtime.checkpoints import (
    CHECKPOINT_ADVANCED_EVENT,
    CheckpointLeaseConflict,
)
from runtime.models import (
    ExecutionCheckpointRow,
    LedgerRow,
    PermissionEventRow,
    PermissionStateRow,
)
from runtime.permission_models import AuthorizationResult, PermissionState
from sandbox.models import operations

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


@dataclass
class Phase3Fixture:
    case: object
    host: RepairHost
    infra: ExecutionInfrastructure
    adapter: SimulatedExecutionAdapter
    observer: SimulatedVerificationObserver
    verifier_principal: Principal
    proposal_id: UUID
    grant_id: UUID
    permit_id: UUID
    execution_id: UUID
    checkpoint_id: UUID
    database: object


def _assert_phase3_safety_boundary(database, task_id: UUID) -> None:
    """Assert Phase 3 Section 9 safety invariants on every test."""
    with database[1].begin() as session:
        assert (
            session.execute(select(func.count()).select_from(operations)).scalar_one()
            == 0
        ), "sandbox.operations must remain 0 in Phase 3"
        consumed_events = session.execute(
            select(func.count())
            .select_from(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == task_id,
                PermissionEventRow.kind == "EXECUTION_PERMIT_CONSUMED",
            )
        ).scalar_one()
        assert consumed_events == 0, "EXECUTION_PERMIT_CONSUMED must remain 0 in Phase 3"
        state_row = session.get(PermissionStateRow, task_id)
        if state_row is not None:
            perm_state = PermissionState.model_validate_json(
                json.dumps(state_row.state)
            )
            for grant in perm_state.grants.values():
                assert grant.used == 0, "grant.used must remain 0 in Phase 3"


async def _bootstrap_authorized_checkpoint(
    database,
    monkeypatch,
    *,
    adapter: SimulatedExecutionAdapter | None = None,
    observer: SimulatedVerificationObserver | None = None,
    max_retries: int = 2,
):
    """Run formal Host Prepare -> Approval -> Grant -> Permit VALIDATED -> DISPATCH_READY."""
    case = await _setup_case(database, "direct")
    _configure_host_env(monkeypatch, database, case)
    settings = HostSettings.from_env()
    app = create_application(
        settings,
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )

    sim_adapter = adapter or SimulatedExecutionAdapter()
    sim_observer = observer or SimulatedVerificationObserver(recovered=True)
    env_id = case.request.candidate.target.environment_id
    verifier_principal = Principal(
        actor_id="phase3-independent-verifier-service",
        role="SYSTEM_SERVICE",
        environments=(env_id,),
    )

    async with app.router.lifespan_context(app):
        host: RepairHost = app.state.repair_host
        prepared = await host.prepare_and_publish(case.request)
        assert prepared.status == "PREPARED"
        assert prepared.published is not None
        proposal_id = prepared.published.proposal_id
        proposal_version = prepared.published.version

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://host") as client:
            resp = await client.post(
                f"/tasks/{case.request.task_id}/repair-proposals/{proposal_id}/decision",
                headers=OP_HEADER,
                json={
                    "version": proposal_version,
                    "decision": "APPROVED",
                    "reason": "Phase 3 isolated simulated operator approval",
                },
            )
            assert resp.status_code == 200, resp.text
            approved = AuthorizationResult.model_validate_json(resp.content)
            assert approved.outcome == "APPROVED" and approved.grant_id is not None
            grant_id = approved.grant_id

        issued = await host.issue_permit(case.request.task_id, grant_id)
        assert issued.outcome == "APPROVED"
        assert issued.permit is not None
        permit_id = issued.permit.permit_id
        execution_id = issued.permit.execution_id

        infra = host.create_execution_infrastructure(
            adapter=sim_adapter,
            observer=sim_observer,
            verifier=verifier_principal,
            worker_id="phase3-recovery-worker-1",
            consume_permit=False,
            max_retries=max_retries,
        )
        ready = await infra.dispatcher.prepare_dispatch(
            task_id=case.request.task_id,
            permit_id=permit_id,
            principal=host.identities.repair_executor,
        )
        assert ready.status == "DISPATCH_READY"
        assert ready.checkpoint.stage == "DISPATCH_READY"

        yield Phase3Fixture(
            case=case,
            host=host,
            infra=infra,
            adapter=sim_adapter,
            observer=sim_observer,
            verifier_principal=verifier_principal,
            proposal_id=proposal_id,
            grant_id=grant_id,
            permit_id=permit_id,
            execution_id=execution_id,
            checkpoint_id=ready.checkpoint.checkpoint_id,
            database=database,
        )


async def test_phase3_01_full_lifecycle_simulated_to_verified(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.status == "VERIFICATION_PENDING"
        assert dispatched.checkpoint.stage == "VERIFICATION_PENDING"
        assert dispatched.permit_consumed is False
        assert dispatched.receipt is not None
        assert dispatched.receipt.receipt_kind == "EXECUTION_RECEIPT"
        assert dispatched.receipt.proves_repair_verified is False
        assert dispatched.receipt.outcome_status == "SUCCEEDED"
        assert fx.adapter.execute_calls == 1

        # Independent Verifier verifies contract postconditions and advances to VERIFIED.
        verified = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        assert verified.infrastructure_status == "INFRASTRUCTURE_READY"
        assert verified.receipt.receipt_kind == "VERIFICATION_RECEIPT"
        assert verified.receipt.digest_valid()
        assert verified.receipt.verifier == fx.verifier_principal
        assert verified.receipt.executor_actor_id == fx.host.identities.repair_executor.actor_id
        assert len(verified.receipt.checks) >= 6
        assert all(check.status == "PASS" for check in verified.receipt.checks)

        # Confirm the complete ordered stage history in PostgreSQL audit events.
        with database[1].begin() as session:
            events = session.scalars(
                select(PermissionEventRow)
                .where(
                    PermissionEventRow.task_id == fx.case.request.task_id,
                    PermissionEventRow.kind == CHECKPOINT_ADVANCED_EVENT,
                )
                .order_by(PermissionEventRow.sequence.asc())
            ).all()
            stages = [e.data["to_stage"] for e in events]
            assert stages == [
                "HUMAN_APPROVED",
                "GRANTED",
                "PERMIT_VALIDATED",
                "DISPATCH_READY",
                "EXECUTION_PENDING",
                "EXECUTING",
                "EXECUTION_RECEIPT_RECORDED",
                "VERIFICATION_PENDING",
                "VERIFIED",
            ]
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_02_checkpoint_process_restart_recovery(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.checkpoint.stage == "VERIFICATION_PENDING"

        # Simulate full process restart: build brand-new stores & verifier against same PG.
        fresh_infra = fx.host.create_execution_infrastructure(
            adapter=fx.adapter,
            observer=fx.observer,
            verifier=fx.verifier_principal,
            worker_id="restarted-worker-2",
            consume_permit=False,
        )
        unfinished = await fresh_infra.recovery_worker.discover_unfinished(
            fx.case.request.task_id
        )
        assert [cp.checkpoint_id for cp in unfinished] == [fx.checkpoint_id]
        assert unfinished[0].stage == "VERIFICATION_PENDING"
        assert unfinished[0].receipt_id == dispatched.receipt.receipt_id

        verified = await fresh_infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        assert verified.infrastructure_status == "INFRASTRUCTURE_READY"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_03_worker_concurrency_and_lease_takeover(database, monkeypatch):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=adapter
    ):
        # Crash mid-dispatch leaves EXECUTING checkpoint with an un-released lease.
        with pytest.raises(SimulatedProcessCrash):
            await fx.infra.dispatcher.dispatch(
                task_id=fx.case.request.task_id,
                checkpoint_id=fx.checkpoint_id,
                principal=fx.host.identities.repair_executor,
                worker_id="crashed-dispatcher-1",
            )

        # While the crashed dispatcher's lease is still unexpired, recovery worker cannot steal it.
        worker_a = ExecutionRecoveryWorker(
            worker_id="recovery-worker-a",
            authorization=fx.host.authorization,
            checkpoints=fx.infra.checkpoints,
            receipts=fx.infra.receipts,
            adapter=fx.adapter,
            dispatcher=fx.infra.dispatcher,
            principal=fx.host.identities.repair_executor,
        )
        with pytest.raises(CheckpointLeaseConflict):
            await worker_a.recover_one(fx.case.request.task_id, fx.checkpoint_id)

        # Expire crashed worker's lease, then race worker_a vs worker_b.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, fx.checkpoint_id)
            assert row is not None
            stale_lease_token = row.lease_token
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        worker_b = ExecutionRecoveryWorker(
            worker_id="recovery-worker-b",
            authorization=fx.host.authorization,
            checkpoints=fx.infra.checkpoints,
            receipts=fx.infra.receipts,
            adapter=fx.adapter,
            dispatcher=fx.infra.dispatcher,
            principal=fx.host.identities.repair_executor,
        )

        task_id = fx.case.request.task_id
        cp_id = fx.checkpoint_id

        async def run_worker(
            w: ExecutionRecoveryWorker,
            tid: UUID = task_id,
            cid: UUID = cp_id,
        ):
            try:
                return await w.recover_one(tid, cid, auto_retry=False)
            except CheckpointLeaseConflict:
                return None

        r1, r2 = await asyncio.gather(run_worker(worker_a), run_worker(worker_b))
        outcomes = [o for o in (r1, r2) if o is not None]
        assert len(outcomes) >= 1
        assert any(o.decision.classification == "SAFE_RETRY" for o in outcomes)

        cp_after = await fx.infra.checkpoints.get(
            fx.case.request.task_id, fx.checkpoint_id
        )
        assert cp_after.stage == "RETRY_PENDING"
        assert cp_after.lease_generation >= 2
        assert cp_after.lease_token != stale_lease_token
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_04_duplicate_dispatch_and_agent_bypass_rejected(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        # Agents and human operators CANNOT invoke Dispatcher directly.
        for forbidden_actor in (
            fx.host.identities.investigator,
            fx.host.identities.confirmation_agent,
            fx.host.identities.repair_agent,
            fx.host.identities.human_approver,
            fx.verifier_principal,
        ):
            with pytest.raises(PermissionError):
                await fx.infra.dispatcher.dispatch(
                    task_id=fx.case.request.task_id,
                    checkpoint_id=fx.checkpoint_id,
                    principal=forbidden_actor,
                )
        assert fx.adapter.execute_calls == 0

        # First valid dispatch executes once.
        first = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert first.status == "VERIFICATION_PENDING"
        assert fx.adapter.execute_calls == 1

        # Second duplicate dispatch is deduplicated without re-executing!
        second = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert second.status == "ALREADY_EXECUTED"
        assert second.deduplicated is True
        assert second.receipt is not None
        assert second.receipt.receipt_id == first.receipt.receipt_id
        assert fx.adapter.execute_calls == 1
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_05a_execution_interrupted_before_commit_safe_retry(
    database, monkeypatch
):
    adapter_a = SimulatedExecutionAdapter()
    adapter_a.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=adapter_a
    ):
        with pytest.raises(SimulatedProcessCrash) as exc:
            await fx.infra.dispatcher.dispatch(
                task_id=fx.case.request.task_id,
                checkpoint_id=fx.checkpoint_id,
                principal=fx.host.identities.repair_executor,
            )
        assert exc.value.executed_externally is False
        assert adapter_a.execute_calls == 0

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, fx.checkpoint_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        recovered = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.decision.retried is True
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.checkpoint.retry_count == 1
        assert recovered.receipt is not None
        assert recovered.receipt.retried is True
        assert recovered.receipt.retry_count == 1
        assert recovered.receipt.recovered is True
        assert adapter_a.execute_calls == 1

        verified = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_05b_execution_interrupted_after_commit_converges_no_replay(
    database, monkeypatch
):
    adapter_b = SimulatedExecutionAdapter()
    adapter_b.queue_modes("CRASH_AFTER_EXECUTE")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=adapter_b
    ):
        with pytest.raises(SimulatedProcessCrash) as exc:
            await fx.infra.dispatcher.dispatch(
                task_id=fx.case.request.task_id,
                checkpoint_id=fx.checkpoint_id,
                principal=fx.host.identities.repair_executor,
            )
        assert exc.value.executed_externally is True
        assert adapter_b.execute_calls == 1

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, fx.checkpoint_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        converged = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert converged.decision.classification == "EXTERNAL_COMPLETED_CONVERGE"
        assert converged.decision.converged is True
        assert converged.checkpoint.stage == "VERIFICATION_PENDING"
        assert converged.receipt is not None
        assert converged.receipt.recovered is True
        assert converged.receipt.outcome_status == "SUCCEEDED"
        # Critical invariant: external side-effect was NOT executed a second time!
        assert adapter_b.execute_calls == 1

        verified = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_06_unknown_outcome_and_timeout_never_blindly_retry(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("TIMEOUT")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=adapter
    ):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.status == "UNKNOWN_OUTCOME"
        assert dispatched.checkpoint.stage == "UNKNOWN_OUTCOME"
        assert dispatched.receipt is not None
        assert dispatched.receipt.outcome_status == "TIMEOUT"
        assert dispatched.receipt.unknown_outcome is True
        assert adapter.execute_calls == 1

        # Dispatcher MUST refuse blind retry on UNKNOWN_OUTCOME.
        blind = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert blind.status == "RECOVERY_REQUIRED"
        assert adapter.execute_calls == 1

        # Recovery Worker inspects external TIMEOUT -> UNKNOWN_OUTCOME_INVESTIGATE (no retry!).
        recovered = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert recovered.decision.classification == "UNKNOWN_OUTCOME_INVESTIGATE"
        assert recovered.checkpoint.stage == "UNKNOWN_OUTCOME"
        assert adapter.execute_calls == 1
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_07_and_08_execution_receipt_persistence_and_immutability(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.receipt is not None
        rec = await fx.infra.receipts.get(
            fx.case.request.task_id, dispatched.receipt.receipt_id
        )

        # Verify all 10 required Execution Receipt fields.
        assert rec.receipt_kind == "EXECUTION_RECEIPT"
        assert rec.proves_repair_verified is False
        assert rec.task_id == fx.case.request.task_id
        assert rec.action_node_id == fx.case.request.action_node_id
        assert rec.executor == fx.host.identities.repair_executor
        assert rec.proposal_id == fx.proposal_id
        assert rec.grant_id == fx.grant_id
        assert rec.permit_id == fx.permit_id
        assert rec.execution_id == fx.execution_id
        assert rec.operation_fingerprint == dispatched.checkpoint.operation_fingerprint
        assert rec.started_stage == "EXECUTING"
        assert rec.ended_stage == "EXECUTION_RECEIPT_RECORDED"
        assert rec.external_authority.authority_status == "COMMITTED"
        assert rec.partial_execution is False
        assert rec.retried is False
        assert rec.recovered is False
        assert rec.unknown_outcome is False
        assert rec.digest_valid()

        # Handler success does NOT mark Repair VERIFIED.
        assert dispatched.checkpoint.stage == "VERIFICATION_PENDING"

        # Identical duplicate receipt is idempotent.
        replay = await fx.infra.receipts.record(rec)
        assert replay.replayed is True
        assert replay.receipt == rec

        # Tampered duplicate receipt with same receipt_id CANNOT overwrite original facts.
        tampered = ExecutionReceipt.build(
            receipt_id=rec.receipt_id,
            checkpoint_id=rec.checkpoint_id,
            task_id=rec.task_id,
            plan_version_id=rec.plan_version_id,
            action_node_id=rec.action_node_id,
            investigation_execution_id=rec.investigation_execution_id,
            executor=rec.executor,
            proposal_id=rec.proposal_id,
            proposal_version=rec.proposal_version,
            grant_id=rec.grant_id,
            permit_id=rec.permit_id,
            execution_id=rec.execution_id,
            attempt_id=rec.attempt_id,
            action_id=rec.action_id,
            operation=rec.operation,
            target=rec.target,
            operation_fingerprint=rec.operation_fingerprint,
            ledger_revision=rec.ledger_revision,
            capture_artifact_id=rec.capture_artifact_id,
            capture_digest=rec.capture_digest,
            started_stage=rec.started_stage,
            ended_stage="FAILED",
            started_at=rec.started_at,
            completed_at=rec.completed_at,
            outcome_status="FAILED",
            external_authority=rec.external_authority,
        )
        with pytest.raises(ReceiptConflictError):
            await fx.infra.receipts.record(tampered)

        # Different receipt_id for same (execution_id, attempt_id) is also rejected.
        tampered_alt_id = tampered.model_copy(
            update={"receipt_id": uuid4()}
        )
        tampered_alt_id = tampered_alt_id.model_copy(
            update={"receipt_digest": tampered_alt_id.content_digest()}
        )
        with pytest.raises(ReceiptConflictError):
            await fx.infra.receipts.record(tampered_alt_id)

        # Original persisted receipt remains intact.
        stored = await fx.infra.receipts.get(fx.case.request.task_id, rec.receipt_id)
        assert stored.outcome_status == "SUCCEEDED"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_09a_independent_verifier_rejects_unrecovered_despite_executor_success(
    database, monkeypatch
):
    unrecovered_observer = SimulatedVerificationObserver(recovered=False)
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, observer=unrecovered_observer
    ):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.receipt.outcome_status == "SUCCEEDED"

        verified = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "NOT_VERIFIED"
        assert verified.checkpoint.stage == "FAILED"
        assert verified.receipt.receipt_kind == "VERIFICATION_RECEIPT"
        assert any(c.status == "FAIL" for c in verified.receipt.checks)
        assert unrecovered_observer.observe_calls == 1
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_09b_independent_verifier_inconclusive_escalates(
    database, monkeypatch
):
    inconclusive_observer = SimulatedVerificationObserver(
        recovered=True, problem="SANDBOX_COVERAGE_UNVERIFIED"
    )
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, observer=inconclusive_observer
    ):
        await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        verified = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert verified.verdict == "INCONCLUSIVE"
        assert verified.checkpoint.stage == "MANUAL_ESCALATION"
        assert verified.reason == "SANDBOX_COVERAGE_UNVERIFIED"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_10_executor_and_verifier_identity_isolation(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        # Constructing IndependentExecutionVerifier with Executor or any other actor MUST fail.
        for colliding in (
            fx.host.identities.repair_executor,
            fx.host.identities.investigator,
            fx.host.identities.confirmation_agent,
            fx.host.identities.repair_agent,
            fx.host.identities.human_approver,
        ):
            with pytest.raises(ValueError):
                IndependentExecutionVerifier(
                    authorization=fx.host.authorization,
                    checkpoints=fx.infra.checkpoints,
                    receipts=fx.infra.receipts,
                    observer=fx.observer,
                    verifier=colliding,
                )

        await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )

        # Calling verify() with Repair Executor's principal is rejected.
        with pytest.raises(PermissionError, match="VERIFIER_IDENTITY_ISOLATION_VIOLATION"):
            await fx.infra.verifier.verify(
                task_id=fx.case.request.task_id,
                checkpoint_id=fx.checkpoint_id,
                principal=fx.host.identities.repair_executor,
            )

        # Calling verify() with the isolated Verifier principal succeeds.
        ok = await fx.infra.verifier.verify(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.verifier_principal,
        )
        assert ok.verdict == "VERIFIED"
        assert ok.receipt.verifier != fx.host.identities.repair_executor
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_11a_ledger_revision_change_blocks_dispatch(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            ledger = session.get(LedgerRow, fx.case.request.action_node_id)
            ledger.revision += 1

        res = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert res.status == "BLOCKED"
        assert res.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_11b_ledger_revision_change_blocks_recovery(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            ledger = session.get(LedgerRow, fx.case.request.action_node_id)
            ledger.revision += 1

        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "EVIDENCE_OR_LEDGER_CHANGED"
        assert rec.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_12a_capture_change_blocks_dispatch(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            state_row = session.get(PermissionStateRow, fx.case.request.task_id)
            state_dict = dict(state_row.state)
            state_dict["invalidated_snapshot_id"] = state_dict["snapshot"]["snapshot_id"]
            state_row.state = state_dict

        res = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert res.status == "BLOCKED"
        assert res.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_12b_capture_change_blocks_recovery(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            state_row = session.get(PermissionStateRow, fx.case.request.task_id)
            state_dict = dict(state_row.state)
            state_dict["invalidated_snapshot_id"] = state_dict["snapshot"]["snapshot_id"]
            state_row.state = state_dict

        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "EVIDENCE_OR_LEDGER_CHANGED"
        assert rec.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_13a_permit_revoked_blocks_dispatch(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        revoked = await fx.host.authorization.revoke_approval(
            fx.case.request.task_id,
            fx.proposal_id,
            credential=OP_HEADER["Authorization"],
            reason="Operator revoked approval before dispatch",
        )
        assert revoked.outcome == "APPROVED"
        assert revoked.reason == "HUMAN_APPROVAL_REVOKED"

        res = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert res.status == "BLOCKED"
        assert res.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_13b_permit_expired_blocks_recovery(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            state_row = session.get(PermissionStateRow, fx.case.request.task_id)
            perm_state = PermissionState.model_validate_json(
                json.dumps(state_row.state)
            )
            permit = perm_state.execution_permits[fx.permit_id]
            permit.expires_at = permit.expires_at - timedelta(seconds=3600)
            grant = perm_state.grants[fx.grant_id]
            grant.expires_at = grant.expires_at - timedelta(seconds=3600)
            state_row.state = perm_state.model_dump(mode="json")

        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "PERMIT_INVALID"
        assert rec.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_14_external_state_local_record_mismatch_escalates(
    database, monkeypatch
):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.checkpoint.stage == "VERIFICATION_PENDING"

        # External system diverges from local SUCCEEDED receipt (reports STATE_MISMATCH).
        fx.adapter.set_external_state(
            fx.execution_id,
            operation_fingerprint=dispatched.checkpoint.operation_fingerprint,
            target_environment_id=fx.case.request.candidate.target.environment_id,
            authority_status="STATE_MISMATCH",
            observed_state={"active_deployment": "consumer-v2", "diverged": True},
        )
        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "MANUAL_ESCALATION"
        assert rec.decision.escalated is True
        assert rec.checkpoint.stage == "MANUAL_ESCALATION"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_15a_partial_execution_escalates(database, monkeypatch):
    partial_adapter = SimulatedExecutionAdapter(default_mode="PARTIAL")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=partial_adapter
    ):
        dispatched = await fx.infra.dispatcher.dispatch(
            task_id=fx.case.request.task_id,
            checkpoint_id=fx.checkpoint_id,
            principal=fx.host.identities.repair_executor,
        )
        assert dispatched.status == "MANUAL_ESCALATION"
        assert dispatched.checkpoint.stage == "MANUAL_ESCALATION"
        assert dispatched.receipt is not None
        assert dispatched.receipt.partial_execution is True
        assert dispatched.receipt.outcome_status == "PARTIAL"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_15b_retry_budget_exhaustion_escalates(database, monkeypatch):
    retry_adapter = SimulatedExecutionAdapter(default_mode="CRASH_BEFORE_EXECUTE")
    async for fx in _bootstrap_authorized_checkpoint(
        database, monkeypatch, adapter=retry_adapter, max_retries=0
    ):
        with pytest.raises(SimulatedProcessCrash):
            await fx.infra.dispatcher.dispatch(
                task_id=fx.case.request.task_id,
                checkpoint_id=fx.checkpoint_id,
                principal=fx.host.identities.repair_executor,
            )
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, fx.checkpoint_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "MANUAL_ESCALATION"
        assert rec.decision.reason == "RETRY_BUDGET_EXHAUSTED"
        assert rec.checkpoint.stage == "MANUAL_ESCALATION"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)


async def test_phase3_15c_fingerprint_drift_blocks_and_audits(database, monkeypatch):
    async for fx in _bootstrap_authorized_checkpoint(database, monkeypatch):
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, fx.checkpoint_id)
            row.operation_fingerprint = "a" * 64

        rec = await fx.infra.recovery_worker.recover_one(
            fx.case.request.task_id, fx.checkpoint_id, auto_retry=True
        )
        assert rec.decision.classification == "FINGERPRINT_CHANGED"
        assert rec.checkpoint.stage == "BLOCKED"
        assert fx.adapter.execute_calls == 0

        # Confirm immutable recovery audit events exist in PostgreSQL.
        with database[1].begin() as session:
            audit_rows = session.scalars(
                select(PermissionEventRow).where(
                    PermissionEventRow.task_id == fx.case.request.task_id,
                    PermissionEventRow.kind == RECOVERY_DECIDED_EVENT,
                )
            ).all()
            assert len(audit_rows) == 1
            assert audit_rows[0].data["decision"]["classification"] == "FINGERPRINT_CHANGED"
        _assert_phase3_safety_boundary(database, fx.case.request.task_id)
