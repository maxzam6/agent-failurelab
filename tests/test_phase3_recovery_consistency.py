"""Phase 3 Final Recovery Consistency & Permit Consumption Fault-Injection Tests.

Covers all 4 independent code review closure items on isolated PostgreSQL 17.11:
- P0-A: Execution Receipt persisted -> immediate crash before checkpoint.receipt_id bound ->
  Recovery Worker finds original Receipt by (execution_id, attempt_id), validates Digest &
  all cross-entity bindings, reuses original Receipt without duplicates/conflicts, and
  converges cleanly to VERIFICATION_PENDING; mismatched bindings fail closed.
- P0-B: Verification Receipt persisted -> immediate crash before checkpoint.verification_id
  bound -> restarted Verifier finds original VerificationReceipt, validates Digest & bindings,
  reuses it untouched without regeneration, and converges cleanly; conflicting receipts fail closed.
- P1 (`consume_permit=True` on SimulatedExecutionAdapter, zero real Sandbox writes):
  1. Crash AFTER Permit consumed, BEFORE external execution (NOT_FOUND) -> Recovery Worker
     verifies consumed Permit for exact same execution -> SAFE_RETRY without re-consuming Grant
     (`grant.used == 1`, `EXECUTION_PERMIT_CONSUMED == 1`) -> VERIFIED.
  2. Crash AFTER Permit consumed AND AFTER external COMMITTED -> Recovery Worker converges
     without re-executing (`execute_calls == 1`, `grant.used == 1`) -> VERIFIED.
  3. Revoked approval / expired Permit / Operation Fingerprint drift after Permit consumed ->
     Recovery Worker fails closed (`BLOCKED`, zero external execution).
  4. Consumed Permit CANNOT be reused by a different execution_id, different operation, or
     fresh DISPATCH_READY dispatch.
- Every test enforces `sandbox.operations == 0` (no real Sandbox Repair writes).
"""

from __future__ import annotations

import json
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
    EXECUTION_RECEIPT_EVENT,
    ExecutionReceipt,
    ExternalAuthorityResult,
)
from gateway.independent_verifier import (
    VERIFICATION_RECEIPT_EVENT,
    SimulatedVerificationObserver,
    VerificationError,
    VerificationReceipt,
    build_simulated_observation,
)
from runtime.authority import OperationProposal, Principal, ResourceIdentity
from runtime.models import (
    ArtifactRow,
    ExecutionCheckpointRow,
    PermissionEventRow,
    PermissionStateRow,
)
from runtime.permission_models import AuthorizationResult, PermissionState
from runtime.preflight_capture import PreflightCapture
from sandbox.models import operations
from sandbox.verification_contract import postconditions

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


def _assert_zero_sandbox_writes(database) -> None:
    with database[1].begin() as session:
        assert (
            session.execute(select(func.count()).select_from(operations)).scalar_one()
            == 0
        ), "sandbox.operations must remain 0 in Phase 3"


def _permit_consumption_stats(database, task_id: UUID) -> tuple[int, int]:
    with database[1].begin() as session:
        consumed_events = session.execute(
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
        max_grant_used = max((g.used for g in perm_state.grants.values()), default=0)
        return consumed_events, max_grant_used


async def _bootstrap(
    database,
    monkeypatch,
    *,
    adapter: SimulatedExecutionAdapter | None = None,
    observer: SimulatedVerificationObserver | None = None,
    consume_permit: bool = False,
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
    sim_adapter = adapter or SimulatedExecutionAdapter()
    sim_observer = observer or SimulatedVerificationObserver(recovered=True)
    env_id = case.request.candidate.target.environment_id
    verifier_principal = Principal(
        actor_id="phase3-final-independent-verifier",
        role="SYSTEM_SERVICE",
        environments=(env_id,),
    )

    async with app.router.lifespan_context(app):
        host: RepairHost = app.state.repair_host
        prepared = await host.prepare_and_publish(case.request)
        assert prepared.status == "PREPARED" and prepared.published is not None
        proposal_id = prepared.published.proposal_id
        proposal_version = prepared.published.version

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://host"
        ) as client:
            resp = await client.post(
                f"/tasks/{case.request.task_id}/repair-proposals/{proposal_id}/decision",
                headers=OP_HEADER,
                json={
                    "version": proposal_version,
                    "decision": "APPROVED",
                    "reason": "Phase 3 final isolated simulated approval",
                },
            )
            assert resp.status_code == 200, resp.text
            approved = AuthorizationResult.model_validate_json(resp.content)
            assert approved.outcome == "APPROVED" and approved.grant_id is not None

        issued = await host.issue_permit(case.request.task_id, approved.grant_id)
        assert issued.outcome == "APPROVED" and issued.permit is not None

        infra: ExecutionInfrastructure = host.create_execution_infrastructure(
            adapter=sim_adapter,
            observer=sim_observer,
            verifier=verifier_principal,
            worker_id="phase3-final-recovery-worker",
            consume_permit=consume_permit,
            max_retries=2,
        )
        ready = await infra.dispatcher.prepare_dispatch(
            task_id=case.request.task_id,
            permit_id=issued.permit.permit_id,
            principal=host.identities.repair_executor,
        )
        assert ready.status == "DISPATCH_READY"
        yield {
            "case": case,
            "host": host,
            "infra": infra,
            "adapter": sim_adapter,
            "observer": sim_observer,
            "verifier": verifier_principal,
            "proposal_id": proposal_id,
            "proposal_version": proposal_version,
            "grant_id": approved.grant_id,
            "permit": issued.permit,
            "checkpoint": ready.checkpoint,
        }


# --- P0-A: Execution Receipt persisted, immediate crash before Checkpoint receipt_id bind ---


async def test_p0a_execution_receipt_crash_before_checkpoint_bind_recovers_original(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_AFTER_EXECUTE")
    async for fx in _bootstrap(database, monkeypatch, adapter=adapter):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Execute externally and crash before checkpoint binds receipt_id.
        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
                worker_id="crashed-worker-1",
            )
        assert adapter.execute_calls == 1

        cp_crashed = await infra.checkpoints.get(case.request.task_id, cp_id)
        assert cp_crashed.stage == "EXECUTING"
        assert cp_crashed.receipt_id is None
        assert cp_crashed.attempt_id is not None

        # 2. Simulate ExecutionReceipt committed in PostgreSQL immediately before crash,
        #    while checkpoint.receipt_id is still NULL.
        now = host.store.clock.utc_now()
        ext = await adapter.inspect(
            execution_id=cp_crashed.execution_id,
            operation_fingerprint=cp_crashed.operation_fingerprint,
            target_environment_id=case.request.candidate.target.environment_id,
        )
        original_receipt = ExecutionReceipt.build(
            checkpoint_id=cp_crashed.checkpoint_id,
            task_id=case.request.task_id,
            plan_version_id=cp_crashed.plan_version_id,
            action_node_id=cp_crashed.action_node_id,
            investigation_execution_id=cp_crashed.investigation_execution_id,
            executor=host.identities.repair_executor,
            proposal_id=fx["proposal_id"],
            proposal_version=fx["proposal_version"],
            grant_id=fx["grant_id"],
            permit_id=fx["permit"].permit_id,
            execution_id=cp_crashed.execution_id,
            attempt_id=cp_crashed.attempt_id,
            action_id=fx["permit"].action_id,
            operation=fx["permit"].operation.operation,
            target=fx["permit"].operation.target,
            operation_fingerprint=cp_crashed.operation_fingerprint,
            ledger_revision=cp_crashed.ledger_revision,
            capture_artifact_id=cp_crashed.capture_artifact_id,
            capture_digest=cp_crashed.capture_digest,
            started_stage="EXECUTING",
            ended_stage="EXECUTION_RECEIPT_RECORDED",
            started_at=now,
            completed_at=now,
            outcome_status="SUCCEEDED",
            external_authority=ext,
        )
        recorded = await infra.receipts.record(original_receipt)
        assert recorded.replayed is False

        # Expire crashed worker lease and restart a brand-new Recovery Worker.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        fresh_infra = host.create_execution_infrastructure(
            adapter=adapter,
            observer=fx["observer"],
            verifier=fx["verifier"],
            worker_id="restarted-recovery-worker-2",
            consume_permit=False,
        )
        outcome = await fresh_infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert outcome.decision.classification == "EXTERNAL_COMPLETED_CONVERGE"
        assert outcome.checkpoint.stage == "VERIFICATION_PENDING"
        # Must bind and reuse the exact original Receipt without generating a duplicate.
        assert outcome.checkpoint.receipt_id == original_receipt.receipt_id
        assert outcome.receipt is not None
        assert outcome.receipt.receipt_id == original_receipt.receipt_id
        assert outcome.receipt.receipt_digest == original_receipt.receipt_digest
        assert adapter.execute_calls == 1

        all_receipts = await fresh_infra.receipts.list_for_execution(
            case.request.task_id, cp_crashed.execution_id
        )
        assert len(all_receipts) == 1
        assert all_receipts[0] == original_receipt

        # Idempotency: running Recovery Worker a second time keeps exact same receipt & state.
        outcome_again = await fresh_infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert outcome_again.checkpoint.stage == "VERIFICATION_PENDING"
        assert outcome_again.checkpoint.receipt_id == original_receipt.receipt_id
        assert (
            len(
                await fresh_infra.receipts.list_for_execution(
                    case.request.task_id, cp_crashed.execution_id
                )
            )
            == 1
        )

        # Independent Verifier proceeds cleanly to VERIFIED.
        verified = await fresh_infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_p0a_execution_receipt_cross_checkpoint_mismatch_fails_closed(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_AFTER_EXECUTE")
    async for fx in _bootstrap(database, monkeypatch, adapter=adapter):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )
        cp_crashed = await infra.checkpoints.get(case.request.task_id, cp_id)
        now = host.store.clock.utc_now()
        ext = ExternalAuthorityResult.build(
            system_name="simulated-sandbox",
            external_operation_id=str(cp_crashed.execution_id),
            authority_status="COMMITTED",
            recorded_at=now,
        )
        # Mismatched checkpoint_id / proposal_id must fail closed on recovery.
        mismatched = ExecutionReceipt.build(
            checkpoint_id=uuid4(),
            task_id=case.request.task_id,
            plan_version_id=cp_crashed.plan_version_id,
            action_node_id=cp_crashed.action_node_id,
            investigation_execution_id=cp_crashed.investigation_execution_id,
            executor=host.identities.repair_executor,
            proposal_id=uuid4(),
            proposal_version=fx["proposal_version"],
            grant_id=fx["grant_id"],
            permit_id=fx["permit"].permit_id,
            execution_id=cp_crashed.execution_id,
            attempt_id=cp_crashed.attempt_id,
            action_id=fx["permit"].action_id,
            operation=fx["permit"].operation.operation,
            target=fx["permit"].operation.target,
            operation_fingerprint=cp_crashed.operation_fingerprint,
            ledger_revision=cp_crashed.ledger_revision,
            capture_artifact_id=cp_crashed.capture_artifact_id,
            capture_digest=cp_crashed.capture_digest,
            started_stage="EXECUTING",
            ended_stage="EXECUTION_RECEIPT_RECORDED",
            started_at=now,
            completed_at=now,
            outcome_status="SUCCEEDED",
            external_authority=ext,
        )
        await infra.receipts.record(mismatched)

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        outcome = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert outcome.decision.classification == "MANUAL_ESCALATION"
        assert outcome.decision.reason == "EXECUTION_RECEIPT_BINDING_MISMATCH"
        assert outcome.checkpoint.stage == "MANUAL_ESCALATION"
        assert outcome.checkpoint.receipt_id is None
        _assert_zero_sandbox_writes(database)


# --- P0-B: Verification Receipt persisted, immediate crash before Checkpoint bind ---


async def test_p0b_verification_receipt_crash_before_checkpoint_bind_recovers_original(
    database, monkeypatch
):
    observer = SimulatedVerificationObserver(recovered=True)
    async for fx in _bootstrap(database, monkeypatch, observer=observer):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        dispatched = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert dispatched.checkpoint.stage == "VERIFICATION_PENDING"
        exec_receipt = dispatched.receipt
        assert exec_receipt is not None

        # Simulate VerificationReceipt committed in PostgreSQL right before crash,
        # while checkpoint.verification_id is still NULL.
        with database[1].begin() as session:
            cap_art = session.get(ArtifactRow, dispatched.checkpoint.capture_artifact_id)
            capture = PreflightCapture.model_validate_json(
                json.dumps(cap_art.content["preflight_capture"])
            )
        sim_obs = build_simulated_observation(capture, recovered=True)
        contract = fx["permit"].effect_contract
        checks = postconditions(contract, capture, sim_obs)
        earlier_time = host.store.clock.utc_now() - timedelta(seconds=5)
        original_vr = VerificationReceipt.build(
            checkpoint_id=dispatched.checkpoint.checkpoint_id,
            execution_receipt_id=exec_receipt.receipt_id,
            task_id=case.request.task_id,
            plan_version_id=dispatched.checkpoint.plan_version_id,
            action_node_id=dispatched.checkpoint.action_node_id,
            investigation_execution_id=dispatched.checkpoint.investigation_execution_id,
            execution_id=exec_receipt.execution_id,
            proposal_id=exec_receipt.proposal_id,
            grant_id=exec_receipt.grant_id,
            permit_id=exec_receipt.permit_id,
            verifier=fx["verifier"],
            executor_actor_id=exec_receipt.executor.actor_id,
            operation_fingerprint=exec_receipt.operation_fingerprint,
            capture_artifact_id=exec_receipt.capture_artifact_id,
            capture_digest=exec_receipt.capture_digest,
            observation_digest=sim_obs.digest(),
            checks=checks,
            verdict="VERIFIED",
            reason="CONTRACT_POSTCONDITIONS_VERIFIED",
            verified_at=earlier_time,
            simulated=True,
        )
        await host.store._run(
            lambda session, _v=infra.verifier, _vr=original_vr: _v._persist_receipt_sync(
                session, _vr
            )
        )
        assert (
            await infra.checkpoints.get(case.request.task_id, cp_id)
        ).verification_id is None

        # Restart a brand-new Verifier instance (later timestamp) and run verify().
        fresh_observer = SimulatedVerificationObserver(recovered=True)
        fresh_infra = host.create_execution_infrastructure(
            adapter=fx["adapter"],
            observer=fresh_observer,
            verifier=fx["verifier"],
            worker_id="restarted-verifier-worker",
            consume_permit=False,
        )
        outcome = await fresh_infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert outcome.verdict == "VERIFIED"
        assert outcome.checkpoint.stage == "VERIFIED"
        assert outcome.checkpoint.verification_id == original_vr.verification_id
        # Exact original VerificationReceipt reused without re-observing or modifying digest!
        assert outcome.receipt == original_vr
        assert outcome.receipt.verification_digest == original_vr.verification_digest
        assert fresh_observer.observe_calls == 0

        stored_list = await fresh_infra.verifier.list_receipts_for_checkpoint(
            case.request.task_id, cp_id
        )
        assert stored_list == [original_vr]

        # Idempotency: calling verify() again returns the exact same receipt.
        again = await fresh_infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert again.receipt == original_vr
        assert again.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_p0b_conflicting_verification_receipts_fail_closed(database, monkeypatch):
    async for fx in _bootstrap(database, monkeypatch):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        dispatched = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        exec_receipt = dispatched.receipt
        assert exec_receipt is not None
        now = host.store.clock.utc_now()

        # Insert two conflicting VerificationReceipts for the same checkpoint directly in PG.
        vr_pass = VerificationReceipt.build(
            checkpoint_id=cp_id,
            execution_receipt_id=exec_receipt.receipt_id,
            task_id=case.request.task_id,
            plan_version_id=dispatched.checkpoint.plan_version_id,
            action_node_id=dispatched.checkpoint.action_node_id,
            investigation_execution_id=dispatched.checkpoint.investigation_execution_id,
            execution_id=exec_receipt.execution_id,
            proposal_id=exec_receipt.proposal_id,
            grant_id=exec_receipt.grant_id,
            permit_id=exec_receipt.permit_id,
            verifier=fx["verifier"],
            executor_actor_id=exec_receipt.executor.actor_id,
            operation_fingerprint=exec_receipt.operation_fingerprint,
            capture_artifact_id=exec_receipt.capture_artifact_id,
            capture_digest=exec_receipt.capture_digest,
            observation_digest="1" * 64,
            checks=(),
            verdict="VERIFIED",
            reason="CONTRACT_POSTCONDITIONS_VERIFIED",
            verified_at=now,
            simulated=True,
        )
        vr_fail = VerificationReceipt.build(
            checkpoint_id=cp_id,
            execution_receipt_id=exec_receipt.receipt_id,
            task_id=case.request.task_id,
            plan_version_id=dispatched.checkpoint.plan_version_id,
            action_node_id=dispatched.checkpoint.action_node_id,
            investigation_execution_id=dispatched.checkpoint.investigation_execution_id,
            execution_id=exec_receipt.execution_id,
            proposal_id=exec_receipt.proposal_id,
            grant_id=exec_receipt.grant_id,
            permit_id=exec_receipt.permit_id,
            verifier=fx["verifier"],
            executor_actor_id=exec_receipt.executor.actor_id,
            operation_fingerprint=exec_receipt.operation_fingerprint,
            capture_artifact_id=exec_receipt.capture_artifact_id,
            capture_digest=exec_receipt.capture_digest,
            observation_digest="2" * 64,
            checks=(),
            verdict="NOT_VERIFIED",
            reason="POSTCONDITIONS_FAILED",
            verified_at=now,
            simulated=True,
        )
        with database[1].begin() as session:
            for vr in (vr_pass, vr_fail):
                host.store._append_claim_event(
                    session,
                    case.request.task_id,
                    dispatched.checkpoint.action_node_id,
                    dispatched.checkpoint.investigation_execution_id,
                    VERIFICATION_RECEIPT_EVENT,
                    vr.verification_id,
                    now,
                    {
                        "receipt_kind": vr.receipt_kind,
                        "checkpoint_id": str(vr.checkpoint_id),
                        "execution_receipt_id": str(vr.execution_receipt_id),
                        "verifier": vr.verifier.model_dump(mode="json"),
                        "receipt": vr.model_dump(mode="json"),
                    },
                )

        with pytest.raises(VerificationError) as exc:
            await infra.verifier.verify(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=fx["verifier"],
            )
        assert exc.value.code == "CONFLICTING_VERIFICATION_RECEIPTS"
        assert (
            await infra.checkpoints.get(case.request.task_id, cp_id)
        ).stage == "VERIFICATION_PENDING"
        _assert_zero_sandbox_writes(database)


# --- P1: consume_permit=True safe same-execution recovery & fail-closed checks ---


async def test_p1_consume_permit_crash_before_execute_recovers_same_execution_once(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Dispatch consumes Permit ONCE, then crashes BEFORE external execution.
        with pytest.raises(SimulatedProcessCrash) as exc:
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )
        assert exc.value.executed_externally is False
        assert adapter.execute_calls == 0

        consumed_events, grant_used = _permit_consumption_stats(
            database, case.request.task_id
        )
        assert consumed_events == 1
        assert grant_used == 1

        # Expire crashed dispatcher lease.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        # 2. Recovery Worker verifies the consumed Permit for exact same execution,
        #    classifies SAFE_RETRY, and retries WITHOUT re-consuming Grant.
        recovered = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.decision.retried is True
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.receipt is not None
        assert recovered.receipt.execution_id == fx["permit"].execution_id
        assert recovered.receipt.retried is True
        assert recovered.receipt.recovered is True
        assert adapter.execute_calls == 1

        # Grant MUST NOT be consumed twice!
        consumed_after, grant_used_after = _permit_consumption_stats(
            database, case.request.task_id
        )
        assert consumed_after == 1
        assert grant_used_after == 1

        # 3. Independent Verifier completes verification.
        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_p1_consume_permit_crash_after_execute_converges_without_replay(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_AFTER_EXECUTE")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash) as exc:
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )
        assert exc.value.executed_externally is True
        assert adapter.execute_calls == 1

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        converged = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert converged.decision.classification == "EXTERNAL_COMPLETED_CONVERGE"
        assert converged.decision.converged is True
        assert converged.checkpoint.stage == "VERIFICATION_PENDING"
        assert adapter.execute_calls == 1

        consumed_events, grant_used = _permit_consumption_stats(
            database, case.request.task_id
        )
        assert consumed_events == 1
        assert grant_used == 1

        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_p1_consume_permit_revoked_approval_rejects_recovery(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )
        assert adapter.execute_calls == 0

        # Operator revokes approval AFTER Permit consumption, BEFORE recovery retry.
        revoked = await host.authorization.revoke_approval(
            case.request.task_id,
            fx["proposal_id"],
            credential=OP_HEADER["Authorization"],
            reason="Emergency operator revoke after crash",
        )
        assert revoked.outcome == "APPROVED"

        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        rec = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert rec.decision.classification == "PERMIT_INVALID"
        assert rec.checkpoint.stage == "BLOCKED"
        assert adapter.execute_calls == 0
        _assert_zero_sandbox_writes(database)


async def test_p1_consume_permit_expired_or_fingerprint_drift_rejects_recovery(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )

        # Expire the consumed Permit deadline + lease before recovery runs.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)
            state_row = session.get(PermissionStateRow, case.request.task_id)
            perm_state = PermissionState.model_validate_json(
                json.dumps(state_row.state)
            )
            permit = perm_state.execution_permits[fx["permit"].permit_id]
            permit.expires_at = permit.expires_at - timedelta(seconds=3600)
            state_row.state = perm_state.model_dump(mode="json")

        rec = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert rec.decision.classification == "PERMIT_INVALID"
        assert rec.decision.reason == "PERMIT_EXPIRED"
        assert rec.checkpoint.stage == "BLOCKED"
        assert adapter.execute_calls == 0
        _assert_zero_sandbox_writes(database)


async def test_p1_consume_permit_fingerprint_drift_rejects_recovery(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )

        # Mutate operation_fingerprint after Permit consumption + expire lease.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)
            row.operation_fingerprint = "b" * 64

        rec = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert rec.decision.classification == "FINGERPRINT_CHANGED"
        assert rec.checkpoint.stage == "BLOCKED"
        assert adapter.execute_calls == 0
        _assert_zero_sandbox_writes(database)


async def test_p1_consume_permit_cannot_be_reused_for_other_execution_or_fresh_dispatch(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("CRASH_BEFORE_EXECUTE")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        with pytest.raises(SimulatedProcessCrash):
            await infra.dispatcher.dispatch(
                task_id=case.request.task_id,
                checkpoint_id=cp_id,
                principal=host.identities.repair_executor,
            )

        cp = await infra.checkpoints.get(case.request.task_id, cp_id)

        # 1. Different execution_id CANNOT reuse the consumed Permit.
        forged_exec_cp = cp.model_copy(update={"execution_id": uuid4()})
        res_other_exec = await infra.dispatcher.verify_consumed_permit_for_recovery(
            checkpoint=forged_exec_cp,
            operation=fx["permit"].operation,
            principal=host.identities.repair_executor,
        )
        assert res_other_exec.outcome == "REJECTED"
        assert res_other_exec.reason == "CONSUMED_PERMIT_SCOPE_MISMATCH"

        # 2. Different operation CANNOT reuse the consumed Permit.
        other_op = OperationProposal(
            target=ResourceIdentity(
                environment_id=case.request.candidate.target.environment_id,
                resource_type=fx["permit"].operation.target.resource_type,
                resource_id=fx["permit"].operation.target.resource_id,
            ),
            operation=fx["permit"].operation.operation,
            parameters={
                **fx["permit"].operation.parameters,
                "expected_generation": 99,
            },
        )
        res_other_op = await infra.dispatcher.verify_consumed_permit_for_recovery(
            checkpoint=cp,
            operation=other_op,
            principal=host.identities.repair_executor,
        )
        assert res_other_op.outcome == "REJECTED"
        assert res_other_op.reason == "CONSUMED_PERMIT_SCOPE_MISMATCH"

        # 3. Direct check_permit(consume=True) STILL rejects PERMIT_CONSUMED (not relaxed!).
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

        # 4. A fresh DISPATCH_READY checkpoint CANNOT reuse the consumed Permit.
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.stage = "DISPATCH_READY"
            row.lease_owner = None
            row.lease_token = None
            row.lease_expires_at = None

        fresh_res = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert fresh_res.status == "BLOCKED"
        assert fresh_res.reason == "PERMIT_CONSUMED"
        assert adapter.execute_calls == 0

        # Ensure EXECUTION_RECEIPT_EVENT count is still 0 (no rogue receipts).
        with database[1].begin() as session:
            assert (
                session.execute(
                    select(func.count())
                    .select_from(PermissionEventRow)
                    .where(
                        PermissionEventRow.task_id == case.request.task_id,
                        PermissionEventRow.kind == EXECUTION_RECEIPT_EVENT,
                    )
                ).scalar_one()
                == 0
            )
        _assert_zero_sandbox_writes(database)


# --- Receipt Lifecycle: multi-attempt TIMEOUT -> NOT_FOUND / COMMITTED & attempt isolation ---


async def test_receipt_lifecycle_01_timeout_then_not_found_safe_retry_succeeds(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("TIMEOUT", "SUCCEEDED")
    async for fx in _bootstrap(database, monkeypatch, adapter=adapter):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Attempt 1 times out -> UNKNOWN_OUTCOME receipt persisted, but checkpoint.receipt_id NOT occupied.
        first = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert first.status == "UNKNOWN_OUTCOME"
        assert first.checkpoint.stage == "UNKNOWN_OUTCOME"
        assert first.checkpoint.receipt_id is None
        assert first.receipt is not None
        assert first.receipt.outcome_status == "TIMEOUT"
        assert first.receipt.unknown_outcome is True
        timeout_receipt = first.receipt
        assert adapter.execute_calls == 1

        # 2. External system confirms attempt 1 never landed (NOT_FOUND).
        adapter._records.pop(fx["permit"].execution_id, None)

        # 3. Recovery Worker classifies SAFE_RETRY -> Attempt 2 SUCCEEDED -> VERIFICATION_PENDING.
        recovered = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.decision.retried is True
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.receipt is not None
        assert recovered.receipt.outcome_status == "SUCCEEDED"
        assert recovered.receipt.receipt_id != timeout_receipt.receipt_id
        assert recovered.receipt.attempt_id != timeout_receipt.attempt_id
        assert recovered.receipt.retried is True
        assert recovered.receipt.retry_count == 1
        assert recovered.receipt.recovered is True
        assert recovered.checkpoint.receipt_id == recovered.receipt.receipt_id
        assert adapter.execute_calls == 2

        # Both historical TIMEOUT receipt and final SUCCEEDED receipt are preserved immutably.
        all_receipts = await infra.receipts.list_for_execution(
            case.request.task_id, fx["permit"].execution_id
        )
        assert len(all_receipts) == 2
        assert all_receipts[0] == timeout_receipt
        assert all_receipts[1] == recovered.receipt

        # Repeated recovery is idempotent (no duplicate receipts or re-execution).
        again = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert again.checkpoint.stage == "VERIFICATION_PENDING"
        assert again.checkpoint.receipt_id == recovered.receipt.receipt_id
        assert adapter.execute_calls == 2
        assert (
            len(
                await infra.receipts.list_for_execution(
                    case.request.task_id, fx["permit"].execution_id
                )
            )
            == 2
        )

        # Independent Verifier verifies cleanly to VERIFIED.
        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_receipt_lifecycle_02_timeout_then_committed_converges_without_replay(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("TIMEOUT")
    async for fx in _bootstrap(database, monkeypatch, adapter=adapter):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Attempt 1 times out -> immutable TIMEOUT receipt persisted, checkpoint.receipt_id unbound.
        first = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert first.status == "UNKNOWN_OUTCOME"
        assert first.checkpoint.stage == "UNKNOWN_OUTCOME"
        assert first.checkpoint.receipt_id is None
        timeout_receipt = first.receipt
        assert timeout_receipt is not None
        assert adapter.execute_calls == 1

        # 2. External system confirms the operation actually COMMITTED.
        adapter.set_external_state(
            fx["permit"].execution_id,
            operation_fingerprint=first.checkpoint.operation_fingerprint,
            target_environment_id=case.request.candidate.target.environment_id,
            authority_status="COMMITTED",
            observed_state={"active_deployment": "consumer-v1", "version": "v1"},
            raw_response={"committed": True},
        )

        # 3. Recovery Worker converges WITHOUT re-executing via an independent convergence receipt.
        converged = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert converged.decision.classification == "EXTERNAL_COMPLETED_CONVERGE"
        assert converged.decision.converged is True
        assert converged.checkpoint.stage == "VERIFICATION_PENDING"
        assert adapter.execute_calls == 1
        assert converged.receipt is not None
        assert converged.receipt.outcome_status == "SUCCEEDED"
        assert converged.receipt.recovered is True
        assert converged.receipt.receipt_id != timeout_receipt.receipt_id
        assert converged.checkpoint.receipt_id == converged.receipt.receipt_id

        # Historical TIMEOUT receipt remains untouched alongside the convergence receipt.
        all_receipts = await infra.receipts.list_for_execution(
            case.request.task_id, fx["permit"].execution_id
        )
        assert len(all_receipts) == 2
        assert all_receipts[0] == timeout_receipt
        assert all_receipts[1] == converged.receipt

        # Repeated recovery is idempotent and does NOT create a third receipt.
        again = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert again.decision.classification == "EXTERNAL_COMPLETED_CONVERGE"
        assert again.checkpoint.stage == "VERIFICATION_PENDING"
        assert again.checkpoint.receipt_id == converged.receipt.receipt_id
        assert adapter.execute_calls == 1
        assert (
            len(
                await infra.receipts.list_for_execution(
                    case.request.task_id, fx["permit"].execution_id
                )
            )
            == 2
        )

        # Independent Verifier verifies cleanly to VERIFIED.
        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)


async def test_receipt_lifecycle_03_historical_attempt_receipt_not_misidentified(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("TIMEOUT", "CRASH_BEFORE_EXECUTE", "SUCCEEDED")
    async for fx in _bootstrap(database, monkeypatch, adapter=adapter):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Attempt 1 produces a TIMEOUT receipt (stored in PG for attempt_1).
        first = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        attempt1_id = first.checkpoint.attempt_id
        attempt1_receipt = first.receipt
        assert attempt1_id is not None and attempt1_receipt is not None

        # 2. External confirms NOT_FOUND; Recovery triggers Attempt 2 which CRASHES BEFORE EXECUTE.
        adapter._records.pop(fx["permit"].execution_id, None)
        with pytest.raises(SimulatedProcessCrash):
            await infra.recovery_worker.recover_one(
                case.request.task_id, cp_id, auto_retry=True
            )
        cp_after_crash = await infra.checkpoints.get(case.request.task_id, cp_id)
        assert cp_after_crash.stage == "EXECUTING"
        assert cp_after_crash.attempt_id is not None
        assert cp_after_crash.attempt_id != attempt1_id
        assert cp_after_crash.receipt_id is None

        # Expire crashed lease if still held; Recovery MUST NOT mistake attempt_1's historical receipt
        # for attempt_2's receipt — it sees attempt_2 has no receipt & external NOT_FOUND -> SAFE_RETRY!
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            if row.lease_expires_at is not None:
                row.lease_expires_at = row.lease_expires_at - timedelta(seconds=60)

        recovered = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.receipt is not None
        assert recovered.receipt.outcome_status == "SUCCEEDED"
        assert recovered.receipt.attempt_id != attempt1_id
        assert recovered.receipt.receipt_id != attempt1_receipt.receipt_id

        # 3. Negative check: if checkpoint.attempt_id mismatches bound receipt's attempt_id,
        #    Recovery MUST reject fail-closed (EXECUTION_RECEIPT_ATTEMPT_MISMATCH).
        with database[1].begin() as session:
            row = session.get(ExecutionCheckpointRow, cp_id)
            row.attempt_id = uuid4()

        mismatch = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert mismatch.decision.classification == "MANUAL_ESCALATION"
        assert mismatch.decision.reason == "EXECUTION_RECEIPT_ATTEMPT_MISMATCH"
        assert mismatch.checkpoint.stage == "MANUAL_ESCALATION"
        _assert_zero_sandbox_writes(database)


async def test_receipt_lifecycle_04_timeout_with_consume_permit_true_recovers_once(
    database, monkeypatch
):
    adapter = SimulatedExecutionAdapter()
    adapter.queue_modes("TIMEOUT", "SUCCEEDED")
    async for fx in _bootstrap(
        database, monkeypatch, adapter=adapter, consume_permit=True
    ):
        case = fx["case"]
        host: RepairHost = fx["host"]
        infra: ExecutionInfrastructure = fx["infra"]
        cp_id = fx["checkpoint"].checkpoint_id

        # 1. Dispatch consumes Permit ONCE, then Attempt 1 returns TIMEOUT.
        first = await infra.dispatcher.dispatch(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=host.identities.repair_executor,
        )
        assert first.status == "UNKNOWN_OUTCOME"
        assert first.checkpoint.receipt_id is None
        assert _permit_consumption_stats(database, case.request.task_id) == (1, 1)

        # 2. External confirms NOT_FOUND -> Recovery SAFE_RETRY reuses consumed Permit once.
        adapter._records.pop(fx["permit"].execution_id, None)
        recovered = await infra.recovery_worker.recover_one(
            case.request.task_id, cp_id, auto_retry=True
        )
        assert recovered.decision.classification == "SAFE_RETRY"
        assert recovered.checkpoint.stage == "VERIFICATION_PENDING"
        assert recovered.receipt is not None
        assert recovered.receipt.outcome_status == "SUCCEEDED"
        assert _permit_consumption_stats(database, case.request.task_id) == (1, 1)

        verified = await infra.verifier.verify(
            task_id=case.request.task_id,
            checkpoint_id=cp_id,
            principal=fx["verifier"],
        )
        assert verified.verdict == "VERIFIED"
        assert verified.checkpoint.stage == "VERIFIED"
        _assert_zero_sandbox_writes(database)
