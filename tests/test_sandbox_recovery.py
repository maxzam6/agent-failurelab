"""Crash windows and recovery against a real isolated PostgreSQL Sandbox."""

import asyncio
from threading import Event
from uuid import uuid4

import pytest
from sqlalchemy import text, update
from sqlalchemy.exc import SQLAlchemyError
from test_gateway_authorization import body
from test_repair_authorization import OPERATOR_CREDENTIAL, authorizer, lab
from test_repair_planner import plan, propose
from test_repair_prepare import TRUSTED, _publish
from test_sandbox_execution import (
    accepted,
    assert_unchanged,
    gateway_site,
    sandbox_state,
)

from agent.repair import adjudicate_repair_claims
from gateway.authorized_writes import AuthorizedWriteGateway
from gateway.dispatcher import (
    RECONCILE_EVENT,
    RESULT_EVENT,
    RETRY_CLAIM_EVENT,
    SandboxDispatcher,
)
from gateway.reconciliation import SandboxRecoveryWorker
from runtime.authority import Principal
from runtime.permission_models import AutonomyPolicy
from runtime.permissions import PermissionRuntime
from runtime.result_store import LedgerUpdate
from sandbox import operation_storage
from sandbox.models import services
from sandbox.scenario import CONSUMER

__all__ = ["accepted", "gateway_site", "lab"]
pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


class WorkerCrashed(Exception):
    pass


async def interrupted(accepted, monkeypatch, *, reason="DISPATCH_CLAIMED"):
    lab, _, permit, dispatcher = accepted
    transaction = lab.approval._permit_transaction

    async def lose_ack(*args, **kwargs):
        result = await transaction(*args, **kwargs)
        if result.reason == reason:
            raise WorkerCrashed
        return result

    with monkeypatch.context() as patch:
        patch.setattr(lab.approval, "_permit_transaction", lose_ack)
        with pytest.raises(WorkerCrashed):
            await dispatcher.dispatch(lab.task, permit.execution_id)
    return await dispatcher.query(lab.task, permit.execution_id)


async def events(lab, event_type):
    return [
        row
        for row in (await lab.runtime.audit(lab.task))["events"]
        if row["type"] == event_type
    ]


async def commit_without_runtime(
    accepted, database, claim, *, reserve_only=False, mismatched=False
):
    lab, gateway, permit, dispatcher = accepted
    handoff = await gateway.query(lab.task, permit.execution_id)
    assert handoff and claim.attempt_id
    # The legacy isolated Sandbox harness can commit separately from Runtime.
    with database[1].begin() as session:
        request = dispatcher._operation_request(session, handoff, claim.attempt_id)
        if mismatched:
            request = request.model_copy(update={"payload_hash": "f" * 64})
        assert operation_storage._reserve_operation(session, request)
        if not reserve_only:
            assert operation_storage._finish_reserved(session, request)


async def test_stale_claim_proof_and_explicit_retry_reuse_original_authorization(
    accepted,
    database,
    test_time,
    monkeypatch,
):
    lab, gateway, permit, dispatcher = accepted
    original = await interrupted(accepted, monkeypatch)
    execution = permit.execution_id
    assert original and original.status == "DISPATCHING" and original.lease_expires_at
    worker = SandboxRecoveryWorker(dispatcher)
    live = await worker.safe_retry(lab.task, execution)
    assert live.reason == "DISPATCH_LEASE_ACTIVE"
    assert await worker.run_once(lab.task) == []
    assert_unchanged(database)

    test_time.step(6, 6)
    [checked] = await worker.run_once(lab.task)
    assert checked.execution and checked.execution.status == "UNKNOWN"
    assert checked.evidence and checked.evidence.verdict == "NOT_EXECUTED"
    assert (
        await dispatcher.dispatch(lab.task, execution)
    ).execution == checked.execution
    assert_unchanged(database)
    recovered = await worker.safe_retry(lab.task, execution)
    assert recovered.execution and recovered.execution.status == "SUCCEEDED"
    assert (
        recovered.execution.execution_id
        == recovered.execution.operation_id
        == execution
    )
    assert recovered.execution.attempt_id != original.attempt_id
    assert recovered.execution.permit_id == permit.permit_id
    assert recovered.evidence and recovered.evidence.verdict == "SUCCEEDED"
    assert (await gateway.admit(lab.task, body(permit))).replayed
    assert (await worker.safe_retry(lab.task, execution)).replayed
    assert sandbox_state(database)[0] == ("consumer-v1", 3)
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1
    [retry] = await events(lab, RETRY_CLAIM_EVENT)
    assert retry["fenced_attempt_id"] == str(original.attempt_id)
    assert retry["inspection"]["verdict"] == "NOT_EXECUTED"


@pytest.mark.parametrize("fault_at", ["before_runtime_result", "during_sandbox"])
async def test_postgres_terminates_execution_transaction_without_partial_writes(
    accepted, database, test_time, monkeypatch, fault_at
):
    lab, _, permit, dispatcher = accepted
    logged = dispatcher._record
    finish = operation_storage._change

    def interrupt_database(session):
        backend = session.scalar(text("SELECT pg_backend_pid()"))
        with database[0].connect() as connection:
            assert connection.scalar(
                text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": backend}
            )
        session.execute(text("SELECT 1"))

    def before_runtime(tx, kind, record):
        if kind == RESULT_EVENT and record.status == "SUCCEEDED":
            interrupt_database(tx.session)
        logged(tx, kind, record)

    def during_sandbox(session, request):
        receipt = finish(session, request)
        interrupt_database(session)
        return receipt

    with monkeypatch.context() as patch:
        if fault_at == "during_sandbox":
            patch.setattr(operation_storage, "_change", during_sandbox)
        else:
            patch.setattr(dispatcher, "_record", before_runtime)
        result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "UNKNOWN"
    assert_unchanged(database)
    test_time.step(6, 6)
    recovered = await SandboxRecoveryWorker(dispatcher).safe_retry(
        lab.task, permit.execution_id
    )
    assert recovered.execution and recovered.execution.status == "SUCCEEDED"
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1


async def test_r2_commit_before_confirmation_has_one_result_and_one_effect(
    accepted, database, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    committed = await interrupted(accepted, monkeypatch, reason="SUCCEEDED")
    assert committed and committed.status == "SUCCEEDED" and committed.receipt
    worker = SandboxRecoveryWorker(dispatcher)
    recovered = await worker.reconcile(lab.task, permit.execution_id)
    assert recovered.execution == committed
    assert recovered.evidence and recovered.evidence.verdict == "SUCCEEDED"
    assert recovered.evidence.receipt_digest == committed.receipt.digest
    assert len(recovered.evidence.change_event_ids) == 1
    assert (await worker.reconcile(lab.task, permit.execution_id)).replayed
    assert (await worker.safe_retry(lab.task, permit.execution_id)).replayed
    assert sandbox_state(database)[0] == ("consumer-v1", 3)
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1
    assert len(await events(lab, RESULT_EVENT)) == 1


async def test_rebuild_runtime_result_from_authoritative_commit_without_terminal(
    accepted, database, test_time, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    original = await interrupted(accepted, monkeypatch)
    await commit_without_runtime(accepted, database, original)
    assert not await events(lab, RESULT_EVENT)
    test_time.step(6, 6)
    recovered = await SandboxRecoveryWorker(dispatcher).safe_retry(
        lab.task, permit.execution_id
    )
    assert recovered.execution and recovered.execution.status == "SUCCEEDED"
    assert original and recovered.execution.attempt_id == original.attempt_id
    assert recovered.execution.receipt
    assert not await events(lab, RETRY_CLAIM_EVENT)
    assert sandbox_state(database)[0] == ("consumer-v1", 3)
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("receipt_missing", "SANDBOX_RECEIPT_MISSING"),
        ("change_missing", "SANDBOX_CHANGE_EVENT_UNVERIFIED"),
        ("binding", "SANDBOX_OPERATION_BINDING_MISMATCH"),
        ("generation", "SANDBOX_DEPLOYMENT_INCONSISTENT"),
    ],
)
async def test_incomplete_or_conflicting_sandbox_evidence_stays_unknown(
    accepted, database, test_time, monkeypatch, fault, reason
):
    lab, _, permit, dispatcher = accepted
    original = await interrupted(accepted, monkeypatch)
    with monkeypatch.context() as patch:
        if fault == "change_missing":
            patch.setattr(operation_storage, "append_changes", lambda *_: None)
        await commit_without_runtime(
            accepted,
            database,
            original,
            reserve_only=fault in {"receipt_missing", "binding"},
            mismatched=fault == "binding",
        )
    if fault == "generation":
        with database[1].begin() as session:
            session.execute(
                update(services)
                .where(services.c.service_id == CONSUMER)
                .values(generation=4)
            )
    expected = sandbox_state(database)
    test_time.step(6, 6)
    worker = SandboxRecoveryWorker(dispatcher)
    result = await worker.safe_retry(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "UNKNOWN"
    assert result.reason == reason
    replay = await worker.reconcile(lab.task, permit.execution_id)
    assert replay.replayed and replay.execution == result.execution
    assert not await events(lab, RETRY_CLAIM_EVENT)
    assert len(await events(lab, RECONCILE_EVENT)) == 1
    assert sandbox_state(database) == expected


async def test_sandbox_read_failure_is_audited_and_cannot_retry(
    accepted, database, test_time, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    await interrupted(accepted, monkeypatch)
    test_time.step(6, 6)

    def unavailable(session, *args, **kwargs):
        session.execute(text("SELECT * FROM sandbox.unavailable_execution_fixture"))

    worker = SandboxRecoveryWorker(dispatcher)
    with monkeypatch.context() as patch:
        patch.setattr("gateway.reconciliation.inspect_operation", unavailable)
        result = await worker.safe_retry(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "UNKNOWN"
    assert result.reason == "SANDBOX_INSPECTION_UNAVAILABLE"
    assert len(await events(lab, RECONCILE_EVENT)) == 1
    assert not await events(lab, RETRY_CLAIM_EVENT)
    assert_unchanged(database)
    recovered = await worker.safe_retry(lab.task, permit.execution_id)
    assert recovered.execution and recovered.execution.status == "SUCCEEDED"


async def test_two_recovery_workers_and_expired_original_attempt_are_fenced(
    accepted, database, test_time, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    old = await interrupted(accepted, monkeypatch)
    assert old and old.attempt_id
    old_attempt = old.attempt_id
    test_time.step(6, 6)

    first, second = await asyncio.gather(
        *(
            SandboxRecoveryWorker(dispatcher).safe_retry(lab.task, permit.execution_id)
            for _ in range(2)
        )
    )
    original = await lab.approval._permit_transaction(
        lab.task,
        permit.permit_id,
        principal=lab.executor,
        work=lambda tx: dispatcher._execute(tx, permit.execution_id, old_attempt),
    )
    fallback = await dispatcher._unconfirmed(
        lab.task, permit.execution_id, old, "Late delivery"
    )
    assert (
        first.execution == second.execution == original.execution == fallback.execution
    )
    assert (
        original.replayed
        and fallback.replayed
        and original.execution.status == "SUCCEEDED"
    )
    assert len(await events(lab, RETRY_CLAIM_EVENT)) == 1
    assert len(await events(lab, RECONCILE_EVENT)) == 1
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1


@pytest.mark.parametrize("boundary", ["cancelled", "permit_expired"])
async def test_recovery_obeys_cancellation_and_consumed_permit_deadline(
    accepted, database, test_time, monkeypatch, boundary
):
    lab, _, permit, dispatcher = accepted
    await interrupted(accepted, monkeypatch)
    revoked = await lab.runtime.revoke(
        lab.task, permit.grant_id, "Existing consumed grant"
    )
    assert revoked.reason == "GRANT_NOT_ACTIVE"
    worker = SandboxRecoveryWorker(dispatcher)
    if boundary == "cancelled":
        test_time.step(6, 6)
        checked = await worker.reconcile(lab.task, permit.execution_id)
        assert checked.evidence and checked.evidence.verdict == "NOT_EXECUTED"
        cancelled = await dispatcher.cancel_pending(
            lab.task, permit.execution_id, credential=OPERATOR_CREDENTIAL
        )
        assert cancelled.reason == "CANCELLED"
    else:
        test_time.step(31, 31)
    denied = await worker.safe_retry(lab.task, permit.execution_id)
    assert denied.execution and denied.execution.status == (
        "CANCELLED" if boundary == "cancelled" else "FAILED"
    )
    if boundary == "permit_expired":
        assert denied.reason == "EXECUTION_BINDING_OR_DEADLINE_INVALID"
    assert_unchanged(database)


async def test_no_effect_closed_operation_is_a_definitive_failure(
    accepted, database, test_time, monkeypatch
):
    lab, gateway, permit, dispatcher = accepted
    claimed = await interrupted(accepted, monkeypatch)
    handoff = await gateway.query(lab.task, permit.execution_id)
    assert claimed and claimed.attempt_id and handoff
    with database[1].begin() as session:
        request = dispatcher._operation_request(session, handoff, claimed.attempt_id)
        assert operation_storage._reserve_operation(session, request)
    test_time.step(31, 31)
    with database[1].begin() as session:
        assert not operation_storage._finish_reserved(session, request)
    result = await SandboxRecoveryWorker(dispatcher).safe_retry(
        lab.task, permit.execution_id
    )
    assert (
        result.execution
        and result.execution.status == "FAILED"
        and result.execution.receipt
    )
    assert result.reason == "DEADLINE_EXPIRED"
    state, [row], effects = sandbox_state(database)
    assert state == ("consumer-v2", 2) and row["state"] == "CLOSED_NO_EFFECT"
    assert not effects and not await events(lab, RETRY_CLAIM_EVENT)


async def test_counterevidence_cannot_enter_recovery_queue(database):
    case = await _publish(database, "broker-counterevidence")

    async def candidate(turn):
        return propose(turn.context)

    result = await plan(case, candidate)
    assert result.status != "PREPARED" and result.proposal_id is None
    assert result.preparation and result.preparation.counterevidence_refs
    env = case.request.candidate.target.environment_id
    runtime = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        policy=AutonomyPolicy(version="stage6b"),
        investigator=Principal(
            actor_id=case.runtime.actor_id,
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
    )
    human = Principal(actor_id="operator", role="HUMAN_OPERATOR", environments=(env,))
    executor = Principal(
        actor_id="dispatcher", role="SYSTEM_SERVICE", environments=(env,)
    )
    approval = authorizer(runtime, human, executor)
    gateway = AuthorizedWriteGateway(approval, executor=executor)
    worker = SandboxRecoveryWorker(SandboxDispatcher(gateway, executor=executor))
    task = case.request.task_id
    execution = uuid4()
    assert await worker.run_once(task) == []
    assert (
        await worker.safe_retry(task, execution)
    ).reason == "GATEWAY_HANDOFF_REQUIRED"
    assert not (await runtime.audit(task))["grants"]
    assert_unchanged(database)


@pytest.mark.parametrize("change", ["claim", "ledger"])
async def test_retry_rechecks_grant_and_current_evidence(
    accepted, database, test_time, monkeypatch, change
):
    lab, _, permit, dispatcher = accepted
    await interrupted(accepted, monkeypatch)
    case = lab.investigation
    if change == "claim":
        await adjudicate_repair_claims(
            case.runtime,
            case.authority,
            case.request,
            citations=[],
            trusted_sources=TRUSTED,
        )
    else:
        lease = await case.runtime.start_execution(
            task_id=lab.task, action_node_id=case.request.action_node_id
        )
        await case.runtime.update_ledger(
            lease=lease,
            update=LedgerUpdate(
                action_node_id=lease.action_node_id,
                execution_id=lease.execution_id,
                update_id=uuid4(),
                expected_revision=case.request.ledger_revision,
                items=[],
                artifact_refs=[],
            ),
        )
    test_time.step(6, 6)
    result = await SandboxRecoveryWorker(dispatcher).safe_retry(
        lab.task, permit.execution_id
    )
    assert result.execution and result.execution.status == "FAILED"
    assert result.reason == "PREPARED_EVIDENCE_CHANGED"
    assert_unchanged(database)


async def test_recovery_acknowledgement_loss_checks_its_own_durable_decision(
    accepted, database, test_time, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    await interrupted(accepted, monkeypatch)
    test_time.step(6, 6)
    worker = SandboxRecoveryWorker(dispatcher)
    transaction = lab.approval._permit_transaction

    async def lose_response(*args, **kwargs):
        await transaction(*args, **kwargs)
        raise SQLAlchemyError("Recovery response lost after commit")

    with monkeypatch.context() as patch:
        patch.setattr(lab.approval, "_permit_transaction", lose_response)
        result = await worker.safe_retry(lab.task, permit.execution_id)
    assert result.replayed and result.decision_id
    assert result.execution and result.execution.status == "SUCCEEDED"
    assert result.evidence and result.evidence.verdict == "SUCCEEDED"
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1
    assert (
        await worker.safe_retry(lab.task, permit.execution_id)
    ).decision_id == result.decision_id


async def test_expiry_does_not_preempt_an_inflight_sandbox_transaction(
    accepted,
    database,
    test_time,
    monkeypatch,
):
    lab, _, permit, dispatcher = accepted
    decision_entered, finish, recovery_entered = Event(), Event(), Event()
    write = dispatcher._write
    task = lab.runtime._runtime._task

    def hold_before_commit(*args):
        result = write(*args)
        decision_entered.set()
        assert finish.wait(10)
        return result

    def signal_lock(*args, **kwargs):
        if decision_entered.is_set() and kwargs.get("lock"):
            recovery_entered.set()
        return task(*args, **kwargs)

    monkeypatch.setattr(dispatcher, "_write", hold_before_commit)
    monkeypatch.setattr(lab.runtime._runtime, "_task", signal_lock)
    dispatch = asyncio.create_task(dispatcher.dispatch(lab.task, permit.execution_id))
    recovery = None
    try:
        assert await asyncio.to_thread(decision_entered.wait, 10)
        test_time.step(6, 6)
        recovery = asyncio.create_task(
            SandboxRecoveryWorker(dispatcher).safe_retry(lab.task, permit.execution_id)
        )
        assert await asyncio.to_thread(recovery_entered.wait, 10)
        assert not recovery.done()
        assert_unchanged(database)
    finally:
        finish.set()
        completed = await dispatch
        recovered = await recovery if recovery else None
    assert recovered and recovered.execution == completed.execution
    assert recovered.evidence and recovered.evidence.verdict == "SUCCEEDED"
    assert not await events(lab, RETRY_CLAIM_EVENT)
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1
