"""Stage 6A integration against PostgreSQL. The fixture is the only write target."""

import asyncio
from threading import Event
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from test_gateway_authorization import body, gateway_site
from test_repair_authorization import OPERATOR_CREDENTIAL, authorizer, lab
from test_repair_planner import plan, propose
from test_repair_prepare import _publish

from agent.repair_authorization import AuthorizationBlocked
from gateway.authorized_writes import AuthorizedWriteGateway
from gateway.dispatcher import CLAIM_EVENT, RESULT_EVENT, SandboxDispatcher
from runtime.authority import Principal
from runtime.permission_models import AutonomyPolicy, HumanDecision
from runtime.permissions import PermissionRuntime
from runtime.read_receipt import source_digest
from sandbox.models import change_events, deployments, operations, services
from sandbox.operation_storage import _reserve_operation
from sandbox.operations import OperationRequest
from sandbox.scenario import CONSUMER

__all__ = ["gateway_site", "lab"]
pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


@pytest.fixture
async def accepted(gateway_site):
    lab, gateway, permit = gateway_site
    response = await gateway.admit(lab.task, body(permit))
    assert response.handoff
    return lab, gateway, permit, SandboxDispatcher(gateway, executor=lab.executor)


def sandbox_state(database):
    with database[1]() as session:
        deployment = session.execute(
            select(services.c.current_deployment_id, services.c.generation).where(
                services.c.service_id == CONSUMER
            )
        ).one()
        ops = session.execute(select(operations)).mappings().all()
        effects = (
            session.execute(
                select(change_events).where(change_events.c.operation_id.is_not(None))
            )
            .mappings()
            .all()
        )
    return deployment, ops, effects


def assert_unchanged(database):
    state, ops, effects = sandbox_state(database)
    assert state == ("consumer-v2", 2)
    assert not ops and not effects


async def test_version_regression_rolls_back_once_and_receipt_is_bound(
    accepted, database
):
    lab, gateway, permit, dispatcher = accepted
    task, execution = lab.task, permit.execution_id
    pending = await dispatcher.query(task, execution)
    assert (
        pending and pending.status == "PENDING_DISPATCH" and pending.attempt_id is None
    )
    assert_unchanged(database)

    returned = await dispatcher.dispatch(task, execution)
    record = returned.execution
    assert returned.outcome == "APPROVED" and record and record.status == "SUCCEEDED"
    assert record.proposal == permit.binding and record.permit_id == permit.permit_id
    assert record.grant_id == permit.grant_id and record.action_id == permit.action_id
    assert record.target == permit.operation.target
    assert record.operation_id == execution and record.receipt and record.attempt_id
    assert (
        record.started_at
        and record.completed_at
        and record.started_at <= record.completed_at
    )

    state, [operation], [effect] = sandbox_state(database)
    assert state == ("consumer-v1", 3)
    assert operation["operation_id"] == execution and operation["state"] == "COMMITTED"
    receipt = operation["receipt"]
    assert record.receipt.operation_id == execution
    assert record.receipt.digest == source_digest(receipt)
    assert receipt["attempt_id"] == str(record.attempt_id)
    assert receipt["after"] == {
        "deployment_id": "consumer-v1",
        "version": "v1",
        "generation": 3,
    }
    assert (
        effect["operation_id"] == execution
        and effect["attempt_id"] == record.attempt_id
    )
    assert effect["after_state"] == receipt["after"]
    with database[1]() as session:
        assert dict(
            session.execute(
                select(deployments.c.deployment_id, deployments.c.status).where(
                    deployments.c.service_id == CONSUMER
                )
            ).all()
        ) == {"consumer-v1": "ACTIVE", "consumer-v2": "SUPERSEDED"}

    replay = await gateway.admit(task, body(permit))
    assert replay.replayed
    assert (await dispatcher.dispatch(task, execution)).replayed
    assert await dispatcher.query(task, execution) == record
    assert sandbox_state(database)[1:] == ([operation], [effect])
    audit = await lab.runtime.audit(task)
    assert [
        row["type"]
        for row in audit["events"]
        if row["type"] in {CLAIM_EVENT, RESULT_EVENT}
    ] == [CLAIM_EVENT, RESULT_EVENT]


async def test_missing_handoff_and_different_id_cannot_execute(gateway_site, database):
    lab, gateway, permit = gateway_site
    dispatcher = SandboxDispatcher(gateway, executor=lab.executor)
    assert (
        await dispatcher.dispatch(lab.task, permit.execution_id)
    ).reason == "GATEWAY_HANDOFF_REQUIRED"
    assert (await gateway.admit(lab.task, body(permit))).handoff
    different = body(permit) | {"execution_id": str(uuid4())}
    assert (await gateway.admit(lab.task, different)).reason == "EXECUTION_ID_MISMATCH"
    assert (await dispatcher.dispatch(lab.task, uuid4())).execution is None
    invalid = body(permit)
    invalid["operation"]["parameters"]["expected_generation"] = 3
    assert (
        await gateway.admit(lab.task, invalid)
    ).reason == "OPERATION_PARAMETERS_MISMATCH"
    assert_unchanged(database)


@pytest.mark.parametrize(
    ("tampered", "reason"),
    [
        ("permit", "CONSUMED_PERMIT_MISMATCH"),
        ("proposal", "CONSUMED_PERMIT_MISMATCH"),
        ("action", "ACTION_MISMATCH"),
        ("target", "TARGET_RESOURCE_MISMATCH"),
        ("parameters", "NORMALIZED_REQUEST_MISMATCH"),
        ("digest", "NORMALIZED_REQUEST_MISMATCH"),
        ("effect", "NORMALIZED_REQUEST_MISMATCH"),
        ("payload", "EXECUTION_BINDING_OR_DEADLINE_INVALID"),
    ],
)
async def test_dispatch_independently_rejects_mismatched_handoff(
    accepted, database, monkeypatch, tampered, reason
):
    lab, gateway, permit, dispatcher = accepted
    read = gateway._read_event
    wrong_permit = uuid4()

    def corrupt(*args):
        intent = read(*args)
        if intent is None:
            return None
        if tampered == "permit":
            return intent.model_copy(update={"permit_id": wrong_permit})
        if tampered == "proposal":
            return intent.model_copy(
                update={
                    "proposal": intent.proposal.model_copy(update={"version": "1" * 64})
                }
            )
        if tampered == "action":
            return intent.model_copy(update={"action_id": "other"})
        if tampered == "target":
            operation = intent.operation.model_copy(
                update={
                    "target": intent.operation.target.model_copy(
                        update={"resource_id": "other"}
                    )
                }
            )
            return intent.model_copy(update={"operation": operation})
        if tampered == "parameters":
            operation = intent.operation.model_copy(
                update={
                    "parameters": intent.operation.parameters
                    | {"expected_generation": 3}
                }
            )
            return intent.model_copy(update={"operation": operation})
        if tampered == "digest":
            return intent.model_copy(update={"normalized_request_digest": "1" * 64})
        if tampered == "effect":
            contract = intent.effect_contract.model_copy(update={"reversible": True})
            return intent.model_copy(update={"effect_contract": contract})
        return intent.model_copy(
            update={
                "operation_binding": intent.operation_binding.model_copy(
                    update={"payload_hash": "1" * 64}
                )
            }
        )

    monkeypatch.setattr(gateway, "_read_event", corrupt)
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert (
        result.reason == reason
        and result.execution
        and result.execution.status == "FAILED"
    )
    assert_unchanged(database)


async def test_stable_claim_allows_only_one_worker(accepted, database, monkeypatch):
    lab, gateway, permit, dispatcher = accepted
    worker_two = SandboxDispatcher(gateway, executor=lab.executor)
    entered, proceed = asyncio.Event(), asyncio.Event()
    transaction = lab.approval._permit_transaction
    calls = 0

    async def pause_before_execution(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            entered.set()
            await asyncio.wait_for(proceed.wait(), 10)
        return await transaction(*args, **kwargs)

    monkeypatch.setattr(lab.approval, "_permit_transaction", pause_before_execution)
    first = asyncio.create_task(dispatcher.dispatch(lab.task, permit.execution_id))
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = await worker_two.dispatch(lab.task, permit.execution_id)
        assert (
            second.replayed
            and second.execution
            and second.execution.status == "DISPATCHING"
        )
        assert_unchanged(database)
    finally:
        proceed.set()
        result = await first
    assert result.execution and result.execution.status == "SUCCEEDED"
    assert len(sandbox_state(database)[1]) == 1


@pytest.mark.parametrize("cancel_first", [True, False])
async def test_revocation_boundary_is_serialized(
    accepted, database, monkeypatch, cancel_first
):
    lab, _, permit, dispatcher = accepted
    # Admission spends the single-use grant under the unchanged Stage 5A rule.
    revoked = await lab.runtime.revoke(
        lab.task, permit.grant_id, "Operator requests revocation"
    )
    assert revoked.reason == "GRANT_NOT_ACTIVE"
    transaction = lab.approval._permit_transaction
    claimed, proceed = asyncio.Event(), asyncio.Event()

    async def pause_after_claim(*args, **kwargs):
        result = await transaction(*args, **kwargs)
        if result.reason == "DISPATCH_CLAIMED":
            claimed.set()
            await asyncio.wait_for(proceed.wait(), 10)
        return result

    if cancel_first:
        monkeypatch.setattr(lab.approval, "_permit_transaction", pause_after_claim)
    else:
        write = dispatcher._write
        started, allow_commit, cancelling = Event(), Event(), Event()
        task_lock = lab.runtime._runtime._task

        def pause_inside_write(*args):
            result = write(*args)
            started.set()
            assert allow_commit.wait(10)
            return result

        def observe_cancel_lock(*args, **kwargs):
            if started.is_set() and kwargs.get("lock"):
                cancelling.set()
            return task_lock(*args, **kwargs)

        monkeypatch.setattr(dispatcher, "_write", pause_inside_write)
        monkeypatch.setattr(lab.runtime._runtime, "_task", observe_cancel_lock)
    run = asyncio.create_task(dispatcher.dispatch(lab.task, permit.execution_id))
    cancel = None
    try:
        if cancel_first:
            await asyncio.wait_for(claimed.wait(), 10)
        else:
            assert await asyncio.to_thread(started.wait, 10)
        cancel = asyncio.create_task(
            dispatcher.cancel_pending(
                lab.task, permit.execution_id, credential=OPERATOR_CREDENTIAL
            )
        )
        if not cancel_first:
            assert await asyncio.to_thread(cancelling.wait, 10)
            assert not cancel.done()
            allow_commit.set()
        cancelled = await cancel
        assert cancelled.reason == (
            "CANCELLED" if cancel_first else "DISPATCH_NO_LONGER_CANCELLABLE"
        )
    finally:
        proceed.set()
        if not cancel_first:
            allow_commit.set()
        executed = await run
        if cancel and not cancel.done():
            await cancel
    assert executed.execution and executed.execution.status == (
        "CANCELLED" if cancel_first else "SUCCEEDED"
    )
    if cancel_first:
        assert_unchanged(database)
    else:
        assert sandbox_state(database)[0] == ("consumer-v1", 3)


async def test_expired_handoff_remains_without_effect(accepted, database, test_time):
    lab, _, permit, dispatcher = accepted
    test_time.step(31, 31)
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "FAILED"
    assert result.reason == "EXECUTION_BINDING_OR_DEADLINE_INVALID"
    assert_unchanged(database)


async def test_direct_write_requires_host_identity_and_persistent_claim(
    accepted, database
):
    lab, gateway, permit, dispatcher = accepted
    handoff = await gateway.query(lab.task, permit.execution_id)
    with pytest.raises(PermissionError):
        SandboxDispatcher(gateway, executor=lab.runtime._repair.principal)
    with pytest.raises(PermissionError):
        await dispatcher.cancel_pending(
            lab.task, permit.execution_id, credential="Bearer fixture-agent"
        )

    def direct(tx):
        assert handoff
        return dispatcher._write(tx, handoff, uuid4())

    with pytest.raises(
        AuthorizationBlocked, match="SANDBOX_INTERNAL_IDENTITY_REQUIRED"
    ):
        await lab.runtime._run(lab.task, direct, actor=lab.runtime._repair.principal)
    with pytest.raises(AuthorizationBlocked, match="DISPATCH_CLAIM_REQUIRED"):
        await lab.runtime._run(lab.task, direct, actor=lab.executor)
    assert_unchanged(database)


async def test_sql_failure_rolls_back_change_receipt_and_false_success(
    accepted, database, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    record = dispatcher._record

    def fail_before_commit(tx, kind, execution):
        if kind == RESULT_EVENT and execution.status == "SUCCEEDED":
            tx.session.execute(text("SELECT 1 / 0"))
        record(tx, kind, execution)

    monkeypatch.setattr(dispatcher, "_record", fail_before_commit)
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert (
        result.execution
        and result.execution.status == "UNKNOWN"
        and result.execution.receipt is None
    )
    assert_unchanged(database)
    assert (
        await dispatcher.dispatch(lab.task, permit.execution_id)
    ).execution == result.execution


async def test_lost_commit_response_reads_durable_receipt_without_second_write(
    accepted, database, monkeypatch
):
    lab, _, permit, dispatcher = accepted
    transaction = lab.approval._permit_transaction

    async def lost_response(*args, **kwargs):
        result = await transaction(*args, **kwargs)
        if result.reason == "SUCCEEDED":
            raise SQLAlchemyError("simulated unavailable Sandbox response")
        return result

    monkeypatch.setattr(lab.approval, "_permit_transaction", lost_response)
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert (
        result.replayed and result.execution and result.execution.status == "SUCCEEDED"
    )
    assert result.execution.receipt
    assert sandbox_state(database)[0] == ("consumer-v1", 3)


async def test_unpaired_operation_is_unknown_and_never_reapplied(accepted, database):
    lab, gateway, permit, dispatcher = accepted
    handoff = await gateway.query(lab.task, permit.execution_id)
    assert handoff
    request = OperationRequest.model_validate(
        {
            **permit.operation.parameters,
            "environment_id": permit.operation.target.environment_id,
            "resource_id": permit.operation.target.resource_id,
            "action": permit.operation.operation,
            "operation_id": permit.execution_id,
            "idempotency_key": handoff.operation_binding.idempotency_key,
            "attempt_id": uuid4(),
            "payload_hash": handoff.operation_binding.payload_hash,
            "deadline": handoff.operation_binding.dispatch_deadline,
        }
    )
    with database[1].begin() as session:
        assert _reserve_operation(session, request)
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "UNKNOWN"
    assert result.reason == "SANDBOX_OPERATION_WITHOUT_RESULT"
    state, [operation], effects = sandbox_state(database)
    assert state == ("consumer-v2", 2) and operation["state"] == "RESERVED"
    assert not effects


async def test_upstream_counterevidence_cannot_create_an_execution(database):
    case = await _publish(database, "broker-counterevidence")

    async def candidate(turn):
        return propose(turn.context)

    proposed = await plan(case, candidate)
    assert proposed.status != "PREPARED" and proposed.proposal_id is None
    assert proposed.preparation and proposed.preparation.counterevidence_refs
    assert any(
        blocker.code == "BROKER_EVIDENCE_CONTRADICTS_ROLLBACK"
        for blocker in proposed.preparation.blockers
    )

    env = case.request.candidate.target.environment_id
    runtime = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        policy=AutonomyPolicy(version="negative-stage6"),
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
    task = case.request.task_id
    verdict = await approval.decide(
        task,
        uuid4(),
        HumanDecision(
            version="1" * 64, decision="APPROVED", reason="Approve exact proposal"
        ),
        credential=OPERATOR_CREDENTIAL,
    )
    assert verdict.outcome == "REJECTED" and verdict.grant_id is None
    assert (
        await approval.issue_permit(task, uuid4(), principal=executor)
    ).outcome == "REJECTED"
    gateway = AuthorizedWriteGateway(approval, executor=executor)
    dispatcher = SandboxDispatcher(gateway, executor=executor)
    execution = uuid4()
    contract = case.authority.assess(case.request.candidate).effect_contract
    assert contract
    assert (
        await gateway.admit(
            task,
            {
                "permit_id": str(uuid4()),
                "execution_id": str(execution),
                "action_id": "sandbox.consumer-rollback@1",
                "operation": case.request.candidate.model_dump(mode="json"),
                "effect_contract": contract.model_dump(mode="json"),
            },
        )
    ).reason == "EXECUTION_PERMIT_NOT_FOUND"
    assert await dispatcher.query(task, execution) is None
    assert (
        await dispatcher.dispatch(task, execution)
    ).reason == "GATEWAY_HANDOFF_REQUIRED"
    assert not (await runtime.audit(task))["grants"]
    assert_unchanged(database)
