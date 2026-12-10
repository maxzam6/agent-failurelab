"""Gateway admission with durable PostgreSQL permissions and no Sandbox dispatch."""

import asyncio
import json
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select
from sqlalchemy.exc import SQLAlchemyError
from test_m13_integration import client
from test_repair_authorization import lab
from test_repair_planner import plan, propose
from test_repair_prepare import TRUSTED

from agent.repair import adjudicate_repair_claims
from gateway.authorized_writes import (
    DENIAL_EVENT,
    HANDOFF_EVENT,
    AuthorizedWriteGateway,
)
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import SANDBOX_READ, sandbox_registry
from runtime.models import PermissionEventRow
from runtime.permission_models import AuthorizationResult
from runtime.permissions import _Transaction
from runtime.result_store import LedgerUpdate
from sandbox import operations as operation_contracts
from sandbox.models import operations, services
from sandbox.scenario import CONSUMER, DEMO_SERVICES, GROUP

__all__ = ["client", "lab"]
pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


@pytest.fixture
async def gateway_site(lab):
    approved = await lab.decide()
    assert approved.grant_id
    signed = await lab.issue(approved.grant_id)
    assert isinstance(signed, AuthorizationResult) and signed.permit
    permit = signed.permit
    return lab, AuthorizedWriteGateway(lab.approval, executor=lab.executor), permit


def body(permit):
    return {
        "permit_id": str(permit.permit_id),
        "execution_id": str(permit.execution_id),
        "action_id": permit.action_id,
        "operation": permit.operation.model_dump(mode="json"),
        "effect_contract": permit.effect_contract.model_dump(mode="json"),
    }


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ("missing", "EXECUTION_PERMIT_REQUIRED"),
        ("unknown", "EXECUTION_PERMIT_NOT_FOUND"),
        ("action-id", "ACTION_MISMATCH"),
        ("operation", "ACTION_MISMATCH"),
        ("target", "TARGET_RESOURCE_MISMATCH"),
        ("params", "OPERATION_PARAMETERS_MISMATCH"),
        ("params-coercion", "OPERATION_PARAMETERS_MISMATCH"),
        ("alias", "OPERATION_PARAMETERS_MISMATCH"),
        ("missing-parameter", "OPERATION_PARAMETERS_MISMATCH"),
        ("effect", "EFFECT_CONTRACT_MISMATCH"),
        ("execution", "EXECUTION_ID_MISMATCH"),
        ("forged-authorization", "INVALID_GATEWAY_WRITE_REQUEST"),
        ("duplicate-field", "INVALID_GATEWAY_WRITE_REQUEST"),
    ],
)
async def test_gateway_rejects_nonmatching_intents_and_audits_without_payload(
    gateway_site, database, change, code
):
    lab, gateway, permit = gateway_site
    request = body(permit)
    if change == "missing":
        request.pop("permit_id")
    elif change == "unknown":
        request["permit_id"] = str(uuid4())
    elif change == "action-id":
        request["action_id"] = "unregistered"
    elif change == "operation":
        request["operation"]["operation"] = "READ_STATE"
    elif change == "target":
        request["operation"]["target"]["resource_id"] = "different-service"
    elif change == "params":
        request["operation"]["parameters"]["expected_generation"] = 3
    elif change == "params-coercion":
        request["operation"]["parameters"]["expected_generation"] = 2.0
    elif change == "alias":
        request["operation"]["parameters"]["expectedGeneration"] = request["operation"][
            "parameters"
        ].pop("expected_generation")
    elif change == "missing-parameter":
        request["operation"]["parameters"].pop("expected_current_version")
    elif change == "effect":
        request["effect_contract"]["effects"].append(
            request["effect_contract"]["effects"][0]
        )
    elif change == "execution":
        request["execution_id"] = str(uuid4())
    elif change == "forged-authorization":
        request["authorized"] = True
    elif change == "duplicate-field":
        request = '{"execution_id":"' + str(uuid4()) + '",' + json.dumps(request)[1:]
    result = await gateway.admit(lab.task, request)
    assert (
        result.outcome == "REJECTED"
        and result.reason == code
        and result.handoff is None
    )
    assert await gateway.query(lab.task, permit.execution_id) is None
    audit = await lab.runtime.audit(lab.task)
    [denied] = [row for row in audit["events"] if row["type"] == DENIAL_EVENT]
    assert denied["reason"] == code
    assert "operation" not in denied and "parameters" not in denied
    assert audit["grants"][0]["used"] == 0
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0


@pytest.mark.parametrize(
    "mode", ["expired", "revoked", "consumed", "proposal", "claim", "ledger"]
)
async def test_gateway_reuses_current_permit_validation(gateway_site, test_time, mode):
    lab, gateway, permit = gateway_site
    case = lab.investigation
    if mode == "expired":
        test_time.step(utc=31, mono=31)
    elif mode == "revoked":
        await lab.runtime.revoke(lab.task, permit.grant_id, "Revoked before dispatch.")
    elif mode == "consumed":
        result = await lab.approval.check_permit(
            lab.task,
            permit.permit_id,
            permit.execution_id,
            permit.operation,
            principal=lab.executor,
            consume=True,
        )
        assert result.outcome == "APPROVED"
    elif mode == "proposal":

        async def changed(turn):
            draft = propose(turn.context)
            draft.content["turn"]["selection_reason"] = (
                "Updated proposal must undergo a new approval."
            )
            return draft

        newer = await plan(case, changed)
        assert (
            newer.status == "PREPARED"
            and newer.proposal_id != permit.binding.proposal_id
        )
    elif mode == "claim":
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
    result = await gateway.admit(lab.task, body(permit))
    assert (
        result.outcome == "REJECTED"
        and result.reason
        == {
            "expired": "PERMIT_EXPIRED",
            "revoked": "PERMIT_REVOKED",
            "consumed": "PERMIT_CONSUMED",
            "proposal": "PREPARED_PROPOSAL_SUPERSEDED",
            "claim": "PREPARED_EVIDENCE_CHANGED",
            "ledger": "PREPARED_EVIDENCE_CHANGED",
        }[mode]
    )
    assert await gateway.query(lab.task, permit.execution_id) is None


async def test_concurrent_admission_records_one_execution_without_sandbox_writes(
    gateway_site, database
):
    lab, gateway, permit = gateway_site
    engine = database[0]
    statements = []

    def track(_conn, _cursor, statement, *_):
        statements.append(statement.upper())

    event.listen(engine, "before_cursor_execute", track)
    try:
        admission, second = await asyncio.gather(
            gateway.admit(lab.task, body(permit)),
            gateway.admit(lab.task, body(permit)),
        )
    finally:
        event.remove(engine, "before_cursor_execute", track)
    assert admission.outcome == second.outcome == "APPROVED"
    assert {admission.replayed, second.replayed} == {True, False}
    handoff = admission.handoff
    assert (
        handoff == second.handoff == await gateway.query(lab.task, permit.execution_id)
    )
    assert handoff is not None
    assert handoff.dispatch_state == "PENDING_DISPATCH"
    assert handoff.authorization_result == "PERMIT_CONSUMED"
    assert (
        handoff.execution_id
        == permit.execution_id
        == handoff.operation_binding.operation_id
    )
    assert handoff.operation_binding.idempotency_key == str(permit.execution_id)
    assert handoff.operation_binding.dispatch_deadline == permit.expires_at
    assert (
        handoff.proposal == permit.binding
        and handoff.effect_contract == permit.effect_contract
    )
    assert (
        handoff.action_id == permit.action_id and handoff.operation == permit.operation
    )
    assert not any(
        statement.startswith(
            ("UPDATE SANDBOX.", "INSERT INTO SANDBOX.", "DELETE FROM SANDBOX.")
        )
        for statement in statements
    )
    audit = await lab.runtime.audit(lab.task)
    assert (
        audit["grants"][0]["used"] == 1 and audit["grants"][0]["status"] == "EXHAUSTED"
    )
    assert sum(row["type"] == HANDOFF_EVENT for row in audit["events"]) == 1
    assert (
        sum(row["type"] == "EXECUTION_PERMIT_CONSUMED" for row in audit["events"]) == 1
    )
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0
        assert (
            session.scalar(
                select(services.c.generation).where(services.c.service_id == CONSUMER)
            )
            == 2
        )

    changed = body(permit)
    changed["execution_id"] = str(uuid4())
    assert (await gateway.admit(lab.task, changed)).reason == "EXECUTION_ID_MISMATCH"
    changed = body(permit)
    changed["operation"]["parameters"]["expected_generation"] = 3
    assert (
        await gateway.admit(lab.task, changed)
    ).reason == "OPERATION_PARAMETERS_MISMATCH"
    reordered = json.dumps(dict(reversed(list(body(permit).items()))))
    retry = await gateway.admit(lab.task, reordered)
    assert retry.replayed and retry.handoff == handoff


async def test_handoff_insert_failure_rolls_back_permit_consumption(
    gateway_site, monkeypatch
):
    lab, gateway, permit = gateway_site
    emit = _Transaction.emit

    def interrupt(tx, kind, **fields):
        if kind == HANDOFF_EVENT:
            # Flush both consumption events before simulating a journal failure.
            tx.session.flush()
            raise SQLAlchemyError("deterministic handoff failure")
        return emit(tx, kind, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(_Transaction, "emit", interrupt)
        assert (
            await gateway.admit(lab.task, body(permit))
        ).reason == "GATEWAY_HANDOFF_UNCONFIRMED"
    audit = await lab.runtime.audit(lab.task)
    assert audit["grants"][0]["used"] == 0 and audit["grants"][0]["status"] == "ACTIVE"
    assert not any(
        row["type"] in {HANDOFF_EVENT, "EXECUTION_PERMIT_CONSUMED"}
        for row in audit["events"]
    )
    assert await gateway.query(lab.task, permit.execution_id) is None
    assert (await gateway.admit(lab.task, body(permit))).outcome == "APPROVED"


async def test_lost_commit_acknowledgement_replays_same_execution(
    gateway_site, monkeypatch
):
    lab, gateway, permit = gateway_site
    execute = lab.approval._permit_transaction

    async def after_commit(*args, **kwargs):
        await execute(*args, **kwargs)
        raise SQLAlchemyError("deterministic lost acknowledgement")

    with monkeypatch.context() as patch:
        patch.setattr(lab.approval, "_permit_transaction", after_commit)
        assert (
            await gateway.admit(lab.task, body(permit))
        ).reason == "GATEWAY_HANDOFF_UNCONFIRMED"
    recorded = await gateway.query(lab.task, permit.execution_id)
    assert recorded is not None
    retry = await gateway.admit(lab.task, body(permit))
    assert retry.replayed and retry.handoff == recorded


async def test_agent_cannot_use_another_tasks_permit_or_bind_a_write_gateway(
    gateway_site,
):
    lab, gateway, permit = gateway_site
    with pytest.raises(PermissionError, match="execution service"):
        AuthorizedWriteGateway(lab.approval, executor=lab.runtime._repair.principal)
    other_task = await lab.investigation.runtime.create_task(objective="Unrelated task")
    assert (
        await gateway.admit(other_task, body(permit))
    ).reason == "EXECUTION_PERMIT_NOT_FOUND"
    assert await gateway.query(other_task, permit.execution_id) is None
    assert await gateway.query(lab.task, permit.execution_id) is None


async def test_production_sandbox_denies_direct_writes_and_gateway_reads(
    client, database
):
    assert not any(
        hasattr(operation_contracts, function)
        for function in ("create_test_app", "_reserve", "_change")
    )
    direct = await client.post(
        "/v1/operations",
        json={"authorized": True, "action": "ROLLBACK_DEPLOYMENT"},
    )
    assert direct.status_code == 404
    registry = sandbox_registry(
        client, execution_id=uuid4(), services=DEMO_SERVICES, groups=frozenset({GROUP})
    )
    gateway = ToolExecutor(registry, permissions=frozenset({SANDBOX_READ}))
    response = await gateway.execute(
        "get_service_health", {"service_id": CONSUMER}, reserve_attempt=lambda: True
    )
    assert response.response is not None
    payload = response.response.payload
    assert isinstance(payload, dict) and payload["service_id"] == CONSUMER
    assert all(tool["name"] != "ROLLBACK_DEPLOYMENT" for tool in gateway.catalog())
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0
        assert session.scalar(select(func.count()).select_from(PermissionEventRow)) == 0
