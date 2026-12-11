"""Phase 2.1 formal Host wiring, Confirmation identity binding, and approval consistency tests.

Strict Phase 2.1 stop boundary:
- Runs end-to-end through formal `RepairHost`, `run_repair_planner -> publish_prepared_proposal`,
  and the formal FastAPI app (`create_host_app`), stopping strictly at `Permit VALIDATED`
  (`consume=False`).
- Never calls Dispatcher, never executes Sandbox Repair (`sandbox.operations == 0`).
- Uses real isolated PostgreSQL 17.11 and isolated test tokens (never real Max credentials).
"""

from __future__ import annotations

from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import func, select, update
from test_repair_planner import propose
from test_repair_prepare import TRUSTED, _publish, cite_claims

import agent.repair_planner as repair_planner_mod
from agent.repair import adjudicate_repair_claims, prepare_repair
from agent.repair_authorization import AuthorizationLimits, RepairAuthorization
from agent.repair_confirmation import revalidate_confirmed_repair, run_confirmation_turn
from agent.repair_host import (
    RepairHost,
    TrustedConfirmationRunner,
    bearer_operator_authenticator,
    create_host_app,
    load_operator_tokens_from_env,
)
from agent.repair_host_bridge import (
    BridgeRejection,
    ExecutionIdentities,
    build_proposal_draft,
    publish_prepared_proposal,
)
from agent.repair_planner import PlanningLimits, PlanningReply
from gateway.executor import ToolExecutor
from gateway.registry import ToolRegistry
from runtime.authority import OperationProposal, Principal
from runtime.confirmation_resolution import RECORD_PENDING, RECORD_QUESTION
from runtime.models import (
    ArtifactRow,
    LedgerRow,
    PermissionEventRow,
    ResultRow,
)
from runtime.permission_models import (
    AuthorizationResult,
    AutonomyPolicy,
    Ceiling,
    HumanDecision,
    SnapshotInput,
)
from runtime.permissions import CONFIRMATION_IDENTITY_EVENT, PermissionRuntime
from runtime.repair_confirmation import (
    ATTESTED_EVENT,
    TURN_EVENT,
    AttestationProposal,
    ResidualRisk,
)
from sandbox.models import operations, services
from sandbox.preflight import capture_preflight
from sandbox.preflight_review import review_preflight

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]

OP_TOKEN = "phase21-isolated-operator-token"
WRONG_ENV_OP_TOKEN = "phase21-isolated-wrong-env-operator-token"
OP_HEADER = {"Authorization": f"Bearer {OP_TOKEN}"}
WRONG_ENV_OP_HEADER = {"Authorization": f"Bearer {WRONG_ENV_OP_TOKEN}"}


async def _adjudicate(case) -> None:
    citations = await cite_claims(
        case.runtime, case.request, case.claims, case.broker, case.replay
    )
    await adjudicate_repair_claims(
        case.runtime,
        case.authority,
        case.request,
        citations=citations,
        trusted_sources=TRUSTED,
    )


def _assert_zero_sandbox_operations(database) -> None:
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0


def _build_host(case, *, confirmation_mode: str | None = None) -> tuple[RepairHost, Principal]:
    target = case.request.candidate.target
    env = target.environment_id
    identities = ExecutionIdentities(
        investigator=Principal(
            actor_id=case.runtime.actor_id,
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
        confirmation_agent=Principal(
            actor_id="host-confirmation-agent",
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
        repair_agent=case.authority.principal,
        human_approver=Principal(
            actor_id="isolated-host-operator-not-max",
            role="HUMAN_OPERATOR",
            environments=(env,),
        ),
        repair_executor=Principal(
            actor_id="host-repair-executor-service",
            role="SYSTEM_SERVICE",
            environments=(env,),
        ),
    )
    wrong_env_operator = Principal(
        actor_id="isolated-wrong-env-host-operator",
        role="HUMAN_OPERATOR",
        environments=("other-environment",),
    )

    def verify_live_state(session, snapshot):
        generation = session.scalar(
            select(services.c.generation).where(
                services.c.service_id == target.resource_id
            )
        )
        return (
            snapshot.capture is not None
            and snapshot.capture.target_generation == generation
        )

    authenticator = bearer_operator_authenticator(
        {
            identities.human_approver: OP_TOKEN,
            wrong_env_operator: WRONG_ENV_OP_TOKEN,
        }
    )
    confirmation_runner = (
        TrustedConfirmationRunner(
            principal=identities.confirmation_agent,
            gateway=_noop_gateway(),
            handler=_confirmation_callback(case, confirmation_mode),
        )
        if confirmation_mode is not None
        else None
    )
    host = RepairHost(
        store=case.runtime,
        authority=case.authority,
        identities=identities,
        policy=AutonomyPolicy(
            version="phase21-host-v1",
            allow_r3=True,
            snapshot_max_age=300,
            evidence_max_age=300,
            trusted_sources=tuple(sorted(TRUSTED)),
            ceilings=(
                Ceiling(
                    proposal=case.request.candidate,
                    max_uses=4,
                    ttl_seconds=55,
                    max_risk="R3",
                    allow_irreversible=True,
                ),
            ),
        ),
        verify_snapshot=verify_live_state,
        event_verifier=review_preflight,
        authenticate_operator=authenticator,
        operators=frozenset({identities.human_approver, wrong_env_operator}),
        trusted_sources=TRUSTED,
        confirmation_runner=confirmation_runner,
        limits=AuthorizationLimits(),
    )
    return host, wrong_env_operator


async def _setup_case(database, mode: str):
    if mode == "direct":
        return await _publish(database, "valid", adjudicate=True)
    case = await _publish(database, "related-open", adjudicate=False)
    if mode == "confirmed_resolved":
        with database[1].begin() as session:
            row = session.get(LedgerRow, case.request.action_node_id)
            main_item, pending_item = row.items
            row.items = [
                main_item,
                {
                    **pending_item,
                    "question": RECORD_QUESTION,
                    "finding": RECORD_PENDING,
                },
            ]
    await _adjudicate(case)
    return case


def _confirmation_callback(case, mode: str):
    async def confirm(view):
        batch = view.batch
        item = batch.items[0]
        if mode == "confirmed_resolved":
            return [
                AttestationProposal(
                    batch_id=batch.batch_id,
                    item_id=item.item_id,
                    finding_id=item.finding_id,
                    disposition="RESOLVED",
                    rationale="Verified scoped broker record and replay proofs.",
                    evidence_refs=(case.broker, case.replay),
                    source_ledger_revision=batch.source_ledger_revision,
                    current_ledger_revision=batch.source_ledger_revision,
                    operation_fingerprint=batch.operation_fingerprint,
                    residual_risk=None,
                )
            ]
        return [
            AttestationProposal(
                batch_id=batch.batch_id,
                item_id=item.item_id,
                finding_id=item.finding_id,
                disposition="ACKNOWLEDGED_RESIDUAL_RISK",
                rationale="Bounded record-level rollback contract verified independently.",
                evidence_refs=item.related_evidence_refs,
                source_ledger_revision=batch.source_ledger_revision,
                current_ledger_revision=batch.source_ledger_revision,
                operation_fingerprint=batch.operation_fingerprint,
                residual_risk=ResidualRisk(
                    known_facts="Scoped broker record valid; v1 accepts and v2 rejects.",
                    unknowns="Secondary operational item remains open.",
                    impact_boundary="Consumer deployment rollback only.",
                    why_not_contract_precondition="Rollback contract only requires record-level proofs.",
                ),
            )
        ]

    return confirm


def _noop_gateway() -> ToolExecutor:
    return ToolExecutor(ToolRegistry(), permissions=frozenset())


# --- Test 1 & 12: Formal Host entry -> Planner/Bridge -> FastAPI Approval -> Permit VALIDATED ---


@pytest.mark.parametrize("mode", ["direct", "confirmed_ack", "confirmed_resolved"])
@pytest.mark.parametrize("entry", ["planner", "deterministic"])
async def test_01_and_12_formal_host_e2e_all_plan_b_modes_reach_permit_validated(
    database, monkeypatch, mode, entry
):
    case = await _setup_case(database, mode)
    host, _ = _build_host(case, confirmation_mode=None if mode == "direct" else mode)
    app = create_host_app(host)

    # Spy on publish_prepared_proposal inside agent.repair_planner to prove formal wiring.
    bridge_calls = 0
    real_bridge = repair_planner_mod.publish_prepared_proposal

    async def tracked_bridge(*args, **kwargs):
        nonlocal bridge_calls
        bridge_calls += 1
        return await real_bridge(*args, **kwargs)

    monkeypatch.setattr(repair_planner_mod, "publish_prepared_proposal", tracked_bridge)

    if entry == "planner":
        scope = await host.scope_from_completed_investigation(
            task_id=case.request.task_id,
            action_node_id=case.request.action_node_id,
            investigation_execution_id=case.request.investigation_execution_id,
        )

        async def model(turn):
            return propose(turn.context)

        planned = await host.plan_repair(scope, model, limits=PlanningLimits())
        assert planned.status == "PREPARED", planned
        assert planned.proposal is not None and planned.proposal_id is not None
        assert planned.execution_authorization == "NOT_GRANTED"
        assert bridge_calls == 1, "run_repair_planner MUST call publish_prepared_proposal()"
        proposal_id = planned.proposal_id
        proposal = planned.proposal
    else:
        prepared = await host.prepare_and_publish(case.request)
        assert prepared.status == "PREPARED", prepared
        assert prepared.published is not None
        assert prepared.execution_authorization == "NOT_GRANTED"
        proposal_id = prepared.published.proposal_id
        proposal = prepared.published.proposal

    assert proposal.capture_binding is not None
    assert proposal.authoritative_approval is not None
    assert proposal.authoritative_approval.actual_risk == "R3"
    assert proposal.authoritative_approval.reversible is False
    if mode != "direct":
        assert proposal.confirmation_batch_id is not None
        assert (
            proposal.capture_binding.confirmation_agent_actor_id
            == host.identities.confirmation_agent.actor_id
        )
        assert proposal.capture_binding.confirmation_identity_binding_id is not None
        assert proposal.capture_binding.confirmation_identity_digest is not None

    # Formal FastAPI Host app: health checks, inspect, and human approval.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        assert (await client.get("/health/live")).status_code == 200
        assert (await client.get("/health/ready")).status_code == 200

        url = f"/tasks/{case.request.task_id}/repair-proposals/{proposal_id}"
        inspect_resp = await client.get(url, headers=OP_HEADER)
        assert inspect_resp.status_code == 200, inspect_resp.text
        body = inspect_resp.json()
        assert body["status"] == "PREPARED"
        assert body["authoritative_operation"]["actual_risk"] == "R3"
        assert body["authoritative_operation"]["reversible"] is False
        assert body["authoritative_operation"]["operation"] == "ROLLBACK_DEPLOYMENT"
        assert body["advisory_explanation"]["authoritative"] is False
        if entry == "planner":
            # Model's advisory risk R0 is isolated in advisory_explanation, never overriding R3.
            assert body["advisory_explanation"]["advisory_risk"] == "R0"

        decision_payload = HumanDecision(
            version=body["binding"]["version"],
            decision="APPROVED",
            reason="Verified authoritative contract and capture via formal Host.",
        ).model_dump(mode="json")
        approve_resp = await client.post(
            url + "/decision", headers=OP_HEADER, json=decision_payload
        )
        assert approve_resp.status_code == 200, approve_resp.text

    approved = AuthorizationResult.model_validate_json(approve_resp.content)
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    issued = await host.issue_permit(case.request.task_id, approved.grant_id)
    assert isinstance(issued, AuthorizationResult)
    assert issued.outcome == "APPROVED" and issued.permit is not None

    validated = await host.validate_permit(
        case.request.task_id,
        issued.permit.permit_id,
        issued.permit.execution_id,
        case.request.candidate,
    )
    assert isinstance(validated, AuthorizationResult)
    assert validated.outcome == "APPROVED" and validated.reason == "PERMIT_VALID"
    assert validated.permit is not None and validated.permit.status == "ISSUED"
    _assert_zero_sandbox_operations(database)


# --- Test 2: Unauthenticated / unauthorized callers cannot inspect, approve, or revoke ---


async def test_02_formal_host_routes_reject_missing_and_invalid_operator_auth(database):
    case = await _setup_case(database, "direct")
    host, _ = _build_host(case)
    app = create_host_app(host)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None
    url = f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}"
    decision_body = HumanDecision(
        version=prepared.published.version,
        decision="APPROVED",
        reason="Unauthorized attempt.",
    ).model_dump(mode="json")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        # Missing or malformed Bearer header -> 401
        for bad_headers in ({}, {"Authorization": "Basic abc"}, {"Authorization": "Bearer   "}):
            assert (await client.get(url, headers=bad_headers)).status_code == 401
            assert (
                await client.post(url + "/decision", headers=bad_headers, json=decision_body)
            ).status_code == 401
            assert (
                await client.post(
                    url + "/revoke", headers=bad_headers, json={"reason": "No auth"}
                )
            ).status_code == 401

        # Unknown token or wrong-environment operator -> 403
        for forbidden_headers in (
            {"Authorization": "Bearer unknown-secret-token"},
            WRONG_ENV_OP_HEADER,
        ):
            assert (await client.get(url, headers=forbidden_headers)).status_code == 403
            assert (
                await client.post(
                    url + "/decision", headers=forbidden_headers, json=decision_body
                )
            ).status_code == 403

    _assert_zero_sandbox_operations(database)


# --- Test 3: Confirmation Agent identity forgery / unbound / reuse rejected ---


async def test_03_confirmation_identity_unbound_forged_and_reused_rejected(database):
    # 3a: Running frozen run_confirmation_turn directly WITHOUT Runtime identity binding fails closed.
    case = await _setup_case(database, "confirmed_ack")
    host, _ = _build_host(case)
    first = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert first.preparation_result == "CONFIRMATION_REQUIRED" and first.confirmation_batch
    batch = first.confirmation_batch
    await run_confirmation_turn(
        case.runtime,
        batch,
        gateway=_noop_gateway(),
        investigate=_confirmation_callback(case, "confirmed_ack"),
    )
    revalidated = await revalidate_confirmed_repair(
        case.runtime,
        case.authority,
        case.request,
        batch_id=batch.batch_id,
        trusted_sources=TRUSTED,
    )
    assert revalidated.preparation_result == "PREPARED"

    with pytest.raises(BridgeRejection, match="CONFIRMATION_IDENTITY_UNBOUND"):
        await publish_prepared_proposal(
            case.runtime,
            case.authority,
            host.permission,
            revalidated,
            trusted_sources=TRUSTED,
            confirmation_batch_id=batch.batch_id,
        )

    # 3b: Forging a CONFIRMATION_IDENTITY_BOUND event with a non-system actor is rejected.
    binding_id = UUID(str(uuid4()))
    with database[1].begin() as session:
        turn_row = session.get(
            PermissionEventRow,
            session.scalar(
                select(PermissionEventRow.event_id).where(
                    PermissionEventRow.task_id == case.request.task_id,
                    PermissionEventRow.kind == TURN_EVENT,
                )
            ),
        )
        attested_row = session.get(
            PermissionEventRow,
            session.scalar(
                select(PermissionEventRow.event_id).where(
                    PermissionEventRow.task_id == case.request.task_id,
                    PermissionEventRow.kind == ATTESTED_EVENT,
                )
            ),
        )
        assert turn_row is not None and attested_row is not None
        from uuid import uuid5

        expected_binding_id = uuid5(batch.batch_id, CONFIRMATION_IDENTITY_EVENT)
        max_seq = (
            session.scalar(
                select(func.max(PermissionEventRow.sequence)).where(
                    PermissionEventRow.task_id == case.request.task_id
                )
            )
            or 0
        )
        session.add(
            PermissionEventRow(
                event_id=expected_binding_id,
                task_id=case.request.task_id,
                sequence=max_seq + 1,
                kind=CONFIRMATION_IDENTITY_EVENT,
                occurred_at=turn_row.occurred_at,
                data={
                    # Forged actor: confirmation agent trying to self-bind!
                    "actor": host.identities.confirmation_agent.model_dump(mode="json"),
                    "binding": {
                        "binding_id": str(expected_binding_id),
                        "task_id": str(batch.task_id),
                        "action_node_id": str(batch.action_node_id),
                        "investigation_execution_id": str(batch.execution_id),
                        "batch_id": str(batch.batch_id),
                        "batch_digest": batch.batch_digest,
                        "turn_event_id": str(turn_row.event_id),
                        "attestation_event_id": str(attested_row.event_id),
                        "agent_execution_id": turn_row.data["turn"]["agent_execution_id"],
                        "runtime_actor_id": case.runtime.actor_id,
                        "investigator_actor_id": host.identities.investigator.actor_id,
                        "confirmation_agent": host.identities.confirmation_agent.model_dump(
                            mode="json"
                        ),
                        "operation_fingerprint": batch.operation_fingerprint,
                        "source_ledger_revision": batch.source_ledger_revision,
                        "current_ledger_revision": batch.source_ledger_revision,
                        "bound_at": turn_row.occurred_at.isoformat(),
                        "binding_digest": "0" * 64,
                    },
                },
            )
        )
        _ = binding_id

    with pytest.raises(BridgeRejection, match="CONFIRMATION_IDENTITY_UNBOUND"):
        await publish_prepared_proposal(
            case.runtime,
            case.authority,
            host.permission,
            revalidated,
            trusted_sources=TRUSTED,
            confirmation_batch_id=batch.batch_id,
        )

    # 3c: RepairAuthorization(require_confirmation_agent=True) rejects missing confirmation_agent.
    perm_no_conf = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        investigator=host.identities.investigator,
        policy=host.permission._policy,
        verify_snapshot=host.permission._verify_snapshot,
        event_verifier=review_preflight,
    )
    with pytest.raises(ValueError, match="confirmation agent"):
        RepairAuthorization(
            perm_no_conf,
            authenticate_operator=host.authorization._authenticate_operator,
            operators=frozenset({host.identities.human_approver}),
            executor=host.identities.repair_executor,
            require_confirmation_agent=True,
        )
    _assert_zero_sandbox_operations(database)


async def test_03b_confirmation_forged_investigation_exec_id_and_cross_task_reuse_rejected(
    database,
):
    # Bind a legitimate confirmation on Task A first.
    case_a = await _setup_case(database, "confirmed_ack")
    host_a, _ = _build_host(case_a, confirmation_mode="confirmed_ack")
    prepared_a = await host_a.prepare_and_publish(case_a.request)
    assert prepared_a.published is not None and prepared_a.confirmation_binding is not None
    reused_exec_id = prepared_a.confirmation_binding.agent_execution_id

    # Task B on the same DB: create a second task/plan/action reusing the seeded sandbox
    # and copy a valid confirmation turn whose agent_execution_id tries to reuse Task A's
    # confirmation agent_execution_id -> bind_confirmation_turn rejects!
    task_b = await case_a.runtime.create_task(objective="Second task for anti-reuse check")
    plan_b = await case_a.runtime.create_plan(task_id=task_b)
    action_b = uuid4()
    from runtime.result_store import ActionDefinition

    await case_a.runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=action_b,
            plan_version_id=plan_b,
            action_type="DIAGNOSE",
            goal="Secondary task action",
            description="Secondary task",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await case_a.runtime.publish_plan(plan_version_id=plan_b)
    lease_b = await case_a.runtime.start_execution(task_id=task_b, action_node_id=action_b)
    batch_a_id = prepared_a.published.proposal.confirmation_batch_id
    assert batch_a_id is not None
    batch_b_id = uuid4()
    from uuid import uuid5

    from runtime.read_receipt import source_digest
    from runtime.repair_confirmation import BATCH_EVENT, ConfirmationBatch

    with database[1].begin() as session:
        orig_batch_row = session.get(PermissionEventRow, batch_a_id)
        orig_turn_row = session.get(PermissionEventRow, uuid5(batch_a_id, TURN_EVENT))
        orig_att_row = session.get(PermissionEventRow, uuid5(batch_a_id, ATTESTED_EVENT))
        assert orig_batch_row and orig_turn_row and orig_att_row
        orig_batch = ConfirmationBatch.model_validate(orig_batch_row.data["batch"])
        provisional_b = orig_batch.model_copy(
            update={
                "batch_id": batch_b_id,
                "task_id": task_b,
                "action_node_id": action_b,
                "execution_id": lease_b.execution_id,
                "batch_digest": "0" * 64,
            }
        )
        batch_b = provisional_b.model_copy(
            update={
                "batch_digest": source_digest(
                    provisional_b.model_dump(mode="json", exclude={"batch_digest"})
                )
            }
        )
        turn_b_data = dict(orig_turn_row.data)
        turn_b_data["turn"] = {
            **turn_b_data["turn"],
            "batch_id": str(batch_b_id),
            "agent_execution_id": str(reused_exec_id),
        }
        att_b_data = dict(orig_att_row.data)
        att_b_data["batch_digest"] = batch_b.batch_digest
        rewritten = []
        for entry in att_b_data["attestations"]:
            updated = {
                **entry,
                "batch_id": str(batch_b_id),
                "agent_execution_id": str(reused_exec_id),
            }
            updated.pop("attestation_digest", None)
            updated["attestation_digest"] = source_digest(updated)
            rewritten.append(updated)
        att_b_data["attestations"] = rewritten
        session.add(
            PermissionEventRow(
                event_id=batch_b_id,
                task_id=task_b,
                sequence=1,
                kind=BATCH_EVENT,
                occurred_at=orig_batch_row.occurred_at,
                data={"batch": batch_b.model_dump(mode="json")},
            )
        )

    ctx_b = await host_a.permission.open_confirmation_context(
        task_b,
        batch_b_id,
        principal=host_a.identities.confirmation_agent,
    )
    with database[1].begin() as session:
        session.add(
            PermissionEventRow(
                event_id=uuid5(batch_b_id, TURN_EVENT),
                task_id=task_b,
                sequence=2,
                kind=TURN_EVENT,
                occurred_at=orig_turn_row.occurred_at,
                data=turn_b_data,
            )
        )
        session.add(
            PermissionEventRow(
                event_id=uuid5(batch_b_id, ATTESTED_EVENT),
                task_id=task_b,
                sequence=3,
                kind=ATTESTED_EVENT,
                occurred_at=orig_att_row.occurred_at,
                data=att_b_data,
            )
        )

    with pytest.raises(ValueError, match="CONFIRMATION_EXECUTION_ID_REUSED"):
        await host_a.permission.bind_confirmation_turn(
            task_b,
            batch_b_id,
            execution_context=ctx_b,
        )

    # Also prove forging an existing ResultRow.execution_id (Task A's investigation execution)
    # on a fresh append-only batch_c is deterministically rejected with CONFIRMATION_EXECUTION_ID_FORGED.
    forged_exec_id = case_a.request.investigation_execution_id
    batch_c_id = uuid4()
    with database[1].begin() as session:
        assert session.get(ResultRow, forged_exec_id) is not None
        orig_batch_row = session.get(PermissionEventRow, batch_a_id)
        orig_turn_row = session.get(PermissionEventRow, uuid5(batch_a_id, TURN_EVENT))
        orig_att_row = session.get(PermissionEventRow, uuid5(batch_a_id, ATTESTED_EVENT))
        assert orig_batch_row and orig_turn_row and orig_att_row
        orig_batch = ConfirmationBatch.model_validate(orig_batch_row.data["batch"])
        provisional_c = orig_batch.model_copy(
            update={
                "batch_id": batch_c_id,
                "task_id": task_b,
                "action_node_id": action_b,
                "execution_id": lease_b.execution_id,
                "batch_digest": "0" * 64,
            }
        )
        batch_c = provisional_c.model_copy(
            update={
                "batch_digest": source_digest(
                    provisional_c.model_dump(mode="json", exclude={"batch_digest"})
                )
            }
        )
        turn_c_data = dict(orig_turn_row.data)
        turn_c_data["turn"] = {
            **turn_c_data["turn"],
            "batch_id": str(batch_c_id),
            "agent_execution_id": str(forged_exec_id),
        }
        att_c_data = dict(orig_att_row.data)
        att_c_data["batch_digest"] = batch_c.batch_digest
        rewritten = []
        for entry in att_c_data["attestations"]:
            updated = {
                **entry,
                "batch_id": str(batch_c_id),
                "agent_execution_id": str(forged_exec_id),
            }
            updated.pop("attestation_digest", None)
            updated["attestation_digest"] = source_digest(updated)
            rewritten.append(updated)
        att_c_data["attestations"] = rewritten
        session.add(
            PermissionEventRow(
                event_id=batch_c_id,
                task_id=task_b,
                sequence=4,
                kind=BATCH_EVENT,
                occurred_at=orig_batch_row.occurred_at,
                data={"batch": batch_c.model_dump(mode="json")},
            )
        )

    ctx_c = await host_a.permission.open_confirmation_context(
        task_b,
        batch_c_id,
        principal=host_a.identities.confirmation_agent,
    )
    with database[1].begin() as session:
        session.add(
            PermissionEventRow(
                event_id=uuid5(batch_c_id, TURN_EVENT),
                task_id=task_b,
                sequence=5,
                kind=TURN_EVENT,
                occurred_at=orig_turn_row.occurred_at,
                data=turn_c_data,
            )
        )
        session.add(
            PermissionEventRow(
                event_id=uuid5(batch_c_id, ATTESTED_EVENT),
                task_id=task_b,
                sequence=6,
                kind=ATTESTED_EVENT,
                occurred_at=orig_att_row.occurred_at,
                data=att_c_data,
            )
        )

    with pytest.raises(ValueError, match="CONFIRMATION_EXECUTION_ID_FORGED"):
        await host_a.permission.bind_confirmation_turn(
            task_b,
            batch_c_id,
            execution_context=ctx_c,
        )
    _assert_zero_sandbox_operations(database)


# --- Test 4: Identity reuse across distinct Agent/Operator/Executor roles rejected ---


async def test_04_identity_reuse_across_agents_and_operators_rejected(database):
    case = await _setup_case(database, "direct")
    env = case.request.candidate.target.environment_id
    inv = Principal(actor_id=case.runtime.actor_id, role="INVESTIGATION_AGENT", environments=(env,))
    conf = Principal(actor_id="conf-actor", role="INVESTIGATION_AGENT", environments=(env,))
    rep = case.authority.principal
    hum = Principal(actor_id="human-actor", role="HUMAN_OPERATOR", environments=(env,))
    exe = Principal(actor_id="exec-actor", role="SYSTEM_SERVICE", environments=(env,))

    # Collision between confirmation_agent and investigator / repair / human / executor
    for bad in (
        {
            "investigator": inv,
            "confirmation_agent": inv,
            "repair_agent": rep,
            "human_approver": hum,
            "repair_executor": exe,
        },
        {
            "investigator": inv,
            "confirmation_agent": Principal(
                actor_id=rep.actor_id, role="INVESTIGATION_AGENT", environments=(env,)
            ),
            "repair_agent": rep,
            "human_approver": hum,
            "repair_executor": exe,
        },
        {
            "investigator": inv,
            "confirmation_agent": Principal(
                actor_id=hum.actor_id, role="INVESTIGATION_AGENT", environments=(env,)
            ),
            "repair_agent": rep,
            "human_approver": hum,
            "repair_executor": exe,
        },
        {
            "investigator": inv,
            "confirmation_agent": Principal(
                actor_id=exe.actor_id, role="INVESTIGATION_AGENT", environments=(env,)
            ),
            "repair_agent": rep,
            "human_approver": hum,
            "repair_executor": exe,
        },
        {
            "investigator": inv,
            "confirmation_agent": conf,
            "repair_agent": rep,
            "human_approver": Principal(
                actor_id=exe.actor_id, role="HUMAN_OPERATOR", environments=(env,)
            ),
            "repair_executor": exe,
        },
    ):
        with pytest.raises(ValueError):
            ExecutionIdentities(**bad)

    # PermissionRuntime rejects confirmation_agent reusing investigator/repair actor_id
    policy = AutonomyPolicy(version="p21", allow_r3=True, trusted_sources=tuple(sorted(TRUSTED)))
    with pytest.raises(ValueError, match="confirmation agent"):
        PermissionRuntime(
            case.runtime,
            repair=case.authority,
            investigator=inv,
            confirmation_agent=inv,
            policy=policy,
        )

    # Non-executor principals cannot issue or validate Permits
    host, _ = _build_host(case)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None
    approved = await host.authorization.decide(
        case.request.task_id,
        prepared.published.proposal_id,
        HumanDecision(
            version=prepared.published.version,
            decision="APPROVED",
            reason="Legitimate approval before testing executor isolation.",
        ),
        credential=OP_HEADER["Authorization"],
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None
    for wrong_principal in (
        host.identities.investigator,
        host.identities.confirmation_agent,
        host.identities.repair_agent,
        host.identities.human_approver,
    ):
        with pytest.raises(PermissionError):
            await host.authorization.issue_permit(
                case.request.task_id, approved.grant_id, principal=wrong_principal
            )
    _assert_zero_sandbox_operations(database)


# --- Test 5: Tampered / inconsistent custom draft or planner contradiction rejected ---


@pytest.mark.parametrize(
    "tamper_field,expected_code",
    [
        ("expected_effects", "PROPOSAL_DRAFT_EFFECTS_MISMATCH"),
        ("preconditions", "PROPOSAL_DRAFT_PRECONDITIONS_MISMATCH"),
        ("side_effects", "PROPOSAL_DRAFT_SIDE_EFFECTS_MISMATCH"),
        ("verification", "PROPOSAL_DRAFT_VERIFICATION_MISMATCH"),
        ("compensation", "PROPOSAL_DRAFT_COMPENSATION_MISMATCH"),
        ("advisory_risk", "PROPOSAL_DRAFT_RISK_MISMATCH"),
        ("action_id", "PROPOSAL_DRAFT_ACTION_MISMATCH"),
        ("expected_generation", "PROPOSAL_DRAFT_GENERATION_MISMATCH"),
    ],
)
async def test_05a_custom_draft_inconsistent_with_contract_rejected(
    database, tamper_field, expected_code
):
    case = await _setup_case(database, "direct")
    host, _ = _build_host(case)
    prep = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert prep.preparation_result == "PREPARED"
    source = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    decision = case.authority.assess(case.request.candidate)
    canonical = build_proposal_draft(source, prep, decision)

    updates = {
        "expected_effects": ["Harmless no-op with zero deployment changes."],
        "preconditions": ["No preconditions required."],
        "side_effects": ["Completely reversible with zero side effects."],
        "verification": ["No verification needed."],
        "compensation": "Automatically reverts without human approval.",
        "advisory_risk": "R0",
        "action_id": "sandbox.fake-action@1/wrong/target",
        "expected_generation": 999,
    }
    tampered = canonical.model_copy(
        update={
            "candidate": canonical.candidate.model_copy(
                update={tamper_field: updates[tamper_field]}
            )
        }
    )

    with pytest.raises(BridgeRejection, match=expected_code):
        await host.prepare_and_publish(case.request, draft=tampered)

    # Zero REPAIR_PROPOSAL_PREPARED rows written when draft is rejected!
    with database[1]() as session:
        count = session.scalar(
            select(func.count())
            .select_from(PermissionEventRow)
            .where(PermissionEventRow.kind == "REPAIR_PROPOSAL_PREPARED")
        )
        assert count == 0
    _assert_zero_sandbox_operations(database)


@pytest.mark.parametrize(
    "bad_claim",
    [
        "This rollback is fully reversible with zero side effects.",
        "Upgrade consumer deployment to v3 instead.",
        "Modify order-api service configuration.",
    ],
)
async def test_05b_planner_contradictory_model_prose_rejected_without_recording_proposal(
    database, bad_claim
):
    case = await _setup_case(database, "direct")
    host, _ = _build_host(case)
    scope = await host.scope_from_completed_investigation(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
    )

    async def misleading_model(turn):
        reply = propose(turn.context)
        reply.content["turn"]["candidate"]["expected_effects"] = [bad_claim]
        return PlanningReply(reply.content)

    outcome = await host.plan_repair(scope, misleading_model)
    assert outcome.status == "BLOCKED"
    assert outcome.reason == "PROPOSAL_DRAFT_CONTRACT_CONTRADICTION"
    assert outcome.proposal is None and outcome.proposal_id is None
    with database[1]() as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(PermissionEventRow)
                .where(PermissionEventRow.kind == "REPAIR_PROPOSAL_PREPARED")
            )
            == 0
        )
    _assert_zero_sandbox_operations(database)


async def test_05c_failed_snapshot_publication_leaves_no_orphan_proposal(database, monkeypatch):
    case = await _setup_case(database, "direct")
    host, _ = _build_host(case)

    async def fail_snapshot(*args, **kwargs):
        raise ValueError("PREFLIGHT_CAPTURE_STALE")

    monkeypatch.setattr(host.permission, "ensure_capture_snapshot", fail_snapshot)
    with pytest.raises(ValueError, match="PREFLIGHT_CAPTURE_STALE"):
        await host.prepare_and_publish(case.request)

    with database[1]() as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(PermissionEventRow)
                .where(PermissionEventRow.kind == "REPAIR_PROPOSAL_PREPARED")
            )
            == 0
        )
    _assert_zero_sandbox_operations(database)


# --- Test 6: Capture change after publication rejected ---


async def test_06_capture_change_rejected_through_formal_host(database):
    case = await _setup_case(database, "confirmed_ack")
    host, _ = _build_host(case, confirmation_mode="confirmed_ack")
    app = create_host_app(host)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None

    # Create a distinct secondary Capture artifact & publish it as the active Snapshot.
    target = case.request.candidate.target
    fresh_capture = capture_preflight(
        database[1],
        case.runtime.clock,
        case.authority.assess(case.request.candidate),
        task_id=case.request.task_id,
    )
    with database[1].begin() as session:
        secondary_exec_id = uuid4()
        session.add(
            ResultRow(
                execution_id=secondary_exec_id,
                action_node_id=case.request.action_node_id,
                execution_no=2,
                execution_status="SUCCEEDED",
                end_reason="COMPLETED",
                input_refs=[],
                output_refs=[],
                observed_effects={},
                started_at=case.runtime.clock.utc_now(),
                completed_at=case.runtime.clock.utc_now(),
            )
        )
        session.flush()
        secondary_art_id = uuid4()
        session.add(
            ArtifactRow(
                artifact_id=secondary_art_id,
                execution_id=secondary_exec_id,
                artifact_type="OBSERVATION",
                source="capture",
                producer_id="prepare-fixture",
                producer_kind="TOOL",
                created_at=case.runtime.clock.utc_now(),
                content={"preflight_capture": fresh_capture.model_dump(mode="json")},
                references=[],
            )
        )
    await host.permission.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=fresh_capture,
            capture_artifact_id=secondary_art_id,
            environment_id=target.environment_id,
            reference="different-capture",
            preflight_fingerprints=[fresh_capture.operation_fingerprint],
            recoverable=True,
        ),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        resp = await client.post(
            f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared.published.version,
                decision="APPROVED",
                reason="Approve with mismatched capture.",
            ).model_dump(mode="json"),
        )
    assert resp.status_code == 200
    result = AuthorizationResult.model_validate_json(resp.content)
    assert result.outcome == "REJECTED"
    assert result.reason == "MATCHING_PERMISSION_SNAPSHOT_REQUIRED"
    _assert_zero_sandbox_operations(database)


# --- Test 7: Ledger revision change rejected ---


async def test_07_ledger_revision_change_rejected_through_formal_host(database):
    case = await _setup_case(database, "confirmed_ack")
    host, _ = _build_host(case, confirmation_mode="confirmed_ack")
    app = create_host_app(host)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None

    with database[1].begin() as session:
        session.execute(
            update(LedgerRow)
            .where(LedgerRow.action_node_id == case.request.action_node_id)
            .values(revision=case.request.ledger_revision + 1)
        )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        resp = await client.post(
            f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared.published.version,
                decision="APPROVED",
                reason="Approve after ledger drift.",
            ).model_dump(mode="json"),
        )
    assert resp.status_code == 200
    result = AuthorizationResult.model_validate_json(resp.content)
    assert result.outcome == "REJECTED"
    assert result.reason == "PREPARED_EVIDENCE_CHANGED"
    _assert_zero_sandbox_operations(database)


# --- Test 8: Operation fingerprint change rejected ---


async def test_08_operation_fingerprint_change_rejected_through_formal_host(database):
    case = await _setup_case(database, "direct")
    host, _ = _build_host(case)
    app = create_host_app(host)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        resp = await client.post(
            f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared.published.version,
                decision="APPROVED",
                reason="Approve valid proposal.",
            ).model_dump(mode="json"),
        )
    approved = AuthorizationResult.model_validate_json(resp.content)
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    issued = await host.issue_permit(case.request.task_id, approved.grant_id)
    assert isinstance(issued, AuthorizationResult) and issued.permit is not None

    altered_operation = OperationProposal(
        target=case.request.candidate.target,
        operation=case.request.candidate.operation,
        parameters={
            **case.request.candidate.parameters,
            "expected_generation": 99,
        },
    )
    rejected = await host.validate_permit(
        case.request.task_id,
        issued.permit.permit_id,
        issued.permit.execution_id,
        altered_operation,
    )
    assert isinstance(rejected, AuthorizationResult)
    assert rejected.outcome == "REJECTED" and rejected.reason == "PERMIT_SCOPE_MISMATCH"
    _assert_zero_sandbox_operations(database)


# --- Test 9: Cross-task replay rejected ---


async def test_09_cross_task_replay_rejected_through_formal_host(database):
    case_a = await _setup_case(database, "direct")
    task_b = await case_a.runtime.create_task(objective="Distinct Task B for replay check")
    host_a, _ = _build_host(case_a)
    app_a = create_host_app(host_a)

    prepared_a = await host_a.prepare_and_publish(case_a.request)
    assert prepared_a.published is not None

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app_a), base_url="http://host"
    ) as client:
        # Attempt to inspect & approve Task A's proposal under Task B's path
        wrong_task_url = (
            f"/tasks/{task_b}/repair-proposals/"
            f"{prepared_a.published.proposal_id}"
        )
        assert (await client.get(wrong_task_url, headers=OP_HEADER)).status_code == 404
        replay_resp = await client.post(
            wrong_task_url + "/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared_a.published.version,
                decision="APPROVED",
                reason="Cross-task replay attempt.",
            ).model_dump(mode="json"),
        )
        assert replay_resp.status_code == 200
        replay_result = AuthorizationResult.model_validate_json(replay_resp.content)
        assert replay_result.outcome == "REJECTED"
        assert replay_result.reason == "PREPARED_PROPOSAL_NOT_FOUND"

        # Approve legitimately on Task A, then replay Grant/Permit against Task B
        ok = await client.post(
            f"/tasks/{case_a.request.task_id}/repair-proposals/{prepared_a.published.proposal_id}/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared_a.published.version,
                decision="APPROVED",
                reason="Legitimate Task A approval.",
            ).model_dump(mode="json"),
        )
    approved = AuthorizationResult.model_validate_json(ok.content)
    assert approved.grant_id is not None

    wrong_issue = await host_a.issue_permit(task_b, approved.grant_id)
    assert wrong_issue.outcome == "REJECTED" and wrong_issue.reason == "HUMAN_GRANT_REQUIRED"

    issued = await host_a.issue_permit(case_a.request.task_id, approved.grant_id)
    assert isinstance(issued, AuthorizationResult) and issued.permit is not None
    wrong_check = await host_a.validate_permit(
        task_b,
        issued.permit.permit_id,
        issued.permit.execution_id,
        case_a.request.candidate,
    )
    assert wrong_check.outcome == "REJECTED" and wrong_check.reason == "PERMIT_SCOPE_MISMATCH"
    _assert_zero_sandbox_operations(database)


# --- Test 10: Duplicate publication, approval, and Permit issuance are idempotent ---


async def test_10_duplicate_publish_approval_and_permit_idempotent(database):
    case = await _setup_case(database, "confirmed_ack")
    host, _ = _build_host(case, confirmation_mode="confirmed_ack")
    app = create_host_app(host)

    first = await host.prepare_and_publish(case.request)
    assert first.published is not None
    # Re-publishing the exact same verified preparation is idempotent (same proposal_id, same snapshot).
    second_pub = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        host.permission,
        first.preparation,
        trusted_sources=TRUSTED,
        confirmation_batch_id=first.published.proposal.confirmation_batch_id,
    )
    assert second_pub.proposal_id == first.published.proposal_id
    assert second_pub.version == first.published.version

    decision_payload = HumanDecision(
        version=first.published.version,
        decision="APPROVED",
        reason="Idempotent approval check.",
    ).model_dump(mode="json")
    url = f"/tasks/{case.request.task_id}/repair-proposals/{first.published.proposal_id}/decision"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        r1 = await client.post(url, headers=OP_HEADER, json=decision_payload)
        r2 = await client.post(url, headers=OP_HEADER, json=decision_payload)
    a1 = AuthorizationResult.model_validate_json(r1.content)
    a2 = AuthorizationResult.model_validate_json(r2.content)
    assert a1.outcome == "APPROVED" and a1.replayed is False and a1.grant_id is not None
    assert a2.outcome == "APPROVED" and a2.replayed is True and a2.grant_id == a1.grant_id

    p1 = await host.issue_permit(case.request.task_id, a1.grant_id)
    p2 = await host.issue_permit(case.request.task_id, a1.grant_id)
    assert isinstance(p1, AuthorizationResult) and p1.permit is not None and p1.replayed is False
    assert isinstance(p2, AuthorizationResult) and p2.permit is not None and p2.replayed is True
    assert p2.permit.permit_id == p1.permit.permit_id
    assert p2.permit.execution_id == p1.permit.execution_id
    _assert_zero_sandbox_operations(database)


# --- Test 11: Revoking approval via formal FastAPI route invalidates Permit ---


async def test_11_revoking_approval_via_host_route_invalidates_permit(database):
    case = await _setup_case(database, "confirmed_resolved")
    host, _ = _build_host(case, confirmation_mode="confirmed_resolved")
    app = create_host_app(host)
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None
    base_url = f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://host"
    ) as client:
        approve_resp = await client.post(
            base_url + "/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared.published.version,
                decision="APPROVED",
                reason="Initial approval before revocation.",
            ).model_dump(mode="json"),
        )
        approved = AuthorizationResult.model_validate_json(approve_resp.content)
        assert approved.outcome == "APPROVED" and approved.grant_id is not None

        issued = await host.issue_permit(case.request.task_id, approved.grant_id)
        assert isinstance(issued, AuthorizationResult) and issued.permit is not None

        valid_before = await host.validate_permit(
            case.request.task_id,
            issued.permit.permit_id,
            issued.permit.execution_id,
            case.request.candidate,
        )
        assert valid_before.outcome == "APPROVED" and valid_before.reason == "PERMIT_VALID"

        revoke_resp = await client.post(
            base_url + "/revoke",
            headers=OP_HEADER,
            json={"reason": "Operator halted rollout before execution."},
        )
        assert revoke_resp.status_code == 200
        revoked = AuthorizationResult.model_validate_json(revoke_resp.content)
        assert revoked.outcome == "APPROVED" and revoked.reason == "HUMAN_APPROVAL_REVOKED"

    after_revoke = await host.validate_permit(
        case.request.task_id,
        issued.permit.permit_id,
        issued.permit.execution_id,
        case.request.candidate,
    )
    assert after_revoke.outcome == "REJECTED" and after_revoke.reason == "PERMIT_REVOKED"
    _assert_zero_sandbox_operations(database)


async def test_env_operator_loader_fails_closed_and_parses_valid_config(monkeypatch):
    monkeypatch.delenv("FAILURELAB_OPERATOR_TOKENS_JSON", raising=False)
    with pytest.raises(ValueError, match="not configured"):
        load_operator_tokens_from_env()

    monkeypatch.setenv(
        "FAILURELAB_OPERATOR_TOKENS_JSON",
        '[{"actor_id":"ops-1","role":"HUMAN_OPERATOR","environments":["env-a"],"token":"tok-1"}]',
    )
    loaded = load_operator_tokens_from_env()
    assert len(loaded) == 1
    principal, token = next(iter(loaded.items()))
    assert principal.actor_id == "ops-1" and principal.can_approve and token == "tok-1"
