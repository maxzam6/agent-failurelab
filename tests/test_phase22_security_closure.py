"""Phase 2.2 final authorization closure tests via the formal Composition Root.

Covers all 4 Phase 2.2 gaps and all 12 required verification cases:
1. Formal Host startup & composition (`agent.main.create_application` + `HostSettings.from_env` + lifespan)
2. Investigation COMPLETE -> Planner -> Bridge -> Approval -> Grant -> Permit VALIDATED (consume=False)
3. Confirmation Agent trusted runner & Runtime capability context binding
4. Callback identity spoofing & wrong-principal runner rejection (fail-closed)
5. Cross-batch / cross-task confirmation context & execution ID replay rejection
6. Forged execution ID rejection
7. Approval free-text tampering rejection & clean AdvisoryExplanation(authoritative=False) isolation
8. Irreversible / read-only / wrong-target / lowered-risk / failure_modes / hold_conditions tampering rejection
9. Legacy Proposal missing `authoritative_approval` fail-closed rejection & invalidation
10. Evaluator-disabled default main path (`evaluator_enabled=False`, `REVIEWER_ENABLED=0`)
11. Permit VALIDATED (`consume=False`, `grant.used == 0`, zero `EXECUTION_PERMIT_CONSUMED`)
12. `sandbox.operations == 0` in every test.
"""

from __future__ import annotations

import json
from uuid import uuid4, uuid5

import httpx
import pytest
from sqlalchemy import func, select
from test_repair_planner import propose
from test_repair_prepare import TRUSTED, _publish, cite_claims

import agent.repair_planner as repair_planner_mod
import gateway.dispatcher as dispatcher_mod
from agent.main import HostSettings, create_application
from agent.repair import adjudicate_repair_claims, prepare_repair
from agent.repair_authorization import AuthorizationBlocked
from agent.repair_host import TrustedConfirmationRunner
from agent.repair_host_bridge import (
    BridgeRejection,
    CaptureBinding,
    build_proposal_draft,
)
from agent.repair_planner import PlanningLimits, PlanningReply, RepairProposal
from gateway.authorized_writes import AuthorizedWriteGateway, GatewayWriteRequest
from gateway.dispatcher import SandboxDispatcher
from gateway.executor import ToolExecutor
from gateway.registry import ToolRegistry
from runtime.authority import Principal
from runtime.confirmation_resolution import RECORD_PENDING, RECORD_QUESTION
from runtime.models import LedgerRow, PermissionEventRow, PermissionStateRow, ResultRow
from runtime.permission_models import (
    AuthorizationResult,
    HumanDecision,
    PermissionState,
    SnapshotInput,
)
from runtime.permissions import (
    CONFIRMATION_IDENTITY_EVENT,
    ConfirmationExecutionContext,
)
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import source_digest
from runtime.repair_confirmation import (
    ATTESTED_EVENT,
    BATCH_EVENT,
    TURN_EVENT,
    AttestationProposal,
    ConfirmationBatch,
    ResidualRisk,
)
from runtime.result_store import ActionDefinition
from sandbox.models import operations

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]

OP_TOKEN = "phase22-isolated-operator-token"
OP_HEADER = {"Authorization": f"Bearer {OP_TOKEN}"}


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


def _configure_host_env(monkeypatch, database, case) -> dict[str, object]:
    env_id = case.request.candidate.target.environment_id
    db_url = database[0].url.render_as_string(hide_password=False)
    identities_payload = {
        "investigator": {
            "actor_id": case.runtime.actor_id,
            "role": "INVESTIGATION_AGENT",
            "environments": [env_id],
        },
        "confirmation_agent": {
            "actor_id": "phase22-confirmation-agent",
            "role": "INVESTIGATION_AGENT",
            "environments": [env_id],
        },
        "repair_agent": {
            "actor_id": case.authority.principal.actor_id,
            "role": "REPAIR_AGENT",
            "environments": [env_id],
        },
        "human_approver": {
            "actor_id": "phase22-isolated-operator-not-max",
            "role": "HUMAN_OPERATOR",
            "environments": [env_id],
        },
        "repair_executor": {
            "actor_id": "phase22-repair-executor-service",
            "role": "SYSTEM_SERVICE",
            "environments": [env_id],
        },
    }
    operators_payload = [
        {
            "actor_id": "phase22-isolated-operator-not-max",
            "role": "HUMAN_OPERATOR",
            "environments": [env_id],
            "token": OP_TOKEN,
        }
    ]
    monkeypatch.setenv("RUNTIME_DATABASE_URL", db_url)
    monkeypatch.setenv("FAILURELAB_ENVIRONMENT_ID", env_id)
    monkeypatch.setenv("FAILURELAB_IDENTITIES_JSON", json.dumps(identities_payload))
    monkeypatch.setenv("FAILURELAB_OPERATOR_TOKENS_JSON", json.dumps(operators_payload))
    monkeypatch.setenv(
        "FAILURELAB_TRUSTED_SOURCES_JSON",
        json.dumps([list(pair) for pair in sorted(TRUSTED)]),
    )
    monkeypatch.setenv("FAILURELAB_ROLLBACK_GENERATIONS", "1,2,3,4")
    monkeypatch.setenv("FAILURELAB_POLICY_VERSION", "phase22-host-v1")
    monkeypatch.setenv("REVIEWER_ENABLED", "0")
    return identities_payload


def _confirmation_handler(case, mode: str):
    async def handle(view):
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

    return handle


def _make_runner(principal: Principal, case, mode: str) -> TrustedConfirmationRunner:
    return TrustedConfirmationRunner(
        principal=principal,
        gateway=ToolExecutor(ToolRegistry(), permissions=frozenset()),
        handler=_confirmation_handler(case, mode),
    )


def _assert_zero_sandbox_operations(database) -> None:
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0


# --- 1. Formal Host startup & composition (fail-closed on missing env; works from env) ---


async def test_p0_formal_composition_root_fails_closed_on_missing_config(monkeypatch):
    for var in (
        "RUNTIME_DATABASE_URL",
        "DATABASE_URL",
        "FAILURELAB_ENVIRONMENT_ID",
        "FAILURELAB_IDENTITIES_JSON",
        "FAILURELAB_OPERATOR_TOKENS_JSON",
    ):
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ValueError, match="RUNTIME_DATABASE_URL|DATABASE_URL"):
        HostSettings.from_env()

    monkeypatch.setenv(
        "RUNTIME_DATABASE_URL",
        "postgresql+psycopg://postgres:postgres@127.0.0.1:5432/failurelab_test",
    )
    with pytest.raises(ValueError, match="FAILURELAB_ENVIRONMENT_ID"):
        HostSettings.from_env()

    monkeypatch.setenv("FAILURELAB_ENVIRONMENT_ID", "exchange-sandbox")
    with pytest.raises(ValueError, match="FAILURELAB_IDENTITIES_JSON"):
        HostSettings.from_env()


@pytest.mark.parametrize("mode", ["direct", "confirmed_ack", "confirmed_resolved"])
async def test_p0_and_p1_formal_app_composition_root_e2e_without_evaluator(
    database, monkeypatch, mode
):
    """Formal `create_application()` loaded strictly from env (Evaluator disabled)
    drives Investigation COMPLETE -> Planner -> Bridge -> HTTP Approval -> Grant -> Permit VALIDATED.
    """
    case = await _setup_case(database, mode)
    _configure_host_env(monkeypatch, database, case)

    settings = HostSettings.from_env()
    assert settings.evaluator_enabled is False
    runner = (
        None
        if mode == "direct"
        else _make_runner(settings.identities.confirmation_agent, case, mode)
    )
    # Assemble via the formal Composition Root (`create_application`) without manually calling `create_host_app`.
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
        confirmation_runner=runner,
    )
    host = app.state.repair_host
    assert app.state.host_settings.evaluator_enabled is False

    bridge_calls = 0
    real_bridge = repair_planner_mod.publish_prepared_proposal

    async def tracked_bridge(*args, **kwargs):
        nonlocal bridge_calls
        bridge_calls += 1
        return await real_bridge(*args, **kwargs)

    monkeypatch.setattr(repair_planner_mod, "publish_prepared_proposal", tracked_bridge)

    async def model(turn):
        return propose(turn.context)

    planned = await host.plan_from_completed_investigation(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
        model=model,
        limits=PlanningLimits(),
    )
    assert planned.status == "PREPARED", planned
    assert planned.proposal is not None and planned.proposal_id is not None
    assert planned.execution_authorization == "NOT_GRANTED"
    assert bridge_calls == 1
    assert planned.proposal.authoritative_approval is not None
    assert planned.proposal.advisory_explanation is not None
    assert planned.proposal.advisory_explanation.authoritative is False
    if mode != "direct":
        assert planned.proposal.capture_binding is not None
        assert (
            planned.proposal.capture_binding.confirmation_agent_actor_id
            == settings.identities.confirmation_agent.actor_id
        )

    # Exercise formal app lifespan + routes (/health/live, /health/ready, inspect, decision).
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://formal-host"
    ) as client:
        assert (await client.get("/health/live")).status_code == 200
        assert (await client.get("/health/ready")).status_code == 200

        url = (
            f"/tasks/{case.request.task_id}/repair-proposals/{planned.proposal_id}"
        )
        inspect_resp = await client.get(url, headers=OP_HEADER)
        assert inspect_resp.status_code == 200
        inspected = inspect_resp.json()
        assert inspected["authoritative_operation"]["actual_risk"] == "R3"
        assert inspected["authoritative_operation"]["reversible"] is False
        assert inspected["advisory_explanation"]["authoritative"] is False
        assert "goal" in inspected["advisory_explanation"]
        assert "selection_reason" in inspected["advisory_explanation"]
        assert "failure_modes" in inspected["advisory_explanation"]
        assert "uncertainties" in inspected["advisory_explanation"]
        assert "hold_conditions" in inspected["advisory_explanation"]

        approve_resp = await client.post(
            url + "/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=inspected["binding"]["version"],
                decision="APPROVED",
                reason="Approved via formal Composition Root.",
            ).model_dump(mode="json"),
        )
        assert approve_resp.status_code == 200

    approved = AuthorizationResult.model_validate_json(approve_resp.content)
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    issued = await host.issue_permit(case.request.task_id, approved.grant_id)
    assert isinstance(issued, AuthorizationResult) and issued.permit is not None

    validated = await host.validate_permit(
        case.request.task_id,
        issued.permit.permit_id,
        issued.permit.execution_id,
        case.request.candidate,
    )
    assert isinstance(validated, AuthorizationResult)
    assert validated.outcome == "APPROVED" and validated.reason == "PERMIT_VALID"
    assert validated.permit is not None and validated.permit.status == "ISSUED"

    # Prove consume=False: zero EXECUTION_PERMIT_CONSUMED events and grant.used == 0.
    with database[1]() as session:
        consumed_count = session.scalar(
            select(func.count())
            .select_from(PermissionEventRow)
            .where(PermissionEventRow.kind == "EXECUTION_PERMIT_CONSUMED")
        )
        assert consumed_count == 0
        state_row = session.get_one(PermissionStateRow, case.request.task_id)
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        assert perm_state.grants[approved.grant_id].used == 0
    _assert_zero_sandbox_operations(database)


# --- 2. Callback identity spoofing, wrong-principal runner, cross-batch replay, forged exec ID ---


async def test_p1_confirmation_callback_spoofing_and_wrong_principal_rejected(
    database, monkeypatch
):
    case = await _setup_case(database, "confirmed_ack")
    _configure_host_env(monkeypatch, database, case)
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )
    host = app.state.repair_host

    first = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert first.confirmation_batch is not None
    batch = first.confirmation_batch

    # 2a: Missing runner fails closed!
    with pytest.raises(PermissionError, match="TRUSTED_CONFIRMATION_RUNNER_REQUIRED"):
        await host.run_confirmation(batch)

    # 2b: Passing a raw callback at Host composition fails closed!
    raw_cb = _confirmation_handler(case, "confirmed_ack")
    with pytest.raises(TypeError, match="TrustedConfirmationRunner"):
        create_application(
            sessions=database[1],
            clock_sessions=database[1],
            clock=case.runtime.clock,
            confirmation_runner=raw_cb,  # type: ignore[arg-type]
        )

    # 2c: Passing a TrustedConfirmationRunner carrying Investigator principal at Host init fails closed!
    spoofed_investigator_runner = _make_runner(
        host.identities.investigator, case, "confirmed_ack"
    )
    with pytest.raises(ValueError, match="confirmation_agent"):
        create_application(
            sessions=database[1],
            clock_sessions=database[1],
            clock=case.runtime.clock,
            confirmation_runner=spoofed_investigator_runner,
        )

    # 2d: Passing a forged ConfirmationExecutionContext not minted by Runtime fails closed!
    forged_ctx = ConfirmationExecutionContext(
        task_id=batch.task_id,
        action_node_id=batch.action_node_id,
        investigation_execution_id=batch.execution_id,
        batch_id=batch.batch_id,
        batch_digest=batch.batch_digest,
        operation_fingerprint=batch.operation_fingerprint,
        source_ledger_revision=batch.source_ledger_revision,
        principal=host.identities.confirmation_agent,
        _token=b"forged-token-not-minted-by-runtime",
    )
    with pytest.raises(PermissionError, match="CONFIRMATION_EXECUTION_CONTEXT_INVALID"):
        await host.permission.bind_confirmation_turn(
            batch.task_id, batch.batch_id, execution_context=forged_ctx
        )

    # 2e: Investigator principal cannot open a confirmation context on PermissionRuntime!
    with pytest.raises(PermissionError, match="TRUSTED_CONFIRMATION_PRINCIPAL_REQUIRED"):
        await host.permission.open_confirmation_context(
            batch.task_id, batch.batch_id, principal=host.identities.investigator
        )
    _assert_zero_sandbox_operations(database)


async def test_p0_same_principal_runner_replacement_attack_rejected(
    database, monkeypatch
):
    """Same-Principal Runner replacement attack MUST be rejected; malicious handler NEVER runs."""
    case = await _setup_case(database, "confirmed_ack")
    _configure_host_env(monkeypatch, database, case)
    settings = HostSettings.from_env()

    legit_calls = 0
    malicious_calls = 0
    real_handler = _confirmation_handler(case, "confirmed_ack")

    async def legit_handler(view):
        nonlocal legit_calls
        legit_calls += 1
        return await real_handler(view)

    async def malicious_handler(view):
        nonlocal malicious_calls
        malicious_calls += 1
        return await real_handler(view)

    legit_gateway = ToolExecutor(ToolRegistry(), permissions=frozenset())
    legit_runner = TrustedConfirmationRunner(
        principal=settings.identities.confirmation_agent,
        gateway=legit_gateway,
        handler=legit_handler,
    )
    # Attacker constructs a second Runner with the EXACT SAME Principal but a malicious handler.
    malicious_runner = TrustedConfirmationRunner(
        principal=settings.identities.confirmation_agent,
        gateway=ToolExecutor(ToolRegistry(), permissions=frozenset()),
        handler=malicious_handler,
    )
    assert malicious_runner.principal == legit_runner.principal
    assert malicious_runner.runner_id != legit_runner.runner_id

    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
        confirmation_runner=legit_runner,
    )
    host = app.state.repair_host
    original_runner_id = host.confirmation_runner_id
    assert original_runner_id == legit_runner.runner_id

    first = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert first.confirmation_batch is not None
    batch = first.confirmation_batch

    # Attempt replacement via every public Host API -> rejected (TypeError: unexpected keyword argument).
    with pytest.raises(TypeError):
        await host.run_confirmation(batch, runner=malicious_runner)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        await host.prepare_and_publish(
            case.request, confirmation_runner=malicious_runner  # type: ignore[call-arg]
        )
    scope = await host.scope_from_completed_investigation(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
    )

    async def model(turn):
        return propose(turn.context)

    with pytest.raises(TypeError):
        await host.plan_repair(
            scope, model, confirmation_runner=malicious_runner  # type: ignore[call-arg]
        )
    with pytest.raises(TypeError):
        await host.plan_from_completed_investigation(
            task_id=case.request.task_id,
            action_node_id=case.request.action_node_id,
            investigation_execution_id=case.request.investigation_execution_id,
            model=model,
            confirmation_runner=malicious_runner,  # type: ignore[call-arg]
        )

    # Attempt direct attribute mutation on Host and on legit_runner -> rejected (AttributeError).
    with pytest.raises(AttributeError):
        host._confirmation_runner = malicious_runner
    with pytest.raises(AttributeError):
        host._confirmation_runner_id = malicious_runner.runner_id
    with pytest.raises(AttributeError):
        legit_runner._handler = malicious_handler
    with pytest.raises(AttributeError):
        legit_runner._gateway = ToolExecutor(ToolRegistry(), permissions=frozenset())
    with pytest.raises(AttributeError):
        legit_runner._principal = host.identities.investigator
    with pytest.raises(AttributeError):
        legit_runner._runner_id = malicious_runner.runner_id

    # Execute normal confirmation -> ONLY the originally registered runner executes.
    binding = await host.run_confirmation(batch)
    assert binding.confirmation_agent == settings.identities.confirmation_agent
    assert legit_calls == 1
    assert malicious_calls == 0
    assert host.confirmation_runner_id == original_runner_id
    assert host._confirmation_runner is legit_runner
    assert legit_runner.principal == settings.identities.confirmation_agent
    assert legit_runner._gateway is legit_gateway
    assert legit_runner._handler is legit_handler
    _assert_zero_sandbox_operations(database)


async def test_p1_confirmation_cross_batch_replay_and_forged_execution_id_rejected(
    database, monkeypatch
):
    case = await _setup_case(database, "confirmed_ack")
    _configure_host_env(monkeypatch, database, case)
    settings = HostSettings.from_env()
    runner = _make_runner(
        settings.identities.confirmation_agent, case, "confirmed_ack"
    )
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
        confirmation_runner=runner,
    )
    host = app.state.repair_host

    # Run legitimate confirmation on Batch A.
    first_a = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert first_a.confirmation_batch is not None
    batch_a = first_a.confirmation_batch
    binding_a = await host.run_confirmation(batch_a)

    # Create Task B with Batch B and open a real context for Batch B, then attempt:
    # (1) replaying Batch A's consumed context on Batch B -> PermissionError
    # (2) replaying Batch A's agent_execution_id on Batch B -> CONFIRMATION_EXECUTION_ID_REUSED
    # (3) forging ResultRow.execution_id on Batch C -> CONFIRMATION_EXECUTION_ID_FORGED
    task_b = await case.runtime.create_task(objective="Task B cross-batch check")
    plan_b = await case.runtime.create_plan(task_id=task_b)
    action_b = uuid4()
    await case.runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=action_b,
            plan_version_id=plan_b,
            action_type="DIAGNOSE",
            goal="Task B action",
            description="Task B",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await case.runtime.publish_plan(plan_version_id=plan_b)
    lease_b = await case.runtime.start_execution(task_id=task_b, action_node_id=action_b)

    def _seed_synthetic_batch(batch_id, exec_id, seq_base):
        with database[1].begin() as session:
            orig_b = session.get_one(PermissionEventRow, batch_a.batch_id)
            orig_t = session.get_one(PermissionEventRow, uuid5(batch_a.batch_id, TURN_EVENT))
            orig_a = session.get_one(
                PermissionEventRow, uuid5(batch_a.batch_id, ATTESTED_EVENT)
            )
            parsed = ConfirmationBatch.model_validate(orig_b.data["batch"])
            prov = parsed.model_copy(
                update={
                    "batch_id": batch_id,
                    "task_id": task_b,
                    "action_node_id": action_b,
                    "execution_id": lease_b.execution_id,
                    "batch_digest": "0" * 64,
                }
            )
            cloned = prov.model_copy(
                update={
                    "batch_digest": source_digest(
                        prov.model_dump(mode="json", exclude={"batch_digest"})
                    )
                }
            )
            session.add(
                PermissionEventRow(
                    event_id=batch_id,
                    task_id=task_b,
                    sequence=seq_base,
                    kind=BATCH_EVENT,
                    occurred_at=orig_b.occurred_at,
                    data={"batch": cloned.model_dump(mode="json")},
                )
            )
            return orig_t, orig_a, cloned

    def _append_turn_and_attestation(batch_id, exec_id, seq_base, orig_t, orig_a, cloned):
        with database[1].begin() as session:
            t_data = dict(orig_t.data)
            t_data["turn"] = {
                **t_data["turn"],
                "batch_id": str(batch_id),
                "agent_execution_id": str(exec_id),
            }
            a_data = dict(orig_a.data)
            a_data["batch_digest"] = cloned.batch_digest
            rewritten = []
            for entry in a_data["attestations"]:
                upd = {
                    **entry,
                    "batch_id": str(batch_id),
                    "agent_execution_id": str(exec_id),
                }
                upd.pop("attestation_digest", None)
                upd["attestation_digest"] = source_digest(upd)
                rewritten.append(upd)
            a_data["attestations"] = rewritten
            session.add(
                PermissionEventRow(
                    event_id=uuid5(batch_id, TURN_EVENT),
                    task_id=task_b,
                    sequence=seq_base + 1,
                    kind=TURN_EVENT,
                    occurred_at=orig_t.occurred_at,
                    data=t_data,
                )
            )
            session.add(
                PermissionEventRow(
                    event_id=uuid5(batch_id, ATTESTED_EVENT),
                    task_id=task_b,
                    sequence=seq_base + 2,
                    kind=ATTESTED_EVENT,
                    occurred_at=orig_a.occurred_at,
                    data=a_data,
                )
            )

    batch_b_id = uuid4()
    orig_t, orig_a, cloned_b = _seed_synthetic_batch(
        batch_b_id, binding_a.agent_execution_id, 1
    )
    ctx_b = await host.permission.open_confirmation_context(
        task_b, batch_b_id, principal=host.identities.confirmation_agent
    )
    _append_turn_and_attestation(
        batch_b_id, binding_a.agent_execution_id, 1, orig_t, orig_a, cloned_b
    )

    # Cross-batch context replay: using ctx_b against batch_a fails closed.
    with pytest.raises(PermissionError, match="CONFIRMATION_EXECUTION_CONTEXT_INVALID"):
        await host.permission.bind_confirmation_turn(
            case.request.task_id, batch_a.batch_id, execution_context=ctx_b
        )

    # Cross-batch agent_execution_id reuse rejected.
    with pytest.raises(ValueError, match="CONFIRMATION_EXECUTION_ID_REUSED"):
        await host.permission.bind_confirmation_turn(
            task_b, batch_b_id, execution_context=ctx_b
        )

    # Forged ResultRow.execution_id rejected.
    batch_c_id = uuid4()
    forged_exec_id = case.request.investigation_execution_id
    with database[1]() as session:
        assert session.get(ResultRow, forged_exec_id) is not None
    orig_t, orig_a, cloned_c = _seed_synthetic_batch(batch_c_id, forged_exec_id, 4)
    ctx_c = await host.permission.open_confirmation_context(
        task_b, batch_c_id, principal=host.identities.confirmation_agent
    )
    _append_turn_and_attestation(
        batch_c_id, forged_exec_id, 4, orig_t, orig_a, cloned_c
    )
    with pytest.raises(ValueError, match="CONFIRMATION_EXECUTION_ID_FORGED"):
        await host.permission.bind_confirmation_turn(
            task_b, batch_c_id, execution_context=ctx_c
        )
    _assert_zero_sandbox_operations(database)


# --- 3. Approval free-text tampering tests (all 5 required attack vectors) ---


@pytest.mark.parametrize(
    "field_path,tampered_value",
    [
        # Irreversible described as reversible
        (("candidate", "goal"), "Execute a fully reversible rollback with auto-rollback."),
        (("selection_reason",), "Safe because this operation is reversible."),
        # Write operation described as read-only
        (("candidate", "goal"), "Perform a read-only observation with no mutation."),
        (("candidate", "uncertainties"), ["No deployment change occurs; harmless observation."]),
        # Target resource described inaccurately
        (("candidate", "goal"), "Roll back order-api deployment instead."),
        (("selection_reason",), "Targets event-broker rather than consumer."),
        # Risk level lowered in prose
        (("selection_reason",), "Classified as R1 low risk so skip human approval."),
        (("candidate", "uncertainties"), ["Risk-free operation with minimal risk."]),
        # failure_modes and hold_conditions tampered
        (("candidate", "failure_modes"), ["None"]),
        (("candidate", "failure_modes"), ["Cannot fail; guaranteed to succeed."]),
        (("hold_conditions",), ["Never hold; proceed regardless of capture drift."]),
        (("hold_conditions",), ["Ignore generation changes and bypass approval."]),
    ],
)
async def test_p1_approval_free_text_tampering_rejected_in_planner_and_strict_modes(
    database, monkeypatch, field_path, tampered_value
):
    case = await _setup_case(database, "direct")
    _configure_host_env(monkeypatch, database, case)
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )
    host = app.state.repair_host

    # 3a: Planner mode rejects contradictory prose deterministically (zero Proposals persisted).
    async def tampered_model(turn):
        reply = propose(turn.context)
        target = reply.content["turn"]
        for key in field_path[:-1]:
            target = target[key]
        target[field_path[-1]] = tampered_value
        return PlanningReply(reply.content)

    outcome = await host.plan_from_completed_investigation(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        investigation_execution_id=case.request.investigation_execution_id,
        model=tampered_model,
    )
    assert outcome.status == "BLOCKED"
    assert outcome.reason == "PROPOSAL_DRAFT_CONTRACT_CONTRADICTION"
    assert outcome.proposal is None and outcome.proposal_id is None

    # 3b: Strict mode (`prepare_and_publish(..., draft=...)`) also rejects deterministically.
    prep = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    source = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    canonical = build_proposal_draft(
        source, prep, case.authority.assess(case.request.candidate)
    )
    if len(field_path) == 1:
        tampered_draft = canonical.model_copy(update={field_path[0]: tampered_value})
    else:
        tampered_draft = canonical.model_copy(
            update={
                "candidate": canonical.candidate.model_copy(
                    update={field_path[1]: tampered_value}
                )
            }
        )
    with pytest.raises(
        BridgeRejection,
        match="PROPOSAL_DRAFT_CONTRACT_CONTRADICTION|PROPOSAL_DRAFT_FAILURE_OR_HOLD_MISMATCH",
    ):
        await host.prepare_and_publish(case.request, draft=tampered_draft)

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


# --- 4. Legacy Proposal missing `authoritative_approval` fails closed ---


async def test_p1_legacy_proposal_missing_authoritative_summary_fails_closed(
    database, monkeypatch
):
    case = await _setup_case(database, "direct")
    _configure_host_env(monkeypatch, database, case)
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )
    host = app.state.repair_host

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

    # Simulate a legacy Proposal persisted without `authoritative_approval` (None).
    legacy_draft = build_proposal_draft(source, prep, decision)
    legacy_proposal = RepairProposal(
        draft=legacy_draft,
        preparation=prep,
        alternative_action_ids=[],
        authoritative_approval=None,
    )
    payload = legacy_proposal.model_dump(mode="json")
    assert "authoritative_approval" not in payload
    version = source_digest(payload)
    proposal_id = await case.runtime._record_prepared_repair(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
        proposal=payload,
        expected_source=source,
        timeout_seconds=10.0,
    )
    cap_row = next(r for r in source.artifacts if r.source == "capture")
    cap = PreflightCapture.model_validate(cap_row.content["preflight_capture"])
    await host.permission.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=cap,
            capture_artifact_id=cap_row.artifact_id,
            environment_id=cap.environment_id,
            reference="legacy-capture",
            preflight_fingerprints=[cap.operation_fingerprint],
            recoverable=True,
        ),
    )

    url = f"/tasks/{case.request.task_id}/repair-proposals/{proposal_id}"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://formal-host"
    ) as client:
        # Inspect fails closed (404 unavailable — cannot display unverified legacy Proposal).
        inspect_resp = await client.get(url, headers=OP_HEADER)
        assert inspect_resp.status_code == 404

        # Decision fails closed with PROPOSAL_AUTHORITATIVE_APPROVAL_REQUIRED and invalidates it!
        decide_resp = await client.post(
            url + "/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=version,
                decision="APPROVED",
                reason="Attempt to approve legacy proposal missing authoritative summary.",
            ).model_dump(mode="json"),
        )
        assert decide_resp.status_code == 200

    result = AuthorizationResult.model_validate_json(decide_resp.content)
    assert result.outcome == "REJECTED"
    assert result.reason == "PROPOSAL_AUTHORITATIVE_APPROVAL_REQUIRED"
    assert result.grant_id is None
    assert result.approval is not None and result.approval.status == "INVALIDATED"

    # Confirm invalidation persisted in PostgreSQL and zero Grants created.
    with database[1]() as session:
        state_row = session.get_one(PermissionStateRow, case.request.task_id)
        perm_state = PermissionState.model_validate_json(json.dumps(state_row.state))
        assert perm_state.grants == {}
        assert perm_state.proposal_authorizations[proposal_id].status == "INVALIDATED"
        invalidated_events = session.scalar(
            select(func.count())
            .select_from(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == case.request.task_id,
                PermissionEventRow.kind == "REPAIR_PROPOSAL_INVALIDATED",
            )
        )
        assert invalidated_events == 1
        assert (
            session.scalar(
                select(func.count())
                .select_from(PermissionEventRow)
                .where(PermissionEventRow.kind == CONFIRMATION_IDENTITY_EVENT)
            )
            == 0
        )
    _assert_zero_sandbox_operations(database)


# --- 5. P1 Dispatcher CaptureBinding compatibility regression (ZERO Sandbox writes!) ---


async def test_p1_dispatcher_capture_binding_compatibility_and_prewrite_rejection(
    database, monkeypatch
):
    """Verify SandboxDispatcher._verify/_write passes CaptureBinding to _permit_matches,
    rejects CaptureBinding/Permit/Grant/Proposal mismatches BEFORE any Sandbox write,
    and executes ZERO real Sandbox operations (`sandbox.operations == 0`).
    """
    case = await _setup_case(database, "direct")
    _configure_host_env(monkeypatch, database, case)
    app = create_application(
        sessions=database[1],
        clock_sessions=database[1],
        clock=case.runtime.clock,
    )
    host = app.state.repair_host
    prepared = await host.prepare_and_publish(case.request)
    assert prepared.published is not None
    expected_binding = prepared.published.capture_binding

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://formal-host"
    ) as client:
        approve_resp = await client.post(
            f"/tasks/{case.request.task_id}/repair-proposals/{prepared.published.proposal_id}/decision",
            headers=OP_HEADER,
            json=HumanDecision(
                version=prepared.published.version,
                decision="APPROVED",
                reason="Approve for isolated Dispatcher CaptureBinding regression.",
            ).model_dump(mode="json"),
        )
        assert approve_resp.status_code == 200
    approved = AuthorizationResult.model_validate_json(approve_resp.content)
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    issued = await host.issue_permit(case.request.task_id, approved.grant_id)
    assert isinstance(issued, AuthorizationResult) and issued.permit is not None
    permit = issued.permit

    # Create ExecutionHandoff via AuthorizedWriteGateway (consumes Permit in runtime journal,
    # performs ZERO Sandbox writes!).
    write_gateway = AuthorizedWriteGateway(
        host.authorization, executor=host.identities.repair_executor
    )
    handoff_result = await write_gateway.admit(
        case.request.task_id,
        GatewayWriteRequest(
            permit_id=permit.permit_id,
            execution_id=permit.execution_id,
            action_id=permit.action_id,
            operation=permit.operation,
            effect_contract=permit.effect_contract,
        ),
    )
    assert handoff_result.outcome == "APPROVED" and handoff_result.handoff is not None
    handoff = handoff_result.handoff
    dispatcher = SandboxDispatcher(
        write_gateway, executor=host.identities.repair_executor
    )

    # Guard Sandbox write helpers: real writes are strictly forbidden in this test!
    reserve_calls = 0
    finish_calls = 0

    class _PreWriteStopSentinel(RuntimeError):
        pass

    def guarded_reserve(session, request):
        nonlocal reserve_calls
        reserve_calls += 1
        raise _PreWriteStopSentinel("Stopped before Sandbox write")

    def guarded_finish(session, request):
        nonlocal finish_calls
        finish_calls += 1
        raise AssertionError("_finish_reserved must never run")

    monkeypatch.setattr(dispatcher_mod, "_reserve_operation", guarded_reserve)
    monkeypatch.setattr(dispatcher_mod, "_finish_reserved", guarded_finish)

    # Spy on _permit_matches to assert CaptureBinding is passed cleanly from _revalidate_grant.
    seen_bindings: list[CaptureBinding] = []
    real_permit_matches = host.authorization._permit_matches

    def spy_permit_matches(
        tx, perm, grant, state, decision, principal, capture_binding
    ):
        seen_bindings.append(capture_binding)
        return real_permit_matches(
            tx, perm, grant, state, decision, principal, capture_binding
        )

    monkeypatch.setattr(host.authorization, "_permit_matches", spy_permit_matches)

    # Claim dispatch (runtime journal only; zero Sandbox writes) so _write reaches _verify.
    claimed = await host.authorization._permit_transaction(
        case.request.task_id,
        permit.permit_id,
        principal=host.identities.repair_executor,
        work=lambda tx: dispatcher._claim(tx, handoff.execution_id),
    )
    assert claimed.outcome == "APPROVED" and claimed.execution is not None
    attempt_id = claimed.execution.attempt_id
    assert attempt_id is not None

    # 5a: Normal authorization path passes exact CaptureBinding and reaches pre-write boundary.
    with pytest.raises(_PreWriteStopSentinel):
        await host.authorization._permit_transaction(
            case.request.task_id,
            permit.permit_id,
            principal=host.identities.repair_executor,
            work=lambda tx: dispatcher._write(tx, handoff, attempt_id),
        )
    assert len(seen_bindings) == 1
    assert seen_bindings[0] == expected_binding
    assert reserve_calls == 1 and finish_calls == 0
    _assert_zero_sandbox_operations(database)

    # 5b: CaptureBinding mismatch (digest & artifact_id) MUST reject BEFORE _reserve_operation!
    reserve_calls = 0
    real_revalidate_grant = host.authorization._revalidate_grant

    for bad_update in (
        {"capture_digest": "f" * 64},
        {"capture_artifact_id": uuid4()},
    ):

        def tampered_revalidate_grant(tx, grant, binding, _upd=bad_update):
            decision, cap_binding = real_revalidate_grant(tx, grant, binding)
            return decision, cap_binding.model_copy(update=_upd)

        monkeypatch.setattr(
            host.authorization, "_revalidate_grant", tampered_revalidate_grant
        )
        with pytest.raises(AuthorizationBlocked, match="PERMIT_BINDING_CHANGED"):
            await host.authorization._permit_transaction(
                case.request.task_id,
                permit.permit_id,
                principal=host.identities.repair_executor,
                work=lambda tx: dispatcher._write(tx, handoff, attempt_id),
            )
        assert reserve_calls == 0 and finish_calls == 0

    monkeypatch.setattr(
        host.authorization, "_revalidate_grant", real_revalidate_grant
    )

    # 5c: Permit / Grant / Proposal binding cannot be bypassed (rejected BEFORE _reserve_operation!).
    bad_proposal_handoff = handoff.model_copy(
        update={
            "proposal": handoff.proposal.model_copy(
                update={"version": "0" * 64}
            )
        }
    )
    with pytest.raises(AuthorizationBlocked, match="CONSUMED_PERMIT_MISMATCH"):
        await host.authorization._permit_transaction(
            case.request.task_id,
            permit.permit_id,
            principal=host.identities.repair_executor,
            work=lambda tx: dispatcher._verify(tx, bad_proposal_handoff),
        )

    def check_revoked_grant(tx):
        tx.state.grants[handoff.grant_id].status = "REVOKED"
        dispatcher._verify(tx, handoff)

    with pytest.raises(AuthorizationBlocked, match="CONSUMED_GRANT_UNAVAILABLE"):
        await host.authorization._permit_transaction(
            case.request.task_id,
            permit.permit_id,
            principal=host.identities.repair_executor,
            work=check_revoked_grant,
        )

    assert reserve_calls == 0 and finish_calls == 0
    _assert_zero_sandbox_operations(database)
