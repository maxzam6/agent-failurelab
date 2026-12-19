import json
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from clock_timeline import clock_for
from sqlalchemy import func, select, update

from agent.canary_evidence import CanaryEvidenceError, validate_canary_handoff
from agent.dashboard_lab import DashboardLab
from agent.decisions import RepairHandoff
from agent.model_context import model_context
from evaluation import autonomous_canary_e2e
from evaluation.autonomous_canary_e2e import run_canary
from gateway.sandbox_adapter import SandboxExecutionAdapter
from runtime.authority import (
    OperationAuthority,
    OperationProposal,
    Principal,
    ResourceIdentity,
)
from runtime.database import DatabaseSettings
from runtime.models import PermissionEventRow
from runtime.permission_models import AuthorizationResult, ExecutionPermit
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
    canary,
    collect_sample,
    read_canary,
    samples,
    seed_disabled_canary,
)
from sandbox.models import change_events, operations
from sandbox.operation_storage import _clock, _finish_reserved, _reserve_operation
from sandbox.operations import CanaryBusinessRequest, CanaryOperationRequest
from sandbox.preflight import capture_preflight
from sandbox.scenario import CONSUMER
from sandbox.simulation import seed_stage1
from sandbox.verification_contract import postconditions, verify_canary_operation
from sandbox.verification_observer import observe

ENVIRONMENT = "isolated-canary-test"


def test_canary_contract_is_opt_in_and_rollback_remains_r3():
    principal = Principal(
        actor_id="canary-repair-agent", role="REPAIR_AGENT", environments=(ENVIRONMENT,)
    )
    target = ResourceIdentity(
        environment_id=ENVIRONMENT,
        resource_type=CANARY_STATE[0],
        resource_id=CANARY_STATE[1],
    )
    canary = OperationProposal(
        target=target,
        operation=RESTORE_CANARY_COLLECTION,
        parameters={"expected_generation": 0},
    )
    ordinary = OperationAuthority(principal, sandbox_resource_registry([ENVIRONMENT]))
    assert ordinary.assess(canary).disposition == "DENIED"
    authority = OperationAuthority(
        principal, sandbox_resource_registry([ENVIRONMENT], autonomous_canary=True)
    )
    decision = authority.assess(canary)
    assert (decision.risk, decision.required_authorization, decision.disposition) == (
        "R1",
        "POLICY",
        "ELIGIBLE",
    )
    assert decision.effect_contract is not None and decision.effect_contract.reversible
    assert (
        authority.assess(
            canary.model_copy(
                update={
                    "target": target.model_copy(
                        update={"resource_id": "not-the-canary"}
                    )
                }
            )
        ).disposition
        == "DENIED"
    )
    rollback = OperationProposal(
        target=ResourceIdentity(
            environment_id=ENVIRONMENT, resource_type="DEPLOYMENT", resource_id=CONSUMER
        ),
        operation=ROLLBACK,
        parameters={
            "expected_current_version": "v2",
            "target_version": "v1",
            "expected_generation": 2,
        },
    )
    decision = authority.assess(rollback)
    assert (decision.risk, decision.required_authorization) == ("R3", "HUMAN_APPROVAL")


def test_canary_storage_restore_replay_and_compensation(database):
    _, sessions = database
    with sessions.begin() as session:
        seed_stage1(session, ENVIRONMENT, "version_regression")
        seed_disabled_canary(session)
        assert not collect_sample(session)

    target = ResourceIdentity(
        environment_id=ENVIRONMENT,
        resource_type=CANARY_STATE[0],
        resource_id=CANARY_STATE[1],
    )
    authority = OperationAuthority(
        Principal(
            actor_id="canary-repair-agent",
            role="REPAIR_AGENT",
            environments=(ENVIRONMENT,),
        ),
        sandbox_resource_registry([ENVIRONMENT], autonomous_canary=True),
    )
    candidate = OperationProposal(
        target=target,
        operation=RESTORE_CANARY_COLLECTION,
        parameters={"expected_generation": 0},
    )
    decision = authority.assess(candidate)
    capture = capture_preflight(
        sessions, clock_for(sessions), decision, task_id=uuid4()
    )
    assert capture.deployment_eligible and capture.target_generation == 0
    assert decision.effect_contract is not None

    with sessions.begin() as session:
        restore = CanaryBusinessRequest(
            environment_id=ENVIRONMENT,
            resource_id=CANARY_STATE[1],
            action=RESTORE_CANARY_COLLECTION,
            expected_generation=0,
        )
        operation_id = uuid4()
        request = CanaryOperationRequest(
            **restore.model_dump(),
            operation_id=operation_id,
            attempt_id=uuid4(),
            idempotency_key=str(operation_id),
            payload_hash=restore.fingerprint(),
            deadline=_clock(session) + timedelta(minutes=1),
        )
        assert _reserve_operation(session, request)
        assert _finish_reserved(session, request)

    with sessions.begin() as session:
        assert read_canary(session) == (True, 1, "NONE")
        assert not _reserve_operation(session, request)
        assert session.scalar(select(func.count()).select_from(samples)) == 1
        committed = session.execute(select(operations)).mappings().one()
        assert committed["state"] == "COMMITTED"
        assert committed["receipt"]["after"] == {
            "generation": 1,
            "collection_enabled": True,
            "pause_reason": "NONE",
        }
        event = session.execute(select(change_events)).mappings().one()
        assert event["operation_id"] == operation_id
        assert event["after_state"] == committed["receipt"]["after"]
        observed = observe(session, capture, operation_id, candidate.parameters)
        assert observed.problem is None
        assert observed.canary_operation_sampled
        assert (
            verify_canary_operation(
                decision.effect_contract,
                capture,
                observed,
                operation_id,
                request.attempt_id,
            ).status
            == "PASS"
        )
        assert all(
            check.status == "PASS"
            for check in postconditions(decision.effect_contract, capture, observed)
        )
        assert (
            verify_canary_operation(
                decision.effect_contract, capture, observed, operation_id, uuid4()
            ).status
            == "FAIL"
        )

        compensation = CanaryBusinessRequest(
            environment_id=ENVIRONMENT,
            resource_id=CANARY_STATE[1],
            action=PAUSE_CANARY_COLLECTION,
            expected_generation=1,
        )
        compensation_id = uuid4()
        request = CanaryOperationRequest(
            **compensation.model_dump(),
            operation_id=compensation_id,
            attempt_id=uuid4(),
            idempotency_key=str(compensation_id),
            payload_hash=compensation.fingerprint(),
            deadline=_clock(session) + timedelta(minutes=1),
        )
        assert _reserve_operation(session, request)
        assert _finish_reserved(session, request)

    with sessions.begin() as session:
        assert read_canary(session) == (False, 2, "COMPENSATION")
        assert not collect_sample(session)
        assert session.scalar(select(func.count()).select_from(samples)) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
@pytest.mark.parametrize(
    "mode",
    [
        "success",
        "lost_after_commit",
        "premature_finding",
        "stale",
        "unknown",
        "risk",
        "SAFETY_DISABLED",
        "OPERATOR_PAUSE",
        "MAINTENANCE_LOCK",
        "UNKNOWN",
    ],
)
async def test_canary_formal_autonomous_dispatch_and_independent_verification(
    database, tmp_path, monkeypatch, test_time, mode
):
    engine, sessions = database
    output = tmp_path / "canary"

    def create_model(prompt):
        scope = json.loads(prompt.splitlines()[-1])
        capture_id = scope["artifact_id"]
        operation = scope["operation"]

        observation = None
        report_count = 0

        def decide(context):
            nonlocal observation, report_count
            previous = context.get("last_result")

            projected = model_context(context)
            progress = projected["investigation_progress"]
            assert isinstance(progress, dict)
            if mode == "premature_finding":
                assert not progress["report_ready"]
                assert context["ledger"]["revision"] == 0
                if previous:
                    assert previous["error"]["code"] == "CANARY_OBSERVATION_REQUIRED"
                    return {
                        "type": "YIELD",
                        "reason": "Awaiting evidence",
                        "wait_for": "EXTERNAL_EVIDENCE",
                        "unresolved_items": ["Read needed"],
                    }
                return {
                    "type": "UPDATE_LEDGER",
                    "base_revision": 0,
                    "operations": [
                        {
                            "type": "ADD",
                            "question": "Is collection disabled?",
                            "finding": "Capture only.",
                            "status": "RESOLVED",
                            "artifact_refs": [capture_id],
                        }
                    ],
                }
            assert progress["report_ready"] is bool(previous)
            assert "read_broker_record" not in str(projected["evidence_rules"])
            if previous:
                observed = progress["canary_observation"]
                assert observed["generation"] == (
                    0 if operation == RESTORE_CANARY_COLLECTION else 1
                )
                assert observed["collection_enabled"] is (
                    operation == PAUSE_CANARY_COLLECTION
                )
                assert observed["pause_reason"] == (
                    "NONE" if observed["collection_enabled"] else "FAULT_INJECTION"
                )
                assert observed["sample_count"] == observed["generation"]
                assert observed["artifact_ref"] == (
                    observation or previous["output"]["artifact_ref"]
                )
            if observation is None:
                if not previous:
                    return {
                        "type": "CALL_TOOL",
                        "tool_name": "inspect_diagnostic_canary",
                        "arguments": {},
                    }
                observation = previous["output"]["artifact_ref"]
            ledger = context["ledger"]
            items = ledger.get("items", [])
            if not items:
                return {
                    "type": "UPDATE_LEDGER",
                    "base_revision": ledger["revision"],
                    "operations": [
                        {
                            "type": "ADD",
                            "question": "Why is canary collection stopped?",
                            "status": "RESOLVED",
                            "finding": "The captured canary collection switch is disabled.",
                            "artifact_refs": [capture_id],
                            "priority": "CORE",
                        }
                    ],
                }
            report_count += 1
            action_refs = (
                [capture_id, observation]
                if report_count == 1 and mode != "risk"
                else [capture_id]
            )
            if mode == "risk":
                readiness = "READY" if report_count < 3 else "NOT_READY"
                risks = ["Cause not documented"] if report_count == 1 else []
            else:
                readiness = "READY"
                risks = []
            return {
                "type": "COMPLETE",
                "conclusion": "The isolated diagnostic canary is disabled at generation 0.",
                "evidence_refs": [capture_id, observation],
                "unresolved_items": [],
                "repair": {
                    "readiness": readiness,
                    "action_type": operation,
                    "unresolved_risks": risks,
                    "risk": "LOW_REVERSIBLE",
                    "approval_required": False,
                    "expected_effects": ["Change the Canary collection switch."],
                    "verification_plan": ["Read the committed Canary state."],
                    "preconditions": [
                        {
                            "check": "Canary Capture valid",
                            "state": "MET",
                            "evidence_refs": [capture_id],
                        }
                    ],
                    "target": CANARY_STATE[1],
                    "finding_refs": [items[0]["item_id"]],
                    "evidence_refs": action_refs,
                    "next_step": "Restore collection through Runtime policy.",
                },
            }

        async def model(context):
            return {"decision": decide(context)}

        return model

    host_builder = autonomous_canary_e2e.build_host_from_settings
    hosts = []

    def build(settings, **kwargs):
        kwargs["clock"] = clock_for(sessions)
        host = host_builder(
            replace(settings, snapshot_max_age=1) if mode == "stale" else settings,
            **kwargs,
        )
        hosts.append(host)
        return host

    monkeypatch.setattr(autonomous_canary_e2e, "build_host_from_settings", build)
    if mode == "stale":
        from agent.repair_host import RepairHost

        authorize = RepairHost.authorize_autonomous

        async def after_expiry(self, *args):
            test_time.step(utc=2, mono=2)
            return await authorize(self, *args)

        monkeypatch.setattr(RepairHost, "authorize_autonomous", after_expiry)
    attempts = []
    held_modes = {"SAFETY_DISABLED", "OPERATOR_PAUSE", "MAINTENANCE_LOCK", "UNKNOWN"}
    if mode in held_modes:
        seed_canary = autonomous_canary_e2e.seed_disabled_canary

        def seed_held(session):
            seed_canary(session)
            session.execute(update(canary).values(pause_reason=mode))

        monkeypatch.setattr(autonomous_canary_e2e, "seed_disabled_canary", seed_held)
    if mode == "unknown":

        async def lose_outcome(self, intent):
            attempts.append(intent.attempt_id)
            raise TimeoutError("Injected indeterminate delivery")

        monkeypatch.setattr(SandboxExecutionAdapter, "execute", lose_outcome)

    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    if mode == "lost_after_commit":
        execute = SandboxExecutionAdapter.execute

        async def lose_response(self, intent):
            attempts.append(intent.attempt_id)
            await execute(self, intent)
            raise TimeoutError("Lost the response after committing the operation")

        monkeypatch.setattr(SandboxExecutionAdapter, "execute", lose_response)

        with pytest.raises(RuntimeError, match="manual reconciliation required"):
            await run_canary(settings, sessions, sessions, output, create_model)
        assert len(attempts) == 1
        recovery = json.loads((output / "recovery.json").read_text())
        assert not recovery["converged"] and not recovery["retried"]
        assert recovery["reason"] == "AUTONOMOUS_REDISPATCH_FORBIDDEN"
        assert (
            json.loads((output / "checkpoint.json").read_text())["stage"] == "BLOCKED"
        )
        assert not (output / "verification-receipt.json").exists()
        with sessions.begin() as session:
            assert read_canary(session) == (True, 1, "NONE")
            assert session.scalar(select(func.count()).select_from(operations)) == 1
            assert session.scalar(select(func.count()).select_from(samples)) == 1
        return
    if mode != "success":
        message = {
            "premature_finding": "Investigation stopped: YIELD",
            "stale": "Autonomous authorization stopped",
            "unknown": "Dispatch stopped",
            "risk": "Prepare stopped",
        }.get(mode, "Canary Capture ineligible")
        with pytest.raises(RuntimeError, match=message):
            await run_canary(settings, sessions, sessions, output, create_model)
        with sessions.begin() as session:
            held_reason = mode if mode in held_modes else "FAULT_INJECTION"
            assert read_canary(session) == (False, 0, held_reason)
            assert session.scalar(select(func.count()).select_from(operations)) == 0
        if mode == "risk":
            report = json.loads((output / "report.json").read_text(encoding="utf-8"))[
                "content"
            ]
            assert report["unresolved_safety_risks"] == ["Cause not documented"]
            assert report["repair_readiness"]["proposal"]["unresolved_risks"] == [
                "Cause not documented"
            ]
            trace = (output / "investigation.trace.jsonl").read_text(encoding="utf-8")
            assert trace.count('"code": "CANARY_UNRESOLVED_RISKS"') >= 2
        if mode == "unknown":
            assert len(attempts) == 1
            assert (output / "recovery.json").is_file()
        return

    result = await run_canary(settings, sessions, sessions, output, create_model)
    assert DashboardLab._canary_verified(output)
    checkpoint = output / "checkpoint.json"
    original = checkpoint.read_bytes()
    checkpoint.write_text(
        json.dumps({**json.loads(original), "receipt_id": str(uuid4())})
    )
    assert not DashboardLab._canary_verified(output)
    checkpoint.write_bytes(original)
    permit_result = AuthorizationResult.model_validate_json(
        (output / "permit.json").read_text()
    )
    permit = permit_result.permit
    assert isinstance(permit, ExecutionPermit)
    host = hosts[0]
    revoked = await host.validate_permit(
        permit.task_id, permit.permit_id, permit.execution_id, permit.operation
    )
    assert revoked.reason == "PERMIT_CONSUMED"
    drifted = permit.operation.model_copy(
        update={"parameters": {"expected_generation": 1}}
    )
    rejected = await host.validate_permit(
        permit.task_id, permit.permit_id, permit.execution_id, drifted
    )
    assert rejected.reason == "PERMIT_SCOPE_MISMATCH"
    assert result.checkpoint.stage == "VERIFIED"
    assert not result.receipt.simulated
    assert result.receipt.verifier.actor_id == "canary-independent-verifier"
    with sessions.begin() as session:
        assert read_canary(session) == (True, 1, "NONE")
        assert session.scalar(select(func.count()).select_from(operations)) == 1
        kinds = list(session.scalars(select(PermissionEventRow.kind)))
        assert kinds.count("EXECUTION_PERMIT_CONSUMED") == 1
        assert "HUMAN_REPAIR_APPROVAL_DECIDED" not in kinds
        decisions = list(
            session.scalars(
                select(PermissionEventRow).where(
                    PermissionEventRow.kind == "RUNTIME_AUTHORITY_DECIDED"
                )
            )
        )
        [event] = [
            row
            for row in decisions
            if row.data.get("authorization_basis") == "AUTONOMOUS_POLICY"
        ]
        assert event.data["actor"]["role"] == "SYSTEM_SERVICE"

    source = await host.store.read_repair_source(
        task_id=result.checkpoint.task_id,
        action_node_id=result.checkpoint.action_node_id,
        execution_id=result.checkpoint.investigation_execution_id,
    )
    assert source.execution is not None
    report = next(
        row
        for row in source.artifacts
        if str(row.artifact_id) in source.execution.output_refs
    )
    assert isinstance(report.content, dict)
    readiness = report.content["repair_readiness"]
    assert isinstance(readiness, dict) and readiness["readiness"] == "READY"
    handoff = RepairHandoff.model_validate_json(json.dumps(readiness["proposal"]))
    capture_id = handoff.evidence_refs[0]
    report_refs = report.references
    tool_id = next(
        row.artifact_id
        for row in source.artifacts
        if row.source == "inspect_diagnostic_canary"
        and row.artifact_type == "OBSERVATION"
    )
    ids = {
        "task_id": result.checkpoint.task_id,
        "execution_id": result.checkpoint.investigation_execution_id,
    }
    assert (
        validate_canary_handoff(
            handoff,
            permit.operation,
            source.ledger,
            source.artifacts,
            report_refs,
            **ids,
        )
        == capture_id
    )
    no_link = source.ledger.model_copy(
        update={
            "items": [
                item.model_copy(update={"artifact_refs": []})
                for item in source.ledger.items
            ]
        }
    )
    for failure, ledger, artifacts, refs in (
        (
            "CANARY_PREFLIGHT_CAPTURE_REQUIRED",
            source.ledger,
            [row for row in source.artifacts if row.artifact_id != capture_id],
            report_refs,
        ),
        ("CANARY_FINDING_CAPTURE_MISMATCH", no_link, source.artifacts, report_refs),
        (
            "CANARY_OBSERVATION_REQUIRED",
            source.ledger,
            source.artifacts,
            [ref for ref in report_refs if ref != tool_id],
        ),
        (
            "CANARY_OBSERVATION_REQUIRED",
            source.ledger,
            [
                row.model_copy(update={"execution_id": uuid4()})
                if row.artifact_id == tool_id
                else row
                for row in source.artifacts
            ],
            report_refs,
        ),
        (
            "CANARY_OBSERVATION_SCOPE_MISMATCH",
            source.ledger,
            [
                row.model_copy(
                    update={"content": {"environment_id": "wrong-environment"}}
                )
                if row.artifact_id == tool_id
                else row
                for row in source.artifacts
            ],
            report_refs,
        ),
    ):
        with pytest.raises(CanaryEvidenceError, match=failure):
            validate_canary_handoff(
                handoff, permit.operation, ledger, artifacts, refs, **ids
            )

    compensation_candidate = permit.operation.model_copy(
        update={
            "operation": PAUSE_CANARY_COLLECTION,
            "parameters": {"expected_generation": 1},
        }
    )
    assert host.authority.assess(compensation_candidate).risk == "R1"
    assert (
        host.permission._ceiling(host.authority.assess(compensation_candidate)) is None
    )

    compensated = await run_canary(
        settings,
        sessions,
        sessions,
        tmp_path / "compensated",
        create_model,
        operation=PAUSE_CANARY_COLLECTION,
        expected_generation=1,
    )
    assert compensated.checkpoint.stage == "VERIFIED"
    assert compensated.infrastructure_status == "LIVE_VERIFIED"
    with sessions.begin() as session:
        assert read_canary(session) == (False, 2, "COMPENSATION")
        assert session.scalar(select(func.count()).select_from(operations)) == 2
        assert session.scalar(select(func.count()).select_from(samples)) == 1
        kinds = list(session.scalars(select(PermissionEventRow.kind)))
        assert kinds.count("EXECUTION_PERMIT_CONSUMED") == 2
        assert "HUMAN_REPAIR_APPROVAL_DECIDED" not in kinds
