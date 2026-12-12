"""Canary safety tests against the formal Host and PostgreSQL Sandbox."""

import json
from dataclasses import replace
from uuid import uuid4

import pytest
from clock_timeline import clock_for
from sqlalchemy import func, select, update

from agent.decisions import RepairHandoff
from agent.repair import assess_repair
from agent.repair_host import RepairHost, TrustedConfirmationRunner
from evaluation import autonomous_canary_e2e as runner
from gateway.execution_lifecycle import RepairExecutionDispatcher
from gateway.executor import ToolExecutor
from gateway.registry import ToolRegistry
from gateway.sandbox_adapter import SandboxVerificationObserver
from gateway.sandbox_tools import SANDBOX_PRODUCER
from runtime.confirmation_store import ConfirmationRejected
from runtime.database import DatabaseSettings
from runtime.models import ArtifactRow, LedgerRow, PermissionEventRow
from runtime.repair_confirmation import AttestationProposal, ResidualRisk
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    canary,
    seed_disabled_canary,
)
from sandbox.models import operations
from sandbox.scenario import BROKER
from sandbox.simulation import seed_stage1

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]

QUESTION = "Does the current Canary observation corroborate the Capture?"
PENDING = "The Canary observation has not been linked to this Finding."


def canary_model(*, related=(), risk="LOW_REVERSIBLE", broker_scope=False):
    def create(prompt):
        scope = json.loads(prompt.splitlines()[-1])
        capture = scope["artifact_id"]
        operation = scope["operation"]
        target = scope["target"]
        observation = None

        async def model(context):
            nonlocal observation
            result = context.get("last_result")
            if observation is None:
                if not result:
                    return {
                        "decision": {
                            "type": "CALL_TOOL",
                            "tool_name": "inspect_diagnostic_canary",
                            "arguments": {},
                        }
                    }
                observation = result["output"]["artifact_ref"]
            ledger = context["ledger"]
            if not ledger["items"]:
                items = [
                    {
                        "type": "ADD",
                        "question": "What is the scoped Canary state?",
                        "status": "RESOLVED",
                        "finding": "The trusted Capture records the current configuration.",
                        "artifact_refs": [capture],
                        "priority": "CORE",
                    }
                ]
                items.extend(
                    {
                        "type": "ADD",
                        "question": question,
                        "finding": finding,
                        "status": status,
                        "artifact_refs": [observation if broker_scope else capture],
                    }
                    for question, status, finding in related
                )
                return {
                    "decision": {
                        "type": "UPDATE_LEDGER",
                        "base_revision": ledger["revision"],
                        "operations": items,
                    }
                }
            return {
                "decision": {
                    "type": "COMPLETE",
                    "conclusion": "The recorded Canary state matches the scoped Capture.",
                    "evidence_refs": [capture, observation],
                    "unresolved_items": [question for question, _, _ in related],
                    "repair": {
                        "readiness": "READY",
                        "action_type": operation,
                        "target": target,
                        "finding_refs": [ledger["items"][0]["item_id"]],
                        "evidence_refs": [capture],
                        "risk": risk,
                        "approval_required": False,
                        "expected_effects": [
                            "Change the Canary collection switch only."
                        ],
                        "verification_plan": [
                            "Independently read the committed Canary state."
                        ],
                        "preconditions": [
                            {
                                "check": "Scoped Canary state verified",
                                "state": "MET",
                                "evidence_refs": [capture],
                            }
                        ],
                        "next_step": "Ask the Runtime to evaluate the operation.",
                    },
                }
            }

        return model

    return create


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("risk", "UNKNOWN"),
        ("approval_required", None),
        ("expected_effects", []),
        ("verification_plan", []),
        ("preconditions", []),
        (
            "preconditions",
            [
                {
                    "check": "Unrelated evidence",
                    "state": "MET",
                    "evidence_refs": ["00000000-0000-0000-0000-000000000099"],
                }
            ],
        ),
        ("approval_required", True),
        ("unresolved_risks", ["Potential operator hold"]),
        ("readiness", "HUMAN_APPROVAL_REQUIRED"),
    ],
)
async def test_canary_readiness_must_use_common_rules(field, value):
    evidence = "00000000-0000-0000-0000-000000000001"
    finding = "00000000-0000-0000-0000-000000000002"
    fields = {
        "readiness": "READY",
        "action_type": "RESTORE_CANARY_COLLECTION",
        "target": CANARY_STATE[1],
        "risk": "LOW_REVERSIBLE",
        "approval_required": False,
        "expected_effects": ["Restore Canary collection"],
        "verification_plan": ["Check current state"],
        "evidence_refs": [evidence],
        "finding_refs": [finding],
        "preconditions": [
            {"check": "Scoped Capture", "state": "MET", "evidence_refs": [evidence]}
        ],
        "next_step": "Prepare the action",
    }
    plan = RepairHandoff.model_validate_json(json.dumps(fields | {field: value}))
    checked = assess_repair(
        plan,
        findings={finding: {evidence}},
        observations=set(),
        report_refs={evidence},
        action_evidence={evidence},
    )
    assert checked["readiness"] != "READY"


async def test_canary_prepare_batches_every_unselected_related_finding(
    database, tmp_path, monkeypatch
):
    engine, sessions = database
    original = RepairHost.prepare_and_publish

    async def inspect(self, request, **kwargs):
        preparation = await original(self, request, **kwargs)
        assert preparation.status == "CONFIRMATION_REQUIRED"
        batch = preparation.preparation.confirmation_batch
        assert batch is not None
        assert len(batch.items) == 4
        assert {item.original_status for item in batch.items} == {
            "OPEN",
            "PARTIAL",
            "PENDING",
            "UNRESOLVED",
        }
        return preparation

    builder = runner.build_host_from_settings
    monkeypatch.setattr(
        runner,
        "build_host_from_settings",
        lambda settings, *, sessions, clock_sessions: builder(
            settings,
            sessions=sessions,
            clock_sessions=clock_sessions,
            clock=clock_for(sessions),
        ),
    )
    monkeypatch.setattr(RepairHost, "prepare_and_publish", inspect)
    related = [
        (QUESTION, "OPEN", PENDING),
        *(
            (f"Residual {status}", status, "A limited diagnostic detail remains open.")
            for status in ("PARTIAL", "PENDING", "UNRESOLVED")
        ),
    ]
    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    with pytest.raises(RuntimeError, match="Prepare stopped: CONFIRMATION_REQUIRED"):
        await runner.run_canary(
            settings,
            sessions,
            sessions,
            tmp_path / "unconfirmed",
            canary_model(related=related),
        )
    with sessions.begin() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0


@pytest.mark.parametrize(
    "mode",
    [
        "valid",
        "missing",
        "duplicate",
        "wrong_fingerprint",
        "wrong_evidence",
        "wrong_resolution",
        "ledger_drift",
        "capture_drift",
    ],
)
async def test_canary_confirmation_revalidates_entire_batch(
    database, tmp_path, monkeypatch, mode
):
    engine, sessions = database
    handoffs = []

    async def handler(view):
        handoffs.append(view.batch)
        rows = {item.item_id: item for item in view.source.ledger.items}
        assert len(view.batch.items) == 2
        obs = next(
            row
            for row in view.source.artifacts
            if row.source == "inspect_diagnostic_canary"
            and row.artifact_type == "OBSERVATION"
        )
        pending = []
        for item in view.batch.items:
            resolve = rows[item.finding_id].question == QUESTION
            (capture_ref,) = item.related_evidence_refs
            refs = (capture_ref, obs.artifact_id) if resolve else (capture_ref,)
            if mode == "wrong_evidence" and not resolve:
                refs = (capture_ref, obs.artifact_id)
            if mode == "wrong_resolution" and resolve:
                refs = (capture_ref,)
            pending.append(
                AttestationProposal(
                    batch_id=view.batch.batch_id,
                    item_id=item.item_id,
                    finding_id=item.finding_id,
                    disposition="RESOLVED" if resolve else "ACKNOWLEDGED_RESIDUAL_RISK",
                    rationale="Corroborate the pinned evidence or preserve the bounded residual.",
                    evidence_refs=refs,
                    source_ledger_revision=view.batch.source_ledger_revision,
                    current_ledger_revision=view.batch.source_ledger_revision,
                    operation_fingerprint=(
                        "0" * 64
                        if mode == "wrong_fingerprint"
                        else view.batch.operation_fingerprint
                    ),
                    residual_risk=None
                    if resolve
                    else ResidualRisk(
                        known_facts="The current Canary state is scoped and verified.",
                        unknowns="The scheduling context is not captured.",
                        impact_boundary="The uncertainty is limited to diagnostic scheduling.",
                        why_not_contract_precondition="It does not affect the verified switch or generation.",
                    ),
                )
            )
        if mode == "missing":
            return pending[:1]
        if mode == "duplicate":
            return [pending[0], pending[0]]
        return pending

    builder = runner.build_host_from_settings

    def build(settings, *, sessions, clock_sessions):
        conf = TrustedConfirmationRunner(
            principal=settings.identities.confirmation_agent,
            gateway=ToolExecutor(ToolRegistry(), permissions=frozenset()),
            handler=handler,
        )
        return builder(
            settings,
            sessions=sessions,
            clock_sessions=clock_sessions,
            confirmation_runner=conf,
            clock=clock_for(sessions),
        )

    monkeypatch.setattr(runner, "build_host_from_settings", build)
    original = RepairHost.run_confirmation

    async def after_confirmation(self, batch):
        binding = await original(self, batch)
        if mode == "ledger_drift":
            with sessions.begin() as session:
                session.execute(
                    update(LedgerRow)
                    .where(LedgerRow.action_node_id == batch.action_node_id)
                    .values(revision=LedgerRow.revision + 1)
                )
        elif mode == "capture_drift":
            with sessions.begin() as session:
                artifact = session.get(
                    ArtifactRow, batch.items[0].related_evidence_refs[0]
                )
                assert artifact is not None
                session.add(
                    ArtifactRow(
                        artifact_id=uuid4(),
                        execution_id=batch.execution_id,
                        artifact_type="EVIDENCE",
                        source="fixture-capture-invalidation",
                        producer_id="test-runtime",
                        producer_kind="RUNTIME",
                        content={},
                        references=[],
                        supersedes_artifact_id=artifact.artifact_id,
                    )
                )
        return binding

    monkeypatch.setattr(RepairHost, "run_confirmation", after_confirmation)
    authorize = RepairHost.authorize_autonomous

    async def stop_before_permit(self, task, proposal, version):
        assert mode == "valid"
        result = await authorize(self, task, proposal, version)
        assert result.outcome == "APPROVED" and result.grant_id is not None, result
        with pytest.raises(ValueError, match="CONFIRMATION_TURN_ALREADY_STARTED"):
            await original(self, handoffs[0])
        raise RuntimeError("TEST_STOP_BEFORE_PERMIT")

    monkeypatch.setattr(RepairHost, "authorize_autonomous", stop_before_permit)
    reasons = {
        "valid": "TEST_STOP_BEFORE_PERMIT",
        "missing": "CONFIRMATION_COVERAGE_INVALID",
        "duplicate": "CONFIRMATION_COVERAGE_INVALID",
        "wrong_fingerprint": "CONFIRMATION_BINDING_INVALID",
        "wrong_evidence": "CANARY_CONFIRMATION_EVIDENCE_MISMATCH",
        "wrong_resolution": "CONFIRMATION_RESOLUTION_PROOF_REQUIRED",
        "ledger_drift": "Prepare stopped: BLOCKED",
        "capture_drift": "Prepare stopped: BLOCKED",
    }
    related = [
        (QUESTION, "OPEN", PENDING),
        (
            "Does the sampling schedule need documentation?",
            "PARTIAL",
            "A limited scheduling detail remains open.",
        ),
    ]
    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    with pytest.raises((RuntimeError, ConfirmationRejected), match=reasons[mode]):
        await runner.run_canary(
            settings, sessions, sessions, tmp_path / mode, canary_model(related=related)
        )
    assert len(handoffs) == 1
    with sessions.begin() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0
        kinds = list(session.scalars(select(PermissionEventRow.kind)))
        assert kinds.count("PERMISSION_GRANTED") == int(mode == "valid")
        assert "EXECUTION_PERMIT_ISSUED" not in kinds
        if mode in {
            "missing",
            "duplicate",
            "wrong_fingerprint",
            "wrong_evidence",
            "wrong_resolution",
        }:
            assert "REPAIR_CONFIRMATION_ATTESTED" not in kinds


async def _reject_pause(database, tmp_path, monkeypatch, *, prior):
    engine, sessions = database
    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    builder = runner.build_host_from_settings
    monkeypatch.setattr(
        runner,
        "build_host_from_settings",
        lambda settings, *, sessions, clock_sessions: builder(
            settings,
            sessions=sessions,
            clock_sessions=clock_sessions,
            clock=clock_for(sessions),
        ),
    )

    def counts():
        with sessions.begin() as session:
            return (
                session.scalar(select(func.count()).select_from(operations)),
                tuple(session.scalars(select(PermissionEventRow.kind)).all()),
            )

    generation = 1
    if prior == "missing":
        with sessions.begin() as session:
            seed_stage1(session, runner.ENVIRONMENT, "version_regression")
            seed_disabled_canary(session)
            session.execute(
                update(canary).values(
                    collection_enabled=True, generation=1, pause_reason="NONE"
                )
            )
    elif prior == "wrong_generation":
        restored = await runner.run_canary(
            settings, sessions, sessions, tmp_path / "restored", canary_model()
        )
        assert restored.infrastructure_status == "LIVE_VERIFIED"
        generation = 2
        with sessions.begin() as session:
            session.execute(update(canary).values(generation=generation))
    else:
        observe = SandboxVerificationObserver.observe

        async def simulated(self, **kwargs):
            return replace(await observe(self, **kwargs), simulated=True)

        with monkeypatch.context() as scoped:
            scoped.setattr(SandboxVerificationObserver, "observe", simulated)
            with pytest.raises(RuntimeError, match="Independent verification stopped"):
                await runner.run_canary(
                    settings, sessions, sessions, tmp_path / "simulated", canary_model()
                )
        data = json.loads(
            (tmp_path / "simulated" / "verification-receipt.json").read_text(
                encoding="utf-8"
            )
        )
        assert data["simulated"] and data["infrastructure_status"] != "LIVE_VERIFIED"

    before_ops, before_events = counts()
    assert before_ops == int(prior != "missing")

    async def forbidden(*args, **kwargs):
        pytest.fail("PAUSE must stop before Permit or Dispatcher")

    monkeypatch.setattr(RepairHost, "issue_permit", forbidden)
    monkeypatch.setattr(RepairExecutionDispatcher, "prepare_dispatch", forbidden)
    monkeypatch.setattr(RepairExecutionDispatcher, "dispatch", forbidden)
    out = tmp_path / "rejected-pause"
    with pytest.raises(
        RuntimeError,
        match="Autonomous authorization stopped: .*PREFLIGHT_STATE_CHANGED",
    ):
        await runner.run_canary(
            settings,
            sessions,
            sessions,
            out,
            canary_model(),
            operation=PAUSE_CANARY_COLLECTION,
            expected_generation=generation,
        )
    result = json.loads((out / "grant.json").read_text(encoding="utf-8"))
    assert result["outcome"] == "REJECTED" and result["grant_id"] is None
    after_ops, after_events = counts()
    assert after_ops == before_ops
    for kind in (
        "PERMISSION_GRANTED",
        "EXECUTION_PERMIT_ISSUED",
        "EXECUTION_PERMIT_CONSUMED",
    ):
        assert after_events.count(kind) == before_events.count(kind)


async def test_pause_rejects_missing_verified_restore(database, tmp_path, monkeypatch):
    await _reject_pause(database, tmp_path, monkeypatch, prior="missing")


async def test_pause_rejects_restore_after_generation_mismatch(
    database, tmp_path, monkeypatch
):
    await _reject_pause(database, tmp_path, monkeypatch, prior="wrong_generation")


async def test_pause_rejects_simulated_restore_verification(
    database, tmp_path, monkeypatch
):
    await _reject_pause(database, tmp_path, monkeypatch, prior="simulated")


async def test_canary_hard_readiness_block_does_not_publish_confirmation(
    database, tmp_path, monkeypatch
):
    engine, sessions = database
    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    builder = runner.build_host_from_settings
    monkeypatch.setattr(
        runner,
        "build_host_from_settings",
        lambda settings, *, sessions, clock_sessions: builder(
            settings,
            sessions=sessions,
            clock_sessions=clock_sessions,
            clock=clock_for(sessions),
        ),
    )
    with pytest.raises(RuntimeError, match="Prepare stopped: BLOCKED"):
        await runner.run_canary(
            settings,
            sessions,
            sessions,
            tmp_path / "blocked",
            canary_model(related=[(QUESTION, "OPEN", PENDING)], risk="UNKNOWN"),
        )
    with sessions.begin() as session:
        kinds = set(session.scalars(select(PermissionEventRow.kind)))
        assert "REPAIR_CONFIRMATION_BATCH" not in kinds
        assert "PERMISSION_GRANTED" not in kinds
        assert session.scalar(select(func.count()).select_from(operations)) == 0


async def test_unselected_broker_scope_is_relevant_without_granting_its_evidence_trust(
    database, tmp_path, monkeypatch
):
    engine, sessions = database
    builder = runner.build_host_from_settings
    monkeypatch.setattr(
        runner,
        "build_host_from_settings",
        lambda settings, *, sessions, clock_sessions: builder(
            settings,
            sessions=sessions,
            clock_sessions=clock_sessions,
            clock=clock_for(sessions),
        ),
    )
    original = RepairHost.prepare_and_publish
    question = "Could the related Broker observation affect scheduling?"

    async def prepare(host, request):
        source = await host.store.read_repair_source(
            task_id=request.task_id,
            action_node_id=request.action_node_id,
            execution_id=request.investigation_execution_id,
        )
        finding = next(
            item for item in source.ledger.items if item.question == question
        )
        invocation_id = uuid4()
        with sessions.begin() as session:
            # Model the persisted Scope Expansion history on this isolated
            # execution. The Broker observation is outside the Canary trust list.
            session.add(
                ArtifactRow(
                    artifact_id=invocation_id,
                    execution_id=request.investigation_execution_id,
                    artifact_type="TOOL_INVOCATION",
                    source="query_service_logs",
                    producer_id=host.store.actor_id,
                    producer_kind="AGENT",
                    content={
                        "scope_expansion": {
                            "item_id": str(finding.item_id),
                            "trigger": "CHANGES_RECOMMENDATION",
                            "reason": "Persisted Broker scope provides a scheduling cross-check.",
                        }
                    },
                    references=[],
                )
            )
            session.add(
                ArtifactRow(
                    artifact_id=uuid4(),
                    execution_id=request.investigation_execution_id,
                    artifact_type="OBSERVATION",
                    source="query_service_logs",
                    producer_id=SANDBOX_PRODUCER,
                    producer_kind="TOOL",
                    content={"service_id": BROKER},
                    references=[str(invocation_id)],
                )
            )
        result = await original(host, request)
        batch = result.preparation.confirmation_batch
        assert batch is not None
        assert {item.finding_id for item in batch.items} == {finding.item_id}
        assert not set(finding.artifact_refs) & set(
            result.preparation.verified_evidence_refs
        )
        return result

    monkeypatch.setattr(RepairHost, "prepare_and_publish", prepare)
    settings = DatabaseSettings(engine.url.render_as_string(hide_password=False))
    with pytest.raises(RuntimeError, match="Prepare stopped: CONFIRMATION_REQUIRED"):
        await runner.run_canary(
            settings,
            sessions,
            sessions,
            tmp_path / "broker-scope",
            canary_model(
                related=[(question, "OPEN", "Scheduling remains unclear.")],
                broker_scope=True,
            ),
        )
