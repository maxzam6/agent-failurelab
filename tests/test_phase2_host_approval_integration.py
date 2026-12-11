"""Phase 2 integration tests: Frozen Plan B PREPARED -> Proposal -> Approval -> Permit VALIDATED.

Strict Phase 2 boundary:
- Never modifies frozen Plan B semantics.
- Never executes Dispatcher or Sandbox Repair (`sandbox.operations == 0`).
- Uses isolated simulated operator identities only (never real Max authorization).
"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, select, update
from test_repair_prepare import TRUSTED, _publish, cite_claims

from agent.repair import adjudicate_repair_claims, prepare_repair
from agent.repair_approval_routes import repair_approval_router
from agent.repair_authorization import (
    APPROVAL_EVENT,
    ISSUED_EVENT,
    AuthorizationBlocked,
    AuthorizationLimits,
    RepairAuthorization,
)
from agent.repair_confirmation import revalidate_confirmed_repair, run_confirmation_turn
from agent.repair_host_bridge import (
    BridgeRejection,
    ExecutionIdentities,
    build_proposal_draft,
    publish_prepared_proposal,
)
from agent.repair_planner import RepairProposal
from gateway.executor import ToolExecutor
from gateway.registry import ToolRegistry
from runtime.authority import Principal
from runtime.confirmation_resolution import RECORD_PENDING, RECORD_QUESTION
from runtime.models import ArtifactRow, LedgerRow, PermissionEventRow, ResultRow
from runtime.permission_models import (
    AuthorizationResult,
    AutonomyPolicy,
    Ceiling,
    HumanDecision,
    SnapshotInput,
)
from runtime.permissions import PermissionRuntime
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import source_digest
from runtime.repair_confirmation import AttestationProposal, ResidualRisk
from sandbox.models import operations, services
from sandbox.preflight import capture_preflight
from sandbox.preflight_review import review_preflight

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]

SIM_OPERATOR_CRED = "Bearer isolated-sim-operator-cred"
INVESTIGATOR_CRED = "Bearer isolated-investigator-cred"
CONFIRMATION_CRED = "Bearer isolated-confirmation-cred"
REPAIR_AGENT_CRED = "Bearer isolated-repair-agent-cred"
EXECUTOR_CRED = "Bearer isolated-executor-cred"
WRONG_ENV_OPERATOR_CRED = "Bearer isolated-wrong-env-operator-cred"


@dataclass
class Phase2Harness:
    case: object
    identities: ExecutionIdentities
    permission: PermissionRuntime
    authorization: RepairAuthorization
    wrong_env_operator: Principal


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


def _residual_proposal(batch, item) -> AttestationProposal:
    return AttestationProposal(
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


def _build_harness(case) -> Phase2Harness:
    target = case.request.candidate.target
    env = target.environment_id
    identities = ExecutionIdentities(
        investigator=Principal(
            actor_id=case.runtime.actor_id,
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
        confirmation_agent=Principal(
            actor_id="isolated-confirmation-agent",
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
        repair_agent=case.authority.principal,
        human_approver=Principal(
            actor_id="isolated-sim-approver-not-max",
            role="HUMAN_OPERATOR",
            environments=(env,),
        ),
        repair_executor=Principal(
            actor_id="isolated-repair-executor-service",
            role="SYSTEM_SERVICE",
            environments=(env,),
        ),
    )
    wrong_env_operator = Principal(
        actor_id="isolated-wrong-env-operator",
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

    permission = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        investigator=identities.investigator,
        confirmation_agent=identities.confirmation_agent,
        verify_snapshot=verify_live_state,
        event_verifier=review_preflight,
        policy=AutonomyPolicy(
            version="phase2-integration-v1",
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
    )

    async def authenticate(credential: str) -> Principal | None:
        return {
            SIM_OPERATOR_CRED: identities.human_approver,
            INVESTIGATOR_CRED: identities.investigator,
            CONFIRMATION_CRED: identities.confirmation_agent,
            REPAIR_AGENT_CRED: identities.repair_agent,
            EXECUTOR_CRED: identities.repair_executor,
            WRONG_ENV_OPERATOR_CRED: wrong_env_operator,
        }.get(credential)

    authorization = RepairAuthorization(
        permission,
        authenticate_operator=authenticate,
        operators=frozenset({identities.human_approver, wrong_env_operator}),
        executor=identities.repair_executor,
        confirmation_agent=identities.confirmation_agent,
        limits=AuthorizationLimits(),
    )
    return Phase2Harness(
        case=case,
        identities=identities,
        permission=permission,
        authorization=authorization,
        wrong_env_operator=wrong_env_operator,
    )


async def _prepare_plan_b(database, mode: str):
    """Run frozen Plan B to PREPARED in one of: direct | confirmed_ack | confirmed_resolved."""
    if mode == "direct":
        case = await _publish(database, "valid", adjudicate=True)
        prep = await prepare_repair(
            case.runtime, case.authority, case.request, trusted_sources=TRUSTED
        )
        assert prep.preparation_result == "PREPARED"
        return case, prep, None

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
    first = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert first.preparation_result == "CONFIRMATION_REQUIRED"
    batch = first.confirmation_batch
    assert batch is not None

    async def scripted(view):
        item = batch.items[0]
        if mode == "confirmed_resolved":
            return [
                _residual_proposal(batch, item).model_copy(
                    update={
                        "disposition": "RESOLVED",
                        "residual_risk": None,
                        "evidence_refs": (case.broker, case.replay),
                    }
                )
            ]
        return [_residual_proposal(batch, item)]

    harness = _build_harness(case)
    ctx = await harness.permission.open_confirmation_context(
        case.request.task_id,
        batch.batch_id,
        principal=harness.identities.confirmation_agent,
    )
    try:
        await run_confirmation_turn(
            case.runtime,
            batch,
            gateway=ToolExecutor(ToolRegistry(), permissions=frozenset()),
            investigate=scripted,
        )
        await harness.permission.bind_confirmation_turn(
            case.request.task_id,
            batch.batch_id,
            execution_context=ctx,
        )
    finally:
        harness.permission.close_confirmation_context(ctx)
    req = (
        case.request.model_copy(
            update={"ledger_revision": batch.source_ledger_revision + 1}
        )
        if mode == "confirmed_resolved"
        else case.request
    )
    prep = await revalidate_confirmed_repair(
        case.runtime,
        case.authority,
        req,
        batch_id=batch.batch_id,
        trusted_sources=TRUSTED,
    )
    assert prep.preparation_result == "PREPARED", prep
    assert prep.execution_authorization == "NOT_GRANTED"
    return case, prep, batch.batch_id


def _assert_zero_sandbox_operations(database) -> None:
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0


# --- Test 1: Legitimate Plan B PREPARED -> Proposal -> Approval -> Permit VALIDATED ---


@pytest.mark.parametrize("mode", ["direct", "confirmed_ack", "confirmed_resolved"])
async def test_01_prepared_plan_b_enters_proposal_approval_and_permit_validated(
    database, mode
):
    case, prep, batch_id = await _prepare_plan_b(database, mode)
    harness = _build_harness(case)

    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    assert published.proposal.execution_authorization == "NOT_GRANTED"
    assert published.proposal.confirmation_batch_id == batch_id
    assert published.capture_binding.task_id == case.request.task_id
    assert published.capture_binding.action_node_id == case.request.action_node_id
    assert published.capture_binding.ledger_revision == prep.request.ledger_revision
    assert published.snapshot is not None
    assert (
        published.snapshot.capture_artifact_id
        == published.capture_binding.capture_artifact_id
    )
    if batch_id is not None:
        assert published.capture_binding.confirmation_batch_id == batch_id
        assert (
            published.capture_binding.confirmation_agent_execution_id is not None
            and published.capture_binding.confirmation_agent_execution_id
            != case.request.investigation_execution_id
        )

    app = FastAPI()
    app.include_router(repair_approval_router(harness.authorization))
    url = f"/tasks/{case.request.task_id}/repair-proposals/{published.proposal_id}"
    headers = {"Authorization": SIM_OPERATOR_CRED}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://phase2-approval"
    ) as client:
        inspect_resp = await client.get(url, headers=headers)
        assert inspect_resp.status_code == 200
        assert inspect_resp.json()["binding"]["version"] == published.version
        assert inspect_resp.json()["status"] == "PREPARED"

        decision = HumanDecision(
            version=published.version,
            decision="APPROVED",
            reason="Isolated simulated approval for Phase 2 integration test.",
        )
        approve_resp = await client.post(
            url + "/decision",
            headers=headers,
            json=decision.model_dump(mode="json"),
        )
        assert approve_resp.status_code == 200
    judgment = AuthorizationResult.model_validate_json(approve_resp.content)
    assert judgment.outcome == "APPROVED" and judgment.grant_id is not None
    assert judgment.approval is not None
    assert judgment.approval.approver == harness.identities.human_approver

    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        judgment.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert isinstance(issued, AuthorizationResult) and issued.outcome == "APPROVED"
    permit = issued.permit
    assert permit is not None and permit.status == "ISSUED"
    assert permit.executor == harness.identities.repair_executor
    assert permit.capture_artifact_id == published.capture_binding.capture_artifact_id
    assert permit.capture_digest == published.capture_binding.capture_digest

    # Stop at Permit VALIDATED (consume=False, no Dispatcher, no Repair!)
    validated = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert isinstance(validated, AuthorizationResult)
    assert validated.outcome == "APPROVED" and validated.reason == "PERMIT_VALID"
    audit = await harness.permission.audit(case.request.task_id)
    event_types = {e["type"] for e in audit["events"]}
    assert {
        "REPAIR_PROPOSAL_PREPARED",
        "PREFLIGHT_RECORDED",
        APPROVAL_EVENT,
        "PERMISSION_GRANTED",
        ISSUED_EVENT,
        "EXECUTION_PERMIT_VALIDATED",
    } <= event_types
    assert "EXECUTION_PERMIT_CONSUMED" not in event_types
    assert "GATEWAY_EXECUTION_ACCEPTED" not in event_types
    _assert_zero_sandbox_operations(database)


# --- Test 2: Unconfirmed Finding cannot bypass hard blockers ---


async def test_02_unconfirmed_finding_cannot_bypass_hard_blocker(database):
    # 2a: Hard blocker (unadjudicated claim) with forged PREPARED object
    case_hard = await _publish(database, "related-open", adjudicate=False)
    harness_hard = _build_harness(case_hard)
    blocked_prep = await prepare_repair(
        case_hard.runtime,
        case_hard.authority,
        case_hard.request,
        trusted_sources=TRUSTED,
    )
    assert blocked_prep.preparation_result == "BLOCKED"
    forged_prep = blocked_prep.model_copy(
        update={"preparation_result": "PREPARED", "blockers": []}
    )
    with pytest.raises(BridgeRejection, match="PREPARED_EVIDENCE_UNVERIFIED"):
        await publish_prepared_proposal(
            case_hard.runtime,
            case_hard.authority,
            harness_hard.permission,
            forged_prep,
            trusted_sources=TRUSTED,
            confirmation_batch_id=None,
        )

    # 2b: Confirmation batch published but NOT attested yet
    await _adjudicate(case_hard)
    pending_prep = await prepare_repair(
        case_hard.runtime,
        case_hard.authority,
        case_hard.request,
        trusted_sources=TRUSTED,
    )
    assert pending_prep.preparation_result == "CONFIRMATION_REQUIRED"
    assert pending_prep.confirmation_batch is not None
    forged_confirmed = pending_prep.model_copy(
        update={"preparation_result": "PREPARED", "blockers": []}
    )
    with pytest.raises(BridgeRejection, match="CONFIRMATION_ATTESTATION_REQUIRED"):
        await publish_prepared_proposal(
            case_hard.runtime,
            case_hard.authority,
            harness_hard.permission,
            forged_confirmed,
            trusted_sources=TRUSTED,
            confirmation_batch_id=pending_prep.confirmation_batch.batch_id,
        )
    with database[1]() as session:
        assert (
            session.scalars(
                select(PermissionEventRow).where(
                    PermissionEventRow.kind == "REPAIR_PROPOSAL_PREPARED"
                )
            ).all()
            == []
        )
    _assert_zero_sandbox_operations(database)


# --- Test 3: Without human approval, GRANTED is impossible ---


async def test_03_no_human_approval_cannot_be_granted(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    assert published.proposal.execution_authorization == "NOT_GRANTED"
    audit = await harness.permission.audit(case.request.task_id)
    assert audit["grants"] == []

    no_grant = await harness.authorization.issue_permit(
        case.request.task_id,
        uuid4(),
        principal=harness.identities.repair_executor,
    )
    assert no_grant.outcome == "REJECTED" and no_grant.reason == "HUMAN_GRANT_REQUIRED"

    no_permit = await harness.authorization.check_permit(
        case.request.task_id,
        uuid4(),
        uuid4(),
        case.request.candidate,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert no_permit.outcome == "REJECTED" and no_permit.reason == "PERMIT_SCOPE_MISMATCH"
    _assert_zero_sandbox_operations(database)


# --- Test 4: Wrong approval identity cannot grant ---


@pytest.mark.parametrize(
    "bad_credential",
    [
        "",
        "Bearer unknown-user",
        INVESTIGATOR_CRED,
        CONFIRMATION_CRED,
        REPAIR_AGENT_CRED,
        EXECUTOR_CRED,
        WRONG_ENV_OPERATOR_CRED,
    ],
)
async def test_04_wrong_approval_identity_cannot_grant(database, bad_credential):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    decision = HumanDecision(
        version=published.version,
        decision="APPROVED",
        reason="Unauthorized approval attempt.",
    )
    with pytest.raises(PermissionError):
        await harness.authorization.decide(
            case.request.task_id,
            published.proposal_id,
            decision,
            credential=bad_credential,
        )
    audit = await harness.permission.audit(case.request.task_id)
    assert audit["grants"] == []
    _assert_zero_sandbox_operations(database)


# --- Test 5: Capture mismatch rejected at Approval and at Permit ---


async def test_05_mismatched_capture_rejected(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
        publish_snapshot=False,
    )

    # Create a separate execution row under the same action_node_id holding a DIFFERENT
    # trusted Capture (without modifying latest_execution_id or investigation_execution_id's
    # RepairSource), so we test pure Capture mismatch across Proposal/Approval/Permit!
    other_exec = uuid4()
    with database[1].begin() as session:
        session.add(
            ResultRow(
                execution_id=other_exec,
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

    def _store_capture(cap: PreflightCapture) -> UUID:
        art_id = uuid4()
        with database[1].begin() as session:
            session.add(
                ArtifactRow(
                    artifact_id=art_id,
                    execution_id=other_exec,
                    artifact_type="OBSERVATION",
                    source="capture",
                    producer_kind="TOOL",
                    producer_id="prepare-fixture",
                    content={"preflight_capture": cap.model_dump(mode="json")},
                    references=[],
                )
            )
        return art_id

    # 5a: Publish a DIFFERENT PreflightCapture -> decide() must reject with MATCHING_PERMISSION_SNAPSHOT_REQUIRED
    decision = case.authority.assess(case.request.candidate)
    other_capture = capture_preflight(
        database[1],
        case.runtime.clock,
        decision,
        task_id=case.request.task_id,
    )
    other_cap_id = _store_capture(other_capture)
    await harness.permission.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=other_capture,
            capture_artifact_id=other_cap_id,
            environment_id=other_capture.environment_id,
            reference="different-capture",
            preflight_fingerprints=[other_capture.operation_fingerprint],
            recoverable=True,
        ),
    )
    denied = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(
            version=published.version, decision="APPROVED", reason="Mismatched capture."
        ),
        credential=SIM_OPERATOR_CRED,
    )
    assert (
        denied.outcome == "REJECTED"
        and denied.reason == "MATCHING_PERMISSION_SNAPSHOT_REQUIRED"
    )
    assert (await harness.permission.audit(case.request.task_id))["grants"] == []

    # 5b: Restore matching Capture -> approve -> then swap Snapshot to a newer Capture before issue_permit
    source = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    cap_row = next(
        r
        for r in source.artifacts
        if r.artifact_id == published.capture_binding.capture_artifact_id
    )
    orig_capture = PreflightCapture.model_validate(
        cap_row.content["preflight_capture"]
    )
    await harness.permission.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=orig_capture,
            capture_artifact_id=cap_row.artifact_id,
            environment_id=orig_capture.environment_id,
            reference="matching-capture",
            preflight_fingerprints=[orig_capture.operation_fingerprint],
            recoverable=True,
        ),
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(
            version=published.version, decision="APPROVED", reason="Matching capture."
        ),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    newer_capture = capture_preflight(
        database[1],
        case.runtime.clock,
        decision,
        task_id=case.request.task_id,
    )
    newer_cap_id = _store_capture(newer_capture)
    await harness.permission.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=newer_capture,
            capture_artifact_id=newer_cap_id,
            environment_id=newer_capture.environment_id,
            reference="swapped-capture-after-approval",
            preflight_fingerprints=[newer_capture.operation_fingerprint],
            recoverable=True,
        ),
    )
    rejected_permit = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert rejected_permit.outcome == "REJECTED"
    assert rejected_permit.reason == "MATCHING_PERMISSION_SNAPSHOT_REQUIRED"
    _assert_zero_sandbox_operations(database)


# --- Test 6: Operation fingerprint / live generation change rejected ---


async def test_06_operation_fingerprint_change_rejected(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(version=published.version, decision="APPROVED", reason="OK"),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None
    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert issued.outcome == "APPROVED" and issued.permit is not None
    permit = issued.permit

    # 6a: Altered operation fingerprint passed to check_permit -> REJECTED
    gen = case.request.candidate.parameters["expected_generation"]
    assert type(gen) is int
    altered_op = case.request.candidate.model_copy(
        update={
            "parameters": {
                **case.request.candidate.parameters,
                "expected_generation": gen + 1,
            }
        }
    )
    mismatch = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        altered_op,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert mismatch.outcome == "REJECTED" and mismatch.reason == "PERMIT_SCOPE_MISMATCH"

    # 6b: Live Sandbox generation drifts -> check_permit rejects & invalidates Grant/Permit
    with database[1].begin() as session:
        session.execute(
            update(services)
            .where(services.c.service_id == case.request.candidate.target.resource_id)
            .values(generation=gen + 1)
        )
    drifted = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert drifted.outcome == "REJECTED" and drifted.reason in {
        "PREFLIGHT_STATE_CHANGED",
        "PREFLIGHT_PROPOSAL_STALE",
    }
    _assert_zero_sandbox_operations(database)


# --- Test 7: Ledger revision change rejected at Approval and Permit ---


async def test_07_ledger_revision_change_rejected(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(version=published.version, decision="APPROVED", reason="OK"),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None
    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert issued.outcome == "APPROVED" and issued.permit is not None
    permit = issued.permit

    # Advance Ledger revision after Permit issuance -> check_permit must reject & revoke
    with database[1].begin() as session:
        session.execute(
            update(LedgerRow)
            .where(LedgerRow.action_node_id == case.request.action_node_id)
            .values(revision=prep.request.ledger_revision + 1)
        )
    stale = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert stale.outcome == "REJECTED" and stale.reason == "PREPARED_EVIDENCE_CHANGED"
    audit = await harness.permission.audit(case.request.task_id)
    assert audit["grants"][0]["status"] == "REVOKED"
    _assert_zero_sandbox_operations(database)


# --- Test 8: Cross-task Proposal / Grant / Permit replay rejected ---


async def test_08_cross_task_proposal_replay_rejected(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(version=published.version, decision="APPROVED", reason="OK"),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None
    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert issued.outcome == "APPROVED" and issued.permit is not None
    permit = issued.permit

    # Create a distinct Task B owned by the same runtime actor
    other_task_id = await case.runtime.create_task(objective="Unrelated task B")
    with pytest.raises(AuthorizationBlocked, match="PREPARED_PROPOSAL_NOT_FOUND"):
        await harness.authorization.inspect_proposal(
            other_task_id, published.proposal_id, credential=SIM_OPERATOR_CRED
        )
    replay_decide = await harness.authorization.decide(
        other_task_id,
        published.proposal_id,
        HumanDecision(
            version=published.version, decision="APPROVED", reason="Cross-task replay."
        ),
        credential=SIM_OPERATOR_CRED,
    )
    assert (
        replay_decide.outcome == "REJECTED"
        and replay_decide.reason == "PREPARED_PROPOSAL_NOT_FOUND"
    )
    replay_issue = await harness.authorization.issue_permit(
        other_task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert (
        replay_issue.outcome == "REJECTED"
        and replay_issue.reason == "HUMAN_GRANT_REQUIRED"
    )
    replay_check = await harness.authorization.check_permit(
        other_task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert (
        replay_check.outcome == "REJECTED"
        and replay_check.reason == "PERMIT_SCOPE_MISMATCH"
    )
    _assert_zero_sandbox_operations(database)


# --- Test 9: Revoking approval invalidates Permit immediately ---


async def test_09_revoked_approval_invalidates_permit(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(version=published.version, decision="APPROVED", reason="OK"),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None
    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert issued.outcome == "APPROVED" and issued.permit is not None
    permit = issued.permit

    # Valid before revocation
    pre = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert pre.outcome == "APPROVED" and pre.reason == "PERMIT_VALID"

    # Non-operator cannot revoke
    with pytest.raises(PermissionError):
        await harness.authorization.revoke_approval(
            case.request.task_id,
            published.proposal_id,
            reason="Agent tried to revoke",
            credential=EXECUTOR_CRED,
        )

    # Human operator revokes approval
    revoked = await harness.authorization.revoke_approval(
        case.request.task_id,
        published.proposal_id,
        reason="Operator cancelled rollout",
        credential=SIM_OPERATOR_CRED,
    )
    assert revoked.outcome == "APPROVED" and revoked.reason == "HUMAN_APPROVAL_REVOKED"

    # Permit is now permanently REVOKED on both validate and consume
    post_val = await harness.authorization.check_permit(
        case.request.task_id,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=harness.identities.repair_executor,
        consume=False,
    )
    assert post_val.outcome == "REJECTED" and post_val.reason == "PERMIT_REVOKED"

    post_reissue = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert post_reissue.outcome == "REJECTED" and post_reissue.reason in {
        "GRANT_REVOKED",
        "HUMAN_APPROVAL_UNVERIFIED",
    }

    audit = await harness.permission.audit(case.request.task_id)
    assert audit["grants"][0]["status"] == "REVOKED"
    assert "EXECUTION_PERMIT_REVOKED" in {e["type"] for e in audit["events"]}
    _assert_zero_sandbox_operations(database)


# --- Test 10: Invalid execution identity rejected ---


async def test_10_invalid_execution_identity_rejected(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    env = case.request.candidate.target.environment_id

    # 10a: ExecutionIdentities rejects aliasing between roles
    with pytest.raises(ValueError, match="distinct"):
        ExecutionIdentities(
            investigator=harness.identities.investigator,
            confirmation_agent=harness.identities.investigator,
            repair_agent=harness.identities.repair_agent,
            human_approver=harness.identities.human_approver,
            repair_executor=harness.identities.repair_executor,
        )

    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    approved = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(version=published.version, decision="APPROVED", reason="OK"),
        credential=SIM_OPERATOR_CRED,
    )
    assert approved.outcome == "APPROVED" and approved.grant_id is not None

    forged_service = Principal(
        actor_id="forged-executor-service",
        role="SYSTEM_SERVICE",
        environments=(env,),
    )
    wrong_env_executor = Principal(
        actor_id=harness.identities.repair_executor.actor_id,
        role="SYSTEM_SERVICE",
        environments=("wrong-env",),
    )
    bad_principals = (
        harness.identities.investigator,
        harness.identities.confirmation_agent,
        harness.identities.repair_agent,
        harness.identities.human_approver,
        forged_service,
        wrong_env_executor,
    )
    for bad in bad_principals:
        with pytest.raises(PermissionError):
            await harness.authorization.issue_permit(
                case.request.task_id, approved.grant_id, principal=bad
            )

    issued = await harness.authorization.issue_permit(
        case.request.task_id,
        approved.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert issued.outcome == "APPROVED" and issued.permit is not None
    permit = issued.permit

    for bad in bad_principals:
        with pytest.raises(PermissionError):
            await harness.authorization.check_permit(
                case.request.task_id,
                permit.permit_id,
                permit.execution_id,
                permit.operation,
                principal=bad,
                consume=False,
            )
    _assert_zero_sandbox_operations(database)


# --- Test 11: Duplicate approval and duplicate Permit idempotency ---


async def test_11_duplicate_approval_and_duplicate_permit_idempotency(database):
    case, prep, batch_id = await _prepare_plan_b(database, "confirmed_ack")
    harness = _build_harness(case)
    published = await publish_prepared_proposal(
        case.runtime,
        case.authority,
        harness.permission,
        prep,
        trusted_sources=TRUSTED,
        confirmation_batch_id=batch_id,
    )
    decision = HumanDecision(
        version=published.version, decision="APPROVED", reason="Idempotent approval."
    )
    first_approve = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        decision,
        credential=SIM_OPERATOR_CRED,
    )
    second_approve = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        decision,
        credential=SIM_OPERATOR_CRED,
    )
    assert first_approve.outcome == "APPROVED" and first_approve.replayed is False
    assert second_approve.outcome == "APPROVED" and second_approve.replayed is True
    assert first_approve.grant_id == second_approve.grant_id

    # Conflicting decision after approval must reject
    conflict = await harness.authorization.decide(
        case.request.task_id,
        published.proposal_id,
        HumanDecision(
            version=published.version, decision="REJECTED", reason="Conflicting."
        ),
        credential=SIM_OPERATOR_CRED,
    )
    assert conflict.outcome == "REJECTED" and conflict.reason == "APPROVAL_DECISION_CONFLICT"

    # Duplicate permit issuance is idempotent
    p1 = await harness.authorization.issue_permit(
        case.request.task_id,
        first_approve.grant_id,
        principal=harness.identities.repair_executor,
    )
    p2 = await harness.authorization.issue_permit(
        case.request.task_id,
        first_approve.grant_id,
        principal=harness.identities.repair_executor,
    )
    assert p1.outcome == "APPROVED" and p1.replayed is False and p1.permit is not None
    assert p2.outcome == "APPROVED" and p2.replayed is True and p2.permit is not None
    assert p1.permit.permit_id == p2.permit.permit_id
    assert p1.permit.execution_id == p2.permit.execution_id

    audit = await harness.permission.audit(case.request.task_id)
    assert sum(e["type"] == APPROVAL_EVENT for e in audit["events"]) == 1
    assert sum(e["type"] == "PERMISSION_GRANTED" for e in audit["events"]) == 1
    assert sum(e["type"] == ISSUED_EVENT for e in audit["events"]) == 1
    _assert_zero_sandbox_operations(database)


# --- Test 12: Legacy unresolved Finding cannot bypass safety via adapter ---


@pytest.mark.parametrize("fake_batch_id", [None, uuid4()])
async def test_12_legacy_unresolved_finding_cannot_bypass_via_adapter(
    database, fake_batch_id
):
    """A legacy unresolved OPEN finding (without a real Plan B confirmation audit)
    cannot pass publish_prepared_proposal OR RepairAuthorization._revalidate,
    even if a legacy REPAIR_PROPOSAL_PREPARED event is forged into permission_events."""
    case = await _publish(database, "related-open", adjudicate=False)
    await _adjudicate(case)
    harness = _build_harness(case)

    # Without Plan B confirmation, prepare_repair only reaches CONFIRMATION_REQUIRED (never PREPARED)
    pending = await prepare_repair(
        case.runtime,
        case.authority,
        case.request,
        trusted_sources=TRUSTED,
        publish_confirmation=False,
    )
    assert pending.preparation_result == "CONFIRMATION_REQUIRED"
    assert any(b.code == "ACTION_FINDING_UNRESOLVED" for b in pending.blockers)

    source = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    decision = case.authority.assess(case.request.candidate)
    forged_prep = pending.model_copy(
        update={
            "preparation_result": "PREPARED",
            "blockers": [],
            "next_required_action": "REQUEST_HUMAN_APPROVAL",
        }
    )

    # 12a: Host bridge rejects forged PREPARED
    with pytest.raises(BridgeRejection):
        await publish_prepared_proposal(
            case.runtime,
            case.authority,
            harness.permission,
            forged_prep,
            trusted_sources=TRUSTED,
            confirmation_batch_id=fake_batch_id,
        )

    # 12b: Even if a legacy REPAIR_PROPOSAL_PREPARED row is injected into DB,
    # RepairAuthorization._revalidate must reject with PREPARED_EVIDENCE_CHANGED!
    draft = build_proposal_draft(source, forged_prep, decision)
    forged_proposal = RepairProposal(
        draft=draft,
        preparation=forged_prep,
        alternative_action_ids=[],
        confirmation_batch_id=fake_batch_id,
    )
    payload = forged_proposal.model_dump(mode="json")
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
    await harness.permission.publish_snapshot(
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
    rejected = await harness.authorization.decide(
        case.request.task_id,
        proposal_id,
        HumanDecision(
            version=version,
            decision="APPROVED",
            reason="Attempt to approve legacy unconfirmed finding.",
        ),
        credential=SIM_OPERATOR_CRED,
    )
    assert rejected.outcome == "REJECTED"
    assert rejected.reason == "PREPARED_EVIDENCE_CHANGED"
    assert (await harness.permission.audit(case.request.task_id))["grants"] == []
    _assert_zero_sandbox_operations(database)
