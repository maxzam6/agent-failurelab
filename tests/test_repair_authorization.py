"""Stage 5A against the real permission journal, Clock, and read-only Preflight."""

import asyncio
from dataclasses import dataclass
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import func, select
from test_repair_planner import plan, propose
from test_repair_prepare import TRUSTED, PublishedInvestigation, _publish

from agent.repair import adjudicate_repair_claims
from agent.repair_approval_routes import repair_approval_router
from agent.repair_authorization import AuthorizationLimits, RepairAuthorization
from gateway.executor import ToolExecutor
from runtime.authority import OperationAuthority, Principal, ResourceRegistry
from runtime.models import PermissionStateRow
from runtime.permission_models import (
    Attempt,
    AuthorizationResult,
    AutonomyPolicy,
    Ceiling,
    HumanDecision,
    InitialDemand,
    Scope,
    SnapshotInput,
)
from runtime.permissions import PermissionRuntime
from runtime.preflight_capture import PreflightCapture
from runtime.read_receipt import source_digest
from runtime.result_store import LedgerUpdate
from sandbox.models import operations, services
from sandbox.preflight_review import review_preflight

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]
OPERATOR_CREDENTIAL = "Bearer fixture-operator-credential"


@dataclass
class ApprovalCase:
    investigation: PublishedInvestigation
    runtime: PermissionRuntime
    approval: RepairAuthorization
    executor: Principal
    human: Principal
    proposal_id: UUID
    version: str

    @property
    def task(self):
        return self.investigation.request.task_id

    def decision(self, verdict="APPROVED"):
        return HumanDecision(
            version=self.version,
            decision=verdict,
            reason="Reviewed the exact proposal.",
        )

    async def decide(self, verdict="APPROVED"):
        return await self.approval.decide(
            self.task,
            self.proposal_id,
            self.decision(verdict),
            credential=OPERATOR_CREDENTIAL,
        )

    async def issue(self, grant_id):
        return await self.approval.issue_permit(
            self.task, grant_id, principal=self.executor
        )


def authorizer(runtime, human, executor, limits=None):
    async def authenticate(credential):
        if credential == OPERATOR_CREDENTIAL:
            return human
        if credential == "Bearer fixture-agent":
            return runtime._repair.principal
        if credential == "Bearer fixture-reviewer":
            return runtime._investigator
        return None

    return RepairAuthorization(
        runtime,
        authenticate_operator=authenticate,
        operators=frozenset({human}),
        executor=executor,
        limits=limits or AuthorizationLimits(),
    )


@pytest.fixture
async def lab(database):
    case = await _publish(database, "valid")

    async def planner(turn):
        return propose(turn.context)

    planned = await plan(case, planner)
    assert (
        planned.status == "PREPARED"
        and planned.proposal is not None
        and planned.proposal_id
    )
    target = case.request.candidate.target
    env = target.environment_id
    investigator = Principal(
        actor_id=case.runtime.actor_id, role="INVESTIGATION_AGENT", environments=(env,)
    )
    human = Principal(
        actor_id="fixture-real-operator", role="HUMAN_OPERATOR", environments=(env,)
    )
    executor = Principal(
        actor_id="fixture-dispatch-service", role="SYSTEM_SERVICE", environments=(env,)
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

    runtime = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        investigator=investigator,
        verify_snapshot=verify_live_state,
        event_verifier=review_preflight,
        policy=AutonomyPolicy(
            version="stage5-test",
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
    view = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    capture_artifact = next(row for row in view.artifacts if row.source == "capture")
    assert isinstance(capture_artifact.content, dict)
    capture = PreflightCapture.model_validate(
        capture_artifact.content["preflight_capture"]
    )
    await runtime.publish_snapshot(
        case.request.task_id,
        SnapshotInput(
            capture=capture,
            capture_artifact_id=capture_artifact.artifact_id,
            environment_id=env,
            reference="current read-only Capture",
            preflight_fingerprints=[capture.operation_fingerprint],
            recoverable=True,
        ),
    )
    return ApprovalCase(
        case,
        runtime,
        authorizer(runtime, human, executor),
        executor,
        human,
        planned.proposal_id,
        source_digest(planned.proposal.model_dump(mode="json")),
    )


async def test_authenticated_http_approval_grants_exact_scope_and_records_single_use(
    lab, database, monkeypatch
):
    async def forbidden(*args, **kwargs):
        pytest.fail("An approval or Permit called the Gateway")

    monkeypatch.setattr(ToolExecutor, "execute", forbidden)
    app = FastAPI()
    app.include_router(repair_approval_router(lab.approval))
    url = f"/tasks/{lab.task}/repair-proposals/{lab.proposal_id}"
    headers = {"Authorization": OPERATOR_CREDENTIAL}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://approval"
    ) as client:
        review = await client.get(url, headers=headers)
        assert review.status_code == 200
        info = review.json()
        assert (
            info["binding"]["version"] == lab.version and info["status"] == "PREPARED"
        )
        assert info["proposal"]["draft"]["candidate"]["advisory_risk"] == "R0"
        assert info["proposal"]["preparation"]["actual_risk"] == "R3"
        response = await client.post(
            url + "/decision",
            headers=headers,
            json=lab.decision().model_dump(mode="json"),
        )
    judgment = AuthorizationResult.model_validate_json(response.content)
    assert (
        judgment.outcome == "APPROVED"
        and judgment.approval is not None
        and judgment.grant_id
    )
    assert judgment.approval.approver == lab.human
    assert (
        judgment.approval.decided_at is not None
        and judgment.approval.decision == lab.decision()
    )
    issue = await lab.issue(judgment.grant_id)
    assert isinstance(issue, AuthorizationResult) and issue.permit
    permit = issue.permit
    assert permit.binding == judgment.approval.binding
    assert permit.operation == lab.investigation.request.candidate
    assert (
        permit.effect_contract
        == lab.investigation.authority.assess(permit.operation).effect_contract
    )

    async def consume():
        return await lab.approval.check_permit(
            lab.task,
            permit.permit_id,
            permit.execution_id,
            permit.operation,
            principal=lab.executor,
            consume=True,
        )

    consumed = await asyncio.gather(consume(), consume())
    assert sorted((result.outcome, result.replayed) for result in consumed) == [
        ("APPROVED", False),
        ("REJECTED", True),
    ]
    audit = await lab.runtime.audit(lab.task)
    [grant] = audit["grants"]
    assert (
        grant["scope"]["max_uses"] == 1
        and grant["used"] == 1
        and grant["status"] == "EXHAUSTED"
    )
    assert all(
        kind in {item["type"] for item in audit["events"]}
        for kind in (
            "HUMAN_REPAIR_APPROVAL_DECIDED",
            "PERMISSION_GRANTED",
            "EXECUTION_PERMIT_ISSUED",
            "EXECUTION_PERMIT_CONSUMED",
        )
    )
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(operations)) == 0
        assert (
            session.scalar(
                select(services.c.generation).where(
                    services.c.service_id == permit.operation.target.resource_id
                )
            )
            == 2
        )


@pytest.mark.parametrize(
    "credential", ["", "Bearer fixture-agent", "Bearer fixture-reviewer"]
)
async def test_agent_and_reviewer_cannot_authenticate_as_operator(lab, credential):
    with pytest.raises(PermissionError, match="human operator"):
        await lab.approval.decide(
            lab.task, lab.proposal_id, lab.decision(), credential=credential
        )
    assert not (await lab.runtime.audit(lab.task))["grants"]


async def test_human_rejection_is_terminal_and_idempotent(lab):
    rejected, replay = await asyncio.gather(
        lab.decide("REJECTED"), lab.decide("REJECTED")
    )
    assert rejected.outcome == replay.outcome == "REJECTED"
    assert {rejected.replayed, replay.replayed} == {True, False}
    assert (await lab.decide()).reason == "PROPOSAL_ALREADY_DECIDED"
    audit = await lab.runtime.audit(lab.task)
    assert not audit["grants"]
    assert (
        sum(
            event["type"] == "HUMAN_REPAIR_APPROVAL_DECIDED"
            for event in audit["events"]
        )
        == 1
    )


@pytest.mark.parametrize(
    "change", ["version", "ledger", "claim", "revocation", "registry", "expired"]
)
async def test_approval_checks_current_version_and_trusted_evidence(
    lab, database, test_time, change
):
    command = lab.decision()
    case = lab.investigation
    if change == "version":
        command = command.model_copy(update={"version": "0" * 64})
    elif change == "ledger":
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
    elif change == "claim":
        await adjudicate_repair_claims(
            case.runtime,
            case.authority,
            case.request,
            citations=[],
            trusted_sources=TRUSTED,
        )
    elif change == "revocation":
        with database[1].begin() as session:
            row = session.get_one(PermissionStateRow, lab.task)
            snapshot = row.state["snapshot"]
            assert isinstance(snapshot, dict)
            row.state = {
                **row.state,
                "snapshot": {**snapshot, "revoked_evidence": [str(case.broker)]},
            }
    elif change == "registry":
        lab.runtime._repair = OperationAuthority(
            case.authority.principal, ResourceRegistry(())
        )
    elif change == "expired":
        test_time.step(utc=121, mono=121)
    result = await lab.approval.decide(
        lab.task, lab.proposal_id, command, credential=OPERATOR_CREDENTIAL
    )
    assert (
        result.reason
        == {
            "version": "PROPOSAL_VERSION_MISMATCH",
            "ledger": "PREPARED_EVIDENCE_CHANGED",
            "claim": "PREPARED_EVIDENCE_CHANGED",
            "revocation": "PREPARED_EVIDENCE_CHANGED",
            "registry": "PREPARED_ACTION_AUTHORITY_CHANGED",
            "expired": "PREPARED_PROPOSAL_EXPIRED",
        }[change]
    )
    assert not (await lab.runtime.audit(lab.task))["grants"]


async def test_new_proposal_revokes_old_authorization_at_next_check(lab):
    grant = (await lab.decide()).grant_id
    issued = await lab.issue(grant)
    assert isinstance(issued, AuthorizationResult) and issued.permit is not None
    permit = issued.permit

    async def newer(turn):
        draft = propose(turn.context)
        draft.content["turn"]["selection_reason"] = (
            "Revised proposal requires a separate human decision."
        )
        return draft

    replacement = await plan(lab.investigation, newer)
    assert (
        replacement.status == "PREPARED" and replacement.proposal_id != lab.proposal_id
    )
    check = await lab.approval.check_permit(
        lab.task,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=lab.executor,
    )
    assert check.reason == "PREPARED_PROPOSAL_SUPERSEDED"
    assert isinstance(check, AuthorizationResult) and check.permit.status == "REVOKED"
    assert (await lab.runtime.audit(lab.task))["grants"][0]["status"] == "REVOKED"


@pytest.mark.parametrize("mode", ["revoke", "expire", "broaden"])
async def test_permit_rejects_revocation_expiry_or_scope_widening(lab, test_time, mode):
    result = await lab.decide()
    assert result.grant_id
    issue = await lab.issue(result.grant_id)
    assert isinstance(issue, AuthorizationResult) and issue.permit
    permit = issue.permit
    operation = permit.operation
    if mode == "revoke":
        await lab.runtime.revoke(
            lab.task, permit.grant_id, "Operator revoked the approval."
        )
    elif mode == "expire":
        test_time.step(utc=31, mono=31)
    else:
        operation = operation.model_copy(
            update={
                "target": operation.target.model_copy(
                    update={"resource_id": "different"}
                )
            }
        )
    check = await lab.approval.check_permit(
        lab.task,
        permit.permit_id,
        permit.execution_id,
        operation,
        principal=lab.executor,
        consume=True,
    )
    assert check.outcome == "REJECTED"
    assert (
        check.reason
        == {
            "revoke": "PERMIT_REVOKED",
            "expire": "PERMIT_EXPIRED",
            "broaden": "PERMIT_SCOPE_MISMATCH",
        }[mode]
    )
    assert (await lab.runtime.audit(lab.task))["grants"][0]["used"] == 0


async def test_concurrent_approval_and_permit_issue_and_legacy_paths(lab):
    first, duplicate = await asyncio.gather(lab.decide(), lab.decide())
    assert first.outcome == duplicate.outcome == "APPROVED"
    assert first.grant_id == duplicate.grant_id and first.grant_id is not None
    assert {first.replayed, duplicate.replayed} == {True, False}
    first_permit, duplicate_permit = await asyncio.gather(
        lab.issue(first.grant_id), lab.issue(first.grant_id)
    )
    assert isinstance(first_permit, AuthorizationResult) and isinstance(
        duplicate_permit, AuthorizationResult
    )
    assert first_permit.permit == duplicate_permit.permit
    assert {first_permit.replayed, duplicate_permit.replayed} == {True, False}
    with pytest.raises(PermissionError, match="execution service"):
        await lab.approval.issue_permit(
            lab.task, first.grant_id, principal=lab.runtime._repair.principal
        )
    legacy = await lab.runtime.authorize_attempt(
        lab.task,
        Attempt(attempt_id=uuid4(), proposal=lab.investigation.request.candidate),
    )
    assert legacy.outcome != "APPROVED"
    audit = await lab.runtime.audit(lab.task)
    [grant] = audit["grants"]
    assert grant["used"] == 0

    async def reviewer(*_):
        pytest.fail("Human Challenge reached the LLM reviewer")

    replay = await lab.runtime.review_request(
        lab.task, UUID(grant["request_id"]), reviewer
    )
    assert replay.reason == "HUMAN_OPERATOR_REQUIRED"


async def test_legacy_autonomy_cannot_grant_r3_on_a_prepared_task(lab):
    case = lab.investigation
    candidate = case.request.candidate
    contract = case.authority.assess(candidate).effect_contract
    assert contract is not None
    source = await case.runtime.read_repair_source(
        task_id=lab.task,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    result = await lab.runtime.initialize(
        lab.task,
        InitialDemand(
            repair_plan_id=source.action.plan_version_id,
            target_environment=candidate.target.environment_id,
            requested_operations=[
                Scope(proposal=candidate, max_uses=1, ttl_seconds=20)
            ],
            incident="Held Consumer record.",
            diagnosis="Consult the prepared evidence.",
            repair_plan="Plan the proposed rollback.",
            key_claims=[],
            direct_changes=[
                effect for effect in contract.effects if effect.kind == "DIRECT_CHANGE"
            ],
            expected_downstream_effects=[],
            allowed_side_effects=[],
            required_preconditions=[],
            expected_outcomes=[],
            risk_rationale="Review the registered R3 action.",
            evidence_refs=case.refs,
            alternatives=[],
        ),
    )
    assert result.reason == "PREPARED_PROPOSAL_REQUIRES_HUMAN_APPROVAL"
    assert not (await lab.runtime.audit(lab.task))["grants"]
    assert (await lab.decide()).outcome == "APPROVED"


async def test_revocation_racing_with_issuance_leaves_no_usable_permit(lab):
    approved = await lab.decide()
    assert approved.grant_id is not None
    issue, revoke = await asyncio.gather(
        lab.issue(approved.grant_id),
        lab.runtime.revoke(lab.task, approved.grant_id, "Revoked before execution."),
    )
    assert revoke.outcome == "APPROVED"
    assert isinstance(issue, AuthorizationResult)
    if issue.permit is not None:
        permit = issue.permit
        checked = await lab.approval.check_permit(
            lab.task,
            permit.permit_id,
            permit.execution_id,
            permit.operation,
            principal=lab.executor,
        )
        assert checked.reason == "PERMIT_REVOKED"
    else:
        assert issue.reason == "GRANT_REVOKED"


async def test_issued_permit_revalidates_claims_before_consumption(lab):
    approved = await lab.decide()
    issue = await lab.issue(approved.grant_id)
    assert isinstance(issue, AuthorizationResult) and issue.permit
    case = lab.investigation
    await adjudicate_repair_claims(
        case.runtime,
        case.authority,
        case.request,
        citations=[],
        trusted_sources=TRUSTED,
    )
    permit = issue.permit
    result = await lab.approval.check_permit(
        lab.task,
        permit.permit_id,
        permit.execution_id,
        permit.operation,
        principal=lab.executor,
        consume=True,
    )
    assert isinstance(result, AuthorizationResult) and result.permit
    assert (
        result.reason == "PREPARED_EVIDENCE_CHANGED"
        and result.permit.status == "REVOKED"
    )
    assert (await lab.runtime.audit(lab.task))["grants"][0]["used"] == 0
