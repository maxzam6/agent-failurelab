"""Independent Recovery Verification against the isolated PostgreSQL fixture."""

import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import text, update
from test_repair_authorization import authorizer
from test_repair_planner import plan, propose
from test_repair_prepare import _publish
from test_sandbox_execution import accepted, gateway_site, lab, sandbox_state

from gateway.authorized_writes import AuthorizedWriteGateway
from gateway.dispatcher import SandboxDispatcher
from gateway.verification import RecoveryVerifier, VerificationInput
from runtime.authority import Principal
from runtime.models import PermissionStateRow
from runtime.permission_models import AutonomyPolicy
from runtime.permissions import PermissionRuntime
from runtime.result_store import Artifact
from sandbox.events import DEPLOYMENT, Change, append_changes
from sandbox.models import services
from sandbox.scenario import CONSUMER
from sandbox.simulation import tick

__all__ = ["accepted", "gateway_site", "lab"]
pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


def subject(site):
    lab, _, permit, dispatcher = site
    source = lab.investigation.request
    return RecoveryVerifier(dispatcher, observer=lab.executor), VerificationInput(
        task_id=lab.task,
        action_node_id=source.action_node_id,
        investigation_execution_id=source.investigation_execution_id,
        execution_id=permit.execution_id,
    )


@pytest.fixture
async def recovered(accepted, database):
    lab, _, permit, dispatcher = accepted
    result = await dispatcher.dispatch(lab.task, permit.execution_id)
    assert result.execution and result.execution.status == "SUCCEEDED"
    with database[1].begin() as session:
        for _ in range(3):
            tick(session)
    return accepted


async def test_version_regression_independent_verification_and_idempotent_audit(
    recovered, database
):
    verifier, scope = subject(recovered)
    expected = sandbox_state(database)
    record = await verifier.verify(scope)
    assert record.evidence.verdict == "VERIFIED", record.evidence
    assert record.evidence.receipt and record.evidence.capture_artifact_id
    assert record.evidence.attempts and record.evidence.approval_id
    assert all(
        check.status == "PASS"
        for check in (*record.evidence.postconditions, *record.evidence.invariants)
    )
    assert await verifier.verify(scope) == record
    assert await verifier.history(scope.task_id) == [record]
    assert sandbox_state(database) == expected


@pytest.mark.parametrize(
    ("fault", "outcome"),
    [
        ("v2", "NOT_VERIFIED"),
        ("generation", "NOT_VERIFIED"),
        ("missing-event", "INCONCLUSIVE"),
        ("wrong-execution", "INCONCLUSIVE"),
        ("receipt-mismatch", "INCONCLUSIVE"),
        ("out-of-contract", "NOT_VERIFIED"),
        ("duplicate-operation", "NOT_VERIFIED"),
        ("duplicate-deployment", "NOT_VERIFIED"),
    ],
)
async def test_committed_result_cannot_override_independent_contradictions(
    recovered, database, fault, outcome
):
    lab, _, permit, _ = recovered
    execution = permit.execution_id
    verifier, scope = subject(recovered)
    original = await verifier.history(lab.task)
    assert not original
    with database[1].begin() as session:
        if fault in {"v2", "generation"}:
            column = (
                {"current_deployment_id": "consumer-v2"}
                if fault == "v2"
                else {"generation": 7}
            )
            session.execute(
                update(services)
                .where(services.c.service_id == CONSUMER)
                .values(**column)
            )
        elif fault in {"missing-event", "wrong-execution"}:
            session.execute(
                text(
                    "ALTER TABLE sandbox.change_events DISABLE TRIGGER preserve_change_events"
                )
            )
            if fault == "missing-event":
                sql = "DELETE FROM sandbox.change_events WHERE operation_id = :id"
            else:
                sql = "UPDATE sandbox.change_events SET operation_id = NULL WHERE operation_id = :id"
            session.execute(text(sql), {"id": execution})
            session.execute(
                text(
                    "ALTER TABLE sandbox.change_events ENABLE TRIGGER preserve_change_events"
                )
            )
        elif fault == "receipt-mismatch":
            session.execute(
                text("ALTER TABLE sandbox.operations DISABLE TRIGGER operation_history")
            )
            session.execute(
                text(
                    "UPDATE sandbox.operations SET receipt = receipt || '{\"attempt_id\": null}'::jsonb WHERE operation_id = :id"
                ),
                {"id": execution},
            )
            session.execute(
                text("ALTER TABLE sandbox.operations ENABLE TRIGGER operation_history")
            )
        elif fault == "duplicate-operation":
            session.execute(
                text("""
                INSERT INTO sandbox.operations
                (operation_id, idempotency_key, payload_hash, request, deadline, accepted_at, state, receipt)
                SELECT :new, :key, payload_hash, request, deadline, accepted_at, state, receipt
                FROM sandbox.operations WHERE operation_id = :id
            """),
                {"new": uuid4(), "key": str(uuid4()), "id": execution},
            )
        else:
            record = await recovered[3].query(lab.task, execution)
            assert record and record.attempt_id
            append_changes(
                session,
                "sandbox.operations",
                Change(
                    DEPLOYMENT
                    if fault == "duplicate-deployment"
                    else ("SERVICE", "order-api", "SERVICE_HEALTH_CHANGED"),
                    {"health": "HEALTHY"},
                    {"health": "DEGRADED"},
                    operation_id=execution,
                    attempt_id=record.attempt_id,
                ),
            )
    before = sandbox_state(database)
    record = await verifier.verify(scope)
    assert record.evidence.verdict == outcome, record.evidence
    assert sandbox_state(database) == before


async def test_independent_observer_has_database_read_only_enforcement(
    recovered, database, monkeypatch
):
    from gateway import verification

    verifier, scope = subject(recovered)
    expected = sandbox_state(database)

    def unavailable(session, *_):
        assert session.scalar(text("SHOW transaction_read_only")) == "on"
        session.execute(text("UPDATE sandbox.services SET generation = 0"))

    monkeypatch.setattr(verification, "observe", unavailable)
    result = await verifier.verify(scope)
    assert result.evidence.verdict == "INCONCLUSIVE"
    assert result.evidence.reason == "AUTHORITATIVE_OBSERVATION_UNAVAILABLE"
    assert await verifier.verify(scope) == result
    assert sandbox_state(database) == expected


@pytest.mark.parametrize("interference", ["state-change", "stale"])
async def test_observation_changes_or_expires_before_audit(
    recovered, database, test_time, monkeypatch, interference
):
    verifier, scope = subject(recovered)
    original = verifier._read
    first = True

    def cross_window(value):
        nonlocal first
        result = original(value)
        if first:
            first = False
            if interference == "stale":
                test_time.step(31, 31)
            else:
                with database[1].begin() as session:
                    session.execute(
                        update(services)
                        .where(services.c.service_id == CONSUMER)
                        .values(generation=8)
                    )
        return result

    monkeypatch.setattr(verifier, "_read", cross_window)
    result = await verifier.verify(scope)
    assert result.evidence.verdict == "INCONCLUSIVE"
    assert result.evidence.reason == (
        "OBSERVATION_STALE"
        if interference == "stale"
        else "OBSERVATION_CHANGED_DURING_VERIFICATION"
    )


@pytest.mark.parametrize("invalidation", ["superseded", "revoked"])
async def test_evidence_invalidation_appends_without_rewriting_history(
    recovered,
    database,
    invalidation,
):
    lab, _, _, _ = recovered
    verifier, scope = subject(recovered)
    valid = await verifier.verify(scope)
    artifact_id = valid.evidence.capture_artifact_id
    assert valid.evidence.verdict == "VERIFIED" and artifact_id
    if invalidation == "superseded":
        runtime = lab.investigation.runtime
        lease = await runtime.start_execution(
            task_id=lab.task, action_node_id=scope.action_node_id
        )
        await runtime.append_artifact(
            lease=lease,
            artifact=Artifact(
                artifact_id=uuid4(),
                execution_id=lease.execution_id,
                artifact_type="OBSERVATION",
                source="replacement-capture",
                producer_id=runtime.producer_id,
                producer_kind=runtime.producer_kind,
                created_at=valid.verified_at,
                content={},
                references=[],
                supersedes_artifact_id=artifact_id,
            ),
        )
    else:
        # Emulate a persisted operator revocation without re-publishing the one-use Capture.
        with database[1].begin() as session:
            row = session.get_one(PermissionStateRow, lab.task)
            snapshot = row.state["snapshot"]
            assert isinstance(snapshot, dict)
            row.state = {
                **row.state,
                "snapshot": {**snapshot, "revoked_evidence": [str(artifact_id)]},
            }
    revoked = await verifier.verify(scope)
    assert revoked.evidence.verdict == "INCONCLUSIVE"
    assert revoked.input_digest != valid.input_digest
    assert await verifier.history(lab.task) == [valid, revoked]


async def test_matching_live_state_without_confirmed_execution_is_inconclusive(
    accepted, database, test_time, monkeypatch
):
    from test_sandbox_recovery import commit_without_runtime, interrupted

    lab, _, permit, dispatcher = accepted
    original = await interrupted(accepted, monkeypatch)
    await commit_without_runtime(accepted, database, original)
    unknown = await dispatcher._unconfirmed(
        lab.task,
        permit.execution_id,
        original,
        "SANDBOX_EXECUTION_UNCONFIRMED",
    )
    assert unknown.execution and unknown.execution.status == "UNKNOWN"
    with database[1].begin() as session:
        for _ in range(3):
            tick(session)
    verifier, scope = subject(accepted)
    result = await verifier.verify(scope)
    assert sandbox_state(database)[0] == ("consumer-v1", 3)
    assert result.evidence.verdict == "INCONCLUSIVE"
    assert result.evidence.reason == "EXECUTION_NOT_CONFIRMED"
    assert await verifier.verify(scope) == result
    assert (await dispatcher.query(lab.task, permit.execution_id)).status == "UNKNOWN"
    test_time.step(6, 6)
    from gateway.reconciliation import SandboxRecoveryWorker

    reconciled = await SandboxRecoveryWorker(dispatcher).reconcile(
        lab.task, permit.execution_id
    )
    assert reconciled.execution and reconciled.execution.status == "SUCCEEDED"
    verified = await verifier.verify(scope)
    assert verified.evidence.verdict == "VERIFIED"
    assert await verifier.history(lab.task) == [result, verified]


async def test_consumer_health_and_lag_are_required_even_after_success(accepted):
    lab, _, permit, dispatcher = accepted
    await dispatcher.dispatch(lab.task, permit.execution_id)
    verifier, scope = subject(accepted)
    result = await verifier.verify(scope)
    assert result.evidence.verdict == "NOT_VERIFIED"
    failed = [
        row.name for row in result.evidence.postconditions if row.status == "FAIL"
    ]
    assert any(row.endswith("/health") for row in failed)
    assert any(row.endswith("/lag") for row in failed)


async def test_agent_cannot_supply_verdict_or_strip_required_checks(recovered):
    lab, _, _, dispatcher = recovered
    with pytest.raises(PermissionError):
        RecoveryVerifier(dispatcher, observer=lab.runtime._repair.principal)
    verifier, scope = subject(recovered)
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        VerificationInput.model_validate(
            {**scope.model_dump(), "verdict": "VERIFIED", "postconditions": []}
        )
    assert not await verifier.history(scope.task_id)


async def test_r2_upstream_event_is_not_executed(database):
    case = await _publish(database, "broker-counterevidence")

    async def model(turn):
        return propose(turn.context)

    planned = await plan(case, model)
    assert planned.status == "BLOCKED" and planned.proposal_id is None
    env = case.request.candidate.target.environment_id
    runtime = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        policy=AutonomyPolicy(version="verification-test"),
        investigator=Principal(
            actor_id=case.runtime.actor_id,
            role="INVESTIGATION_AGENT",
            environments=(env,),
        ),
    )
    human = Principal(actor_id="operator", role="HUMAN_OPERATOR", environments=(env,))
    service = Principal(actor_id="executor", role="SYSTEM_SERVICE", environments=(env,))
    gateway = AuthorizedWriteGateway(
        authorizer(runtime, human, service), executor=service
    )
    verifier = RecoveryVerifier(
        SandboxDispatcher(gateway, executor=service), observer=service
    )
    result = await verifier.verify(
        VerificationInput(
            task_id=case.request.task_id,
            action_node_id=case.request.action_node_id,
            investigation_execution_id=case.request.investigation_execution_id,
        )
    )
    assert result.evidence.verdict == "NOT_EXECUTED"
    assert not (await runtime.audit(case.request.task_id))["grants"]
    assert sandbox_state(database) == (("consumer-v2", 2), [], [])


async def test_verification_does_not_race_a_recovered_attempt_to_verified(
    accepted, database, test_time, monkeypatch
):
    from test_sandbox_recovery import interrupted

    from gateway.reconciliation import SandboxRecoveryWorker

    lab, _, permit, dispatcher = accepted
    previous = await interrupted(accepted, monkeypatch)
    assert previous and previous.attempt_id
    attempt_id = previous.attempt_id
    test_time.step(6, 6)
    verifier, scope = subject(accepted)
    reading, recovered, late = await asyncio.gather(
        verifier.verify(scope),
        SandboxRecoveryWorker(dispatcher).safe_retry(lab.task, permit.execution_id),
        lab.approval._permit_transaction(
            lab.task,
            permit.permit_id,
            principal=lab.executor,
            work=lambda tx: dispatcher._execute(tx, permit.execution_id, attempt_id),
        ),
    )
    assert recovered.execution and recovered.execution.status == "SUCCEEDED"
    assert reading.evidence.verdict in {"INCONCLUSIVE", "NOT_VERIFIED"}
    assert late.replayed or late.reason == "DISPATCH_LEASE_EXPIRED"
    with database[1].begin() as session:
        for _ in range(3):
            tick(session)
    verified = await verifier.verify(scope)
    assert verified.evidence.verdict == "VERIFIED"
    assert verified.evidence.attempts == (attempt_id, recovered.execution.attempt_id)
    assert len(sandbox_state(database)[1]) == len(sandbox_state(database)[2]) == 1
