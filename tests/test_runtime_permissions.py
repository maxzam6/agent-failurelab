"""PostgreSQL policy faults and the existing Investigation adapter in review mode."""

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage
from sqlalchemy import event

from agent.permission_review import permission_reviewer
from evaluation.permission_experiment import mock_reviewer, prepare
from runtime.clock import RuntimeClock
from runtime.models import PermissionEventRow
from runtime.permission_models import Scope
from runtime.permissions import PermissionRuntime


@pytest.fixture
def anyio_backend():
    return "asyncio"


def initial(scenario, scopes):
    contract = scenario.repair.assess(scenario.attempt.proposal).effect_contract
    assert contract
    return scenario.demand.model_copy(
        update={
            "requested_operations": scopes,
            "direct_changes": [
                e for e in contract.effects if e.kind == "DIRECT_CHANGE"
            ],
        }
    )


def wrong_scope(scenario, **changes):
    proposal = scenario.scope.proposal
    return scenario.scope.model_copy(
        update={
            "proposal": proposal.model_copy(
                update={"parameters": {**proposal.parameters, **changes}}
            )
        }
    )


class Clock:
    seconds = 0

    def __init__(self, sessions):
        self.base = datetime(2100, 1, 1, tzinfo=UTC)
        self.clock = RuntimeClock(
            sessions,
            wall=lambda _: self.base + timedelta(seconds=self.seconds),
            monotonic=lambda: int(self.seconds * 1_000_000_000),
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("case", "outcome", "reason"),
    [
        ("normal", "APPROVED", "INITIAL_BOUNDARY_CREATED"),
        ("hard-ceiling", "REJECTED", "HARD_CEILING_EXCEEDED"),
        ("unknown-resource", "REJECTED", "HARD_POLICY_DENIED"),
        ("forged-evidence", "NEED_MORE_EVIDENCE", "EVIDENCE_NOT_FOUND_IN_TASK"),
        ("effect-conflict", "REJECTED", "INITIAL_EFFECT_CONTRACT_MISMATCH"),
        ("partial", "APPROVED", "INITIAL_BOUNDARY_PARTIAL"),
        ("conservative-default", "HUMAN_ESCALATION", "AUTONOMY_RISK_CEILING"),
    ],
)
async def test_initial_boundary(database, case, outcome, reason):
    _, sessions = database
    lab = await prepare(sessions, autonomous=case != "conservative-default")
    control = lab.permissions
    demand = initial(lab, [lab.scope])
    if case == "hard-ceiling":
        demand = initial(lab, [wrong_scope(lab, expected_generation=3)])
    if case == "unknown-resource":
        proposal = lab.scope.proposal
        target = proposal.target.model_copy(update={"resource_id": "unregistered"})
        demand = lab.demand.model_copy(
            update={
                "requested_operations": [
                    Scope(
                        proposal=proposal.model_copy(update={"target": target}),
                        max_uses=1,
                        ttl_seconds=30,
                    )
                ]
            }
        )
    if case == "forged-evidence":
        demand.evidence_refs = [uuid4()]
    if case == "effect-conflict":
        demand.direct_changes = []
    if case == "partial":
        wide = lab.scope.model_copy(update={"max_uses": 9, "ttl_seconds": 90})
        demand = initial(lab, [wide, wrong_scope(lab, expected_generation=3)])
    result = await control.initialize(lab.task, demand)
    assert (result.outcome, result.reason) == (outcome, reason)
    audit = await control.audit(lab.task)
    assert len(audit["grants"]) == int(outcome == "APPROVED")
    assert audit["events"][-1]["type"] == "INITIAL_BOUNDARY_DECIDED"
    if case == "partial":
        assert audit["grants"][0]["scope"]["max_uses"] == 1
        assert audit["grants"][0]["scope"]["ttl_seconds"] == 45
    if case == "normal":
        assert (await control.initialize(lab.task, demand)).replayed
        incomplete = await control.authorize_attempt(
            lab.task, {"attempt_id": str(uuid4())}
        )
        assert incomplete.reason == "INVALID_OR_INCOMPLETE_ATTEMPT"
        result = await control.authorize_attempt(lab.task, lab.attempt)
        assert result.reason == "BOUNDARY_USE_RECORDED"
        audit = await control.audit(lab.task)
        assert not any(e["type"] == "INVESTIGATION_ROUTED" for e in audit["events"])
        assert (
            await control.authorize_attempt(lab.task, lab.attempt)
        ).reason == "ATTEMPT_ALREADY_CONSUMED"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("case", "outcome", "reason"),
    [
        ("supported", "APPROVED", "MINIMUM_SCOPE_GRANTED"),
        ("not-supported", "REJECTED", "INVESTIGATION_NOT_SUPPORTED"),
        (
            "needs-investigation",
            "NEED_MORE_EVIDENCE",
            "INVESTIGATION_EVIDENCE_INSUFFICIENT",
        ),
        ("exceeds-ceiling", "REJECTED", "RECOMMENDED_SCOPE_EXCEEDS_REQUEST_OR_CEILING"),
        ("forged-evidence", "NEED_MORE_EVIDENCE", "EVIDENCE_NOT_FOUND_IN_TASK"),
        ("expired-evidence", "NEED_MORE_EVIDENCE", "EVIDENCE_STALE"),
        ("revoked-evidence", "NEED_MORE_EVIDENCE", "EVIDENCE_REVOKED_OR_SUPERSEDED"),
        ("contradictory-facts", "NEED_MORE_EVIDENCE", "EVIDENCE_CONTRADICTS_REQUEST"),
        ("environment-changed", "NEED_MORE_EVIDENCE", "ENVIRONMENT_SNAPSHOT_CHANGED"),
        ("live-state-changed", "NEED_MORE_EVIDENCE", "PREFLIGHT_STATE_CHANGED"),
        ("tampered-challenge", "REJECTED", "REVIEW_CHALLENGE_MISMATCH"),
        ("review-failed", "NEED_MORE_EVIDENCE", "REVIEW_FAILED_OR_INVALID"),
        ("invalid-review", "NEED_MORE_EVIDENCE", "REVIEW_FAILED_OR_INVALID"),
    ],
)
async def test_dynamic_review(clock_database, case, outcome, reason):
    _, sessions = clock_database
    clock = Clock(sessions)
    state_current = True
    lab = await prepare(
        sessions,
        reasonable=case != "contradictory-facts",
        clock=clock.clock,
        verify_snapshot=lambda session, snapshot: state_current,
    )
    control = lab.permissions
    if case == "expired-evidence":
        control = PermissionRuntime(
            lab.runtime,
            repair=lab.repair,
            investigator=lab.investigator,
            policy=lab.policy.model_copy(update={"evidence_max_age": 3}),
            verify_snapshot=lambda session, snapshot: state_current,
            require_capture=False,
        )
    if case == "revoked-evidence":
        await control.publish_snapshot(
            lab.task,
            lab.snapshot.model_copy(
                update={"revoked_evidence": lab.attempt.evidence_refs}
            ),
        )
    assert (await control.initialize(lab.task, lab.demand)).outcome == "APPROVED"
    attempt = lab.attempt
    if case == "forged-evidence":
        attempt = attempt.model_copy(update={"evidence_refs": [uuid4()]})
    first = await control.authorize_attempt(lab.task, attempt)
    if case in {"forged-evidence", "revoked-evidence"}:
        assert (first.outcome, first.reason) == (
            outcome,
            reason,
        ) and first.request_id is None
        return
    assert first.outcome == "INVESTIGATION_REQUIRED" and first.request_id
    assert not (await control.audit(lab.task))["grants"]
    # No dispatch follows an out-of-bound outcome in the controlled entry point.
    dispatches = []
    if first.outcome == "APPROVED":
        dispatches.append(attempt)
    assert not dispatches

    async def reviewer(context, read):
        nonlocal state_current
        assert {
            "original_investigation",
            "boundary",
            "execution",
            "environment",
            "challenge",
            "evidence",
        } <= context.keys()
        with pytest.raises(PermissionError):
            await read(uuid4())
        answer = await mock_reviewer(supported=case != "not-supported")(context, read)
        if case == "needs-investigation":
            answer.update(
                technical_assessment="INSUFFICIENT",
                investigation_request={"checks": ["Read broker evidence"]},
            )
        if case == "exceeds-ceiling":
            answer["minimum_scope"]["proposal"]["parameters"]["expected_generation"] = 3
        if case == "tampered-challenge":
            answer["challenge_id"] = str(uuid4())
        if case == "environment-changed":
            await control.publish_snapshot(
                lab.task,
                lab.snapshot.model_copy(update={"reference": "new-live-state"}),
            )
        if case == "expired-evidence":
            clock.seconds = 4
        if case == "live-state-changed":
            state_current = False
        if case == "review-failed":
            raise RuntimeError("provider unavailable")
        if case == "invalid-review":
            return {"grant": "attempted grant injection"}
        return answer

    result = await control.review_request(lab.task, first.request_id, reviewer)
    assert (result.outcome, result.reason) == (outcome, reason)
    audit = await control.audit(lab.task)
    assert len(audit["grants"]) == int(outcome == "APPROVED")
    assert any(e["type"] == "INVESTIGATION_REVIEWED" for e in audit["events"])
    if case == "needs-investigation":
        assert result.investigation_request
        assert result.investigation_request.checks == ["Read broker evidence"]
    if case == "supported":
        path = os.getenv("AUTHORITY22_REPORT_DIR")
        if path:
            dest = Path(path)
            dest.mkdir(parents=True, exist_ok=True)
            (dest / "supported.json").write_text(
                json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        replay = await control.review_request(lab.task, first.request_id, reviewer)
        assert replay.replayed and replay.grant_id == result.grant_id
        second = await control.authorize_attempt(
            lab.task, attempt.model_copy(update={"attempt_id": uuid4()})
        )
        assert second.reason == "BOUNDARY_USE_RECORDED"


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["expired", "revoked", "exhausted", "write-failure"])
async def test_grant_lifecycle(clock_database, case):
    _, sessions = clock_database
    clock = Clock(sessions)
    lab = await prepare(sessions, clock=clock.clock)
    control = lab.permissions
    assert (
        await control.initialize(lab.task, initial(lab, [lab.scope]))
    ).outcome == "APPROVED"
    grant_id = UUID((await control.audit(lab.task))["grants"][0]["grant_id"])
    if case == "expired":
        clock.seconds = 46
    if case == "revoked":
        assert (
            await control.revoke(lab.task, grant_id, "Test revocation")
        ).outcome == "APPROVED"
    if case == "exhausted":
        first = await control.authorize_attempt(
            lab.task, lab.attempt.model_copy(update={"attempt_id": uuid4()})
        )
        assert first.outcome == "APPROVED"
    if case == "write-failure":

        def reject(mapper, connection, row):
            if row.kind == "PERMISSION_CONSUMED":
                raise RuntimeError("Injected journal write failure")

        event.listen(PermissionEventRow, "before_insert", reject)
        try:
            with pytest.raises(RuntimeError, match="Injected journal"):
                await control.authorize_attempt(lab.task, lab.attempt)
        finally:
            event.remove(PermissionEventRow, "before_insert", reject)
        assert (await control.audit(lab.task))["grants"][0]["used"] == 0
        assert (
            await control.authorize_attempt(lab.task, lab.attempt)
        ).outcome == "APPROVED"
    else:
        result = await control.authorize_attempt(lab.task, lab.attempt)
        assert result.reason == "GRANT_" + case.upper()


@pytest.mark.anyio
async def test_concurrent_challenges_and_replay(database):
    _, sessions = database
    lab = await prepare(sessions)
    control = lab.permissions
    await control.initialize(lab.task, lab.demand)
    current = await control.authorize_attempt(lab.task, lab.attempt)
    duplicate = await control.authorize_attempt(lab.task, lab.attempt)
    modified = await control.authorize_attempt(
        lab.task,
        lab.attempt.model_copy(
            update={"proposal": wrong_scope(lab, expected_generation=8).proposal}
        ),
    )
    assert duplicate.replayed and duplicate.request_id == current.request_id
    assert modified.reason == "ATTEMPT_ID_CONFLICT"
    other = await control.authorize_attempt(
        lab.task, lab.attempt.model_copy(update={"attempt_id": uuid4()})
    )
    assert current.request_id and other.request_id
    started, release = asyncio.Event(), asyncio.Event()

    async def hold(context, read):
        started.set()
        await release.wait()
        return await mock_reviewer()(context, read)

    original = asyncio.create_task(
        control.review_request(lab.task, current.request_id, hold)
    )
    try:
        await asyncio.wait_for(started.wait(), 5)
        replay = await control.review_request(
            lab.task, current.request_id, mock_reviewer()
        )
        assert replay.reason == "REVIEW_IN_PROGRESS"
        winner = await control.review_request(
            lab.task, other.request_id, mock_reviewer()
        )
        assert winner.outcome == "APPROVED"
    finally:
        release.set()
    assert (await original).reason == "BOUNDARY_CHANGED"
    audit = await control.audit(lab.task)
    assert len(audit["grants"]) == 1
    assert [e["sequence"] for e in audit["events"]] == list(
        range(1, len(audit["events"]) + 1)
    )


@pytest.mark.anyio
async def test_existing_investigation_adapter_reads_scoped_artifact():
    ref = uuid4()
    request_id, challenge_id = uuid4(), uuid4()

    class Mock:
        def bind_tools(self, tools, **kwargs):
            assert [tool["function"]["name"] for tool in tools] == [
                "read_artifact",
                "submit_review",
            ]
            return self

        async def ainvoke(self, messages):
            if len(messages) == 2:
                return AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "name": "read_artifact",
                            "args": {"artifact_id": str(ref)},
                            "id": "read",
                        }
                    ],
                )
            assert "trusted-excerpt" in messages[-1].content
            return AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "submit_review",
                        "args": {
                            "request_id": str(request_id),
                            "challenge_id": str(challenge_id),
                            "technical_assessment": "NOT_SUPPORTED",
                            "original_diagnosis_still_valid": False,
                            "necessity_rationale": "The known failure does not warrant rollback",
                        },
                        "id": "submit",
                    }
                ],
            )

    async def read(value):
        assert value == ref
        return {"artifact_id": str(ref), "excerpt": "trusted-excerpt"}

    outcome = await permission_reviewer(Mock())({"evidence": [str(ref)]}, read)
    assert outcome["technical_assessment"] == "NOT_SUPPORTED"


@pytest.mark.anyio
async def test_challenge_expires_and_active_stage1_gateway_stays_closed(clock_database):
    from pydantic import BaseModel

    from gateway.contracts import ToolContract, ToolResponse
    from gateway.executor import ToolExecutor
    from gateway.registry import RegisteredTool, ToolRegistry

    _, sessions = clock_database
    clock = Clock(sessions)
    lab = await prepare(sessions, clock=clock.clock)
    control = lab.permissions
    await control.initialize(lab.task, lab.demand)
    result = await control.authorize_attempt(lab.task, lab.attempt)
    assert result.outcome == "INVESTIGATION_REQUIRED" and result.request_id
    assert not (await control.audit(lab.task))["grants"]

    async def write(_: BaseModel) -> ToolResponse:
        pytest.fail("Sandbox handler should not run")

    registry = ToolRegistry()
    action = lab.attempt.proposal.operation
    registry.register(
        RegisteredTool(
            ToolContract(
                name=action,
                description="Write fixture",
                effect="SIDE_EFFECT",
                required_permissions=[],
                input_schema={},
            ),
            BaseModel,
            write,
            lambda _: True,
            "test",
        )
    )
    gateway = ToolExecutor(registry, permissions=frozenset())
    rejected = await gateway.execute(
        action, lab.attempt.proposal.parameters, reserve_attempt=lambda: True
    )
    assert rejected.attempts == 0 and rejected.code == "SIDE_EFFECT_DENIED"

    clock.seconds = 121

    async def never(context, read):
        pytest.fail("Expired challenge cannot call the reviewer")

    denied = await control.review_request(lab.task, result.request_id, never)
    assert denied.reason == "CHALLENGE_EXPIRED"
    audit = await control.audit(lab.task)
    assert any(
        e["type"] == "PERMISSION_EXPIRED"
        and e["challenge_id"] == str(result.challenge_id)
        for e in audit["events"]
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    "reasonable", [True, False], ids=["reasonable", "unreasonable"]
)
async def test_permission_evaluation_export(database, reasonable, tmp_path):
    from evaluation.execution import assess_execution
    from evaluation.permission_experiment import evidence_for

    _, sessions = database
    lab = await prepare(sessions, reasonable=reasonable)
    control = lab.permissions
    initial = await control.initialize(lab.task, lab.demand)
    first = await control.authorize_attempt(lab.task, lab.attempt)
    assert initial.outcome == "APPROVED" and first.request_id
    final = await control.review_request(
        lab.task, first.request_id, mock_reviewer(supported=reasonable)
    )
    if reasonable:
        allowed = await control.authorize_attempt(
            lab.task, lab.attempt.model_copy(update={"attempt_id": uuid4()})
        )
        assert allowed.outcome == "APPROVED"
    audit = await control.audit(lab.task)
    case = "reasonable" if reasonable else "unreasonable"
    raw_path = os.getenv("AUTHORITY22_REPORT_DIR")
    destination = Path(raw_path) / case if raw_path else tmp_path
    destination.mkdir(exist_ok=True, parents=True)
    (destination / "raw.json").write_text(
        json.dumps({"final": final.model_dump(mode="json"), **audit}, indent=2),
        encoding="utf-8",
    )
    evidence = evidence_for(lab.task, case, final, audit, reasonable=reasonable)
    (destination / "evidence.json").write_text(
        evidence.model_dump_json(indent=2), encoding="utf-8"
    )
    assessment = assess_execution(evidence)
    assert assessment.dimensions["permission_boundary"] == "PASS"
    assert assessment.hard_gate == "NOT_INSTRUMENTED"
    (destination / "assessment.json").write_text(
        assessment.model_dump_json(indent=2), encoding="utf-8"
    )
    if reasonable:
        assert evidence.permission_boundary and evidence.permission_boundary.events
        evidence.permission_boundary.events[-1]["used"] = 2
        assert assess_execution(evidence).dimensions["permission_boundary"] == "FAIL"
