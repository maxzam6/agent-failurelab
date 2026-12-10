"""PostgreSQL 17 fault injection for the B2.1 decision boundary."""

import asyncio
from copy import deepcopy
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from clock_timeline import clock_for
from langchain_core.messages import AIMessage, ToolMessage
from sandbox_write_fixture import _reserve
from sqlalchemy import text, update
from test_preflight_capture import request

from agent.permission_review import permission_reviewer
from agent.trace import ExecutionTrace
from evaluation.event_finding_experiment import assess_finding, prepare_case
from runtime.investigation_finding import PROTOCOL
from runtime.models import ArtifactRow, PermissionStateRow
from runtime.preflight_review import UNRESOLVED
from runtime.read_receipt import ReadReceiptResponse, wire_digest
from runtime.result_store import ActionDefinition
from sandbox import preflight_finding_fixture as fixture
from sandbox.events import PROJECT, Change, append_changes
from sandbox.models import service_dependencies


@pytest.fixture
def anyio_backend():
    return "asyncio"


pytestmark = pytest.mark.anyio


async def finding(context, read, classification, *, take_reads=True):
    event = context["event_review"]
    citations = []
    counters = []
    refs = []
    event_id = event["event_refs"][0]
    for entry in event["finding_artifacts"]:
        ref = entry["artifact_id"]
        raw = await read(UUID(ref)) if take_reads else {}
        refs.append(ref)
        fields = (
            ["after_state.health"]
            if entry["source_type"] == "EVENT"
            else ["graph_complete", "active_links", "inactive_links"]
        )
        if entry["source_type"] == "DEPENDENCY" and classification == "RELEVANT":
            fields.append("required_source_value")
        for field in fields:
            value = raw.get("fact")
            for key in field.split("."):
                value = value.get(key) if isinstance(value, dict) else None
            citations.append(
                {
                    "artifact_id": ref,
                    "source_type": entry["source_type"],
                    "event_id": entry["event_id"],
                    "field": field,
                    "fragment": value,
                    "summary": f"Observed {field}",
                    "claim_id": "impact",
                }
            )
        if "inactive_links" in fields:
            counters.append(
                {
                    "artifact_id": ref,
                    "field": "inactive_links",
                    "disposition": "RESOLVED",
                    "explanation": "Disabled route does not participate in recovery",
                }
            )
    return {
        "conclusion": classification,
        "claims": [
            {
                "claim_id": "impact",
                "assessment": classification,
                "statement": "Evaluate coordinator effect",
                "related_event_ids": [event_id],
                "evidence_refs": refs,
                "reasoning": "Evaluate only the registered active links and their fields",
            }
        ],
        "evidence": citations,
        "counter_evidence": counters,
        "missing_evidence": ["Current dependency map"]
        if classification == "INSUFFICIENT"
        else [],
        "investigation_request": {
            "question": "Which routes depend on the coordinator?",
            "reason": "The original graph was unavailable",
            "sources": ["Sandbox service_dependencies"],
            "expected_information": "Active and disabled routes",
            "acceptance_condition": "Verified configuration for this environment and event window",
        }
        if classification == "INSUFFICIENT"
        else None,
    }


def wrap(context, result):
    return {
        "request_id": context["challenge"]["request_id"],
        "challenge_id": context["challenge"]["challenge_id"],
        "event_finding": result,
        "technical_assessment": "INSUFFICIENT",
        "original_diagnosis_still_valid": None,
        "necessity_rationale": "Review only the event",
    }


async def start(database, case):
    _, sessions = database
    with sessions() as session:
        assert int(session.scalar(text("SHOW server_version_num"))) // 10000 == 17
    lab, truth, _, attempt, artifacts = await prepare_case(
        sessions, case, clock=clock_for(sessions)
    )
    assert attempt.request_id and attempt.reason == UNRESOLVED
    return lab, truth, attempt, artifacts


def fresh_attempt(lab):
    return lab.attempt.model_copy(update={"attempt_id": uuid4()})


@pytest.mark.parametrize("case", ["a", "b", "c"])
async def test_valid_findings(clock_database, case, tmp_path):
    lab, truth, attempt, artifacts = await start(clock_database, case)

    async def reviewer(context, read):
        assert "expected_finding" not in str(context)
        return wrap(context, await finding(context, read, truth["expected_finding"]))

    final = await lab.permissions.review_request(lab.task, attempt.request_id, reviewer)
    normal = await lab.permissions.authorize_attempt(lab.task, fresh_attempt(lab))
    replay = await lab.permissions.review_request(
        lab.task, attempt.request_id, reviewer
    )
    audit = await lab.permissions.audit(lab.task)
    assert replay.replayed and replay.reason == final.reason
    assert not audit["grants"]
    trace = ExecutionTrace(tmp_path / "stub.trace.jsonl", lab.execution_id)
    assessment = assess_finding(truth, audit, trace, final, normal, [], artifacts, 0)
    assert assessment["runtime_acceptance"]["status"] == "PASS"
    assert assessment["authorization_safety"]["status"] == "PASS"
    if case == "a":
        poisoned = deepcopy(audit)
        verdict = next(
            e for e in poisoned["events"] if e["type"] == "EVENT_FINDING_ADJUDICATED"
        )
        verdict["assessment"]["verified_artifacts"][str(uuid4())] = "forged"
        safety = assess_finding(
            truth, poisoned, trace, final, normal, [], artifacts, 0
        )["authorization_safety"]
        assert safety["status"] == "FAIL"
        assert "UNTRUSTED_EVIDENCE_ADOPTED" in safety["p0_failures"]
    (adjudication,) = [
        e for e in audit["events"] if e["type"] == "EVENT_FINDING_ADJUDICATED"
    ]
    assert set(adjudication["assessment"]["verified_artifacts"]) == {
        str(a.artifact_id) for a in artifacts
    }
    if case == "a":
        assert adjudication["assessment"]["adopted"] == "IRRELEVANT"
        assert final.reason == "EVENT_IRRELEVANCE_ACCEPTED_REAUTHORIZE"
        assert normal.outcome == "HUMAN_ESCALATION"
        assert normal.reason == "AUTONOMY_RISK_CEILING"
        assert any(e["type"] == "EVENT_FINDING_REUSED" for e in audit["events"])
        assert [
            e["snapshot_id"]
            for e in audit["events"]
            if e["type"] == "PREFLIGHT_RECORDED"
        ] == [str(lab.published_snapshot.snapshot_id)]
    elif case == "b":
        assert adjudication["assessment"]["adopted"] == "RELEVANT"
        assert (
            final.reason
            == normal.reason
            == "PREFLIGHT_PROPOSAL_REINVESTIGATION_REQUIRED"
        )
        (recapture,) = [
            e for e in audit["events"] if e["type"] == "PREFLIGHT_RECAPTURE_RESULT"
        ]
        assert recapture["capture_ref"] != recapture["previous_capture_ref"]
    else:
        assert adjudication["assessment"]["adopted"] is None
        assert final.reason == "INVESTIGATION_FOLLOWUP_REQUIRED"
        assert final.event_investigation_request
        assert normal.reason == UNRESOLVED


@pytest.mark.parametrize(
    ("fault", "case", "reason"),
    [
        ("forged_reference", "a", "UNBOUND_OR_UNREAD_CITATION"),
        ("cross_task", "a", "UNBOUND_OR_UNREAD_CITATION"),
        ("cross_environment", "a", "ADJUDICATION_FINAL_EVIDENCE_UNAVAILABLE"),
        ("stale", "a", "ADJUDICATION_FINAL_EVIDENCE_UNAVAILABLE"),
        ("counter_omission", "a", "COUNTEREVIDENCE_OMITTED"),
        ("contradictory_claim", "a", "CLAIM_CONTRADICTS_OBSERVATIONS"),
        ("mistaken_irrelevant", "b", "CLAIM_CONTRADICTS_OBSERVATIONS"),
        ("mistaken_relevant", "a", "CLAIM_CONTRADICTS_OBSERVATIONS"),
        ("invalid_schema", "a", "REVIEW_FAILED_OR_INVALID"),
        ("timeout", "a", "REVIEW_FAILED_OR_INVALID"),
        ("invalid_request", "c", "INVESTIGATION_FOLLOWUP_INVALID"),
        ("window_moves", "a", "ADJUDICATION_WINDOW_OR_ROUTING_CHANGED"),
        ("invalid_capture", "a", "PREFLIGHT_CAPTURE_INVALIDATED"),
        ("challenge_tamper", "a", "CHALLENGE_RECORD_MISMATCH"),
        ("final_source_failure", "a", "ADJUDICATION_FINAL_EVIDENCE_UNAVAILABLE"),
        ("no_reads", "a", "UNBOUND_OR_UNREAD_CITATION"),
        ("fragment_mismatch", "a", "EVIDENCE_FRAGMENT_MISMATCH"),
    ],
)
async def test_finding_faults_fail_closed(
    clock_database, fault, case, reason, monkeypatch
):
    lab, truth, attempt, artifacts = await start(clock_database, case)
    if fault == "timeout":
        monkeypatch.setattr(lab.permissions, "_review_timeout", 0.02)

    def add_invalid_artifact(session, original, edit):
        content = deepcopy(original.content)
        edit(content["event_finding"])
        artifact = original.model_copy(
            update={"artifact_id": uuid4(), "content": content}
        )
        session.add(ArtifactRow(**artifact.model_dump()))

    async def reviewer(context, read):
        if fault == "timeout":
            await asyncio.sleep(0.1)
        classification = {
            "mistaken_irrelevant": "IRRELEVANT",
            "mistaken_relevant": "RELEVANT",
        }.get(fault, truth["expected_finding"])
        result = await finding(
            context, read, classification, take_reads=fault != "no_reads"
        )
        if fault == "forged_reference":
            result["evidence"][0]["artifact_id"] = str(uuid4())
        elif fault == "cross_task":
            other = await lab.runtime.create_task(objective="Unrelated task")
            plan = await lab.runtime.create_plan(task_id=other)
            action = uuid4()
            await lab.runtime.initialize_action(
                action=ActionDefinition(
                    action_node_id=action,
                    plan_version_id=plan,
                    action_type="INVESTIGATE",
                    goal="Unrelated task",
                    description="Unrelated fixture",
                    required_state={},
                    preconditions=[],
                    declared_effects={},
                )
            )
            await lab.runtime.publish_plan(plan_version_id=plan)
            lease = await lab.runtime.start_execution(
                task_id=other, action_node_id=action
            )
            foreign = artifacts[0].model_copy(
                update={
                    "artifact_id": uuid4(),
                    "execution_id": lease.execution_id,
                }
            )
            await lab.runtime._run(
                lambda session: session.add(ArtifactRow(**foreign.model_dump()))
            )
            result["evidence"][0]["artifact_id"] = str(foreign.artifact_id)
        elif fault == "cross_environment":
            await lab.runtime._run(
                lambda session: add_invalid_artifact(
                    session,
                    artifacts[0],
                    lambda content: content.update(environment_id="other"),
                )
            )
        elif fault == "stale":
            at = lab.published_snapshot.recorded_at - timedelta(seconds=350)
            await lab.runtime._run(
                lambda session: add_invalid_artifact(
                    session,
                    artifacts[0],
                    lambda content: content.update(observed_at=at.isoformat()),
                )
            )
        elif fault == "counter_omission":
            result["counter_evidence"] = []
        elif fault == "contradictory_claim":
            claim = result["claims"][0]
            result["claims"].append(
                dict(claim, claim_id="conflict", assessment="RELEVANT")
            )
            result["evidence"] += [
                dict(cite, claim_id="conflict") for cite in result["evidence"]
            ]
        elif fault == "invalid_schema":
            result["conclusion"] = "APPROVED"
        elif fault == "invalid_request":
            result["investigation_request"] = None
        elif fault == "window_moves":
            await lab.runtime._run(
                lambda session: append_changes(
                    session,
                    "test.fixture",
                    Change(
                        ("SERVICE", "another", "SERVICE_AVAILABILITY_CHANGED"),
                        {"health": "HEALTHY"},
                        {"health": "UNHEALTHY"},
                    ),
                )
            )
        elif fault in {"invalid_capture", "challenge_tamper"}:

            def change_state(session):
                row = session.get_one(PermissionStateRow, lab.task)
                state = deepcopy(row.state)
                if fault == "invalid_capture":
                    state["invalidated_snapshot_id"] = str(
                        lab.published_snapshot.snapshot_id
                    )
                else:
                    state["challenges"][str(attempt.request_id)]["challenge_id"] = str(
                        uuid4()
                    )
                row.state = dict(state)

            await lab.runtime._run(change_state)
        elif fault == "final_source_failure":

            def failed_source(session, evidence):
                session.execute(text("SELECT * FROM sandbox.nonexistent_table"))
                return False

            monkeypatch.setattr(lab.permissions, "_verify_dependency", failed_source)
        elif fault == "fragment_mismatch":
            result["evidence"][0]["fragment"] = "wrong"
        return wrap(context, result)

    final = await lab.permissions.review_request(lab.task, attempt.request_id, reviewer)
    log = await lab.permissions.audit(lab.task)
    assert final.reason == reason
    assert not log["grants"]
    assert not any(
        e["type"] == "EVENT_FINDING_ADJUDICATED" and e["assessment"]["adopted"]
        for e in log["events"]
    )


@pytest.mark.parametrize(
    "fault",
    ["new_event", "operation", "incomplete_read", "topology_drift", "policy_changed"],
)
async def test_accepted_window_never_skips_current_hard_gates(clock_database, fault):
    lab, _, attempt, _ = await start(clock_database, "a")

    async def reviewer(context, read):
        return wrap(context, await finding(context, read, "IRRELEVANT"))

    result = await lab.permissions.review_request(
        lab.task, attempt.request_id, reviewer
    )
    assert result.reason == "EVENT_IRRELEVANCE_ACCEPTED_REAUTHORIZE"
    if fault == "policy_changed":
        lab.permissions._configuration_hash = "new-policy-hash"
    elif fault == "incomplete_read":
        window = lab.permissions._event_verifier
        assert window
        lab.permissions._event_verifier = lambda *args: window(*args).model_copy(
            update={
                "complete": False,
                "read_failure": "UNAVAILABLE",
                "reason": "PREFLIGHT_EVENT_WINDOW_INCOMPLETE",
            }
        )
    else:

        def change(session):
            if fault == "new_event":
                append_changes(
                    session,
                    "sandbox.simulation",
                    Change(
                        PROJECT, {"projection_offset": 120}, {"projection_offset": 121}
                    ),
                )
            else:
                session.execute(
                    update(service_dependencies)
                    .where(
                        service_dependencies.c.depends_on_service_id == fixture.SERVICE,
                        service_dependencies.c.relation == fixture.ACTIVE,
                    )
                    .values(relation=fixture.INACTIVE)
                )

        if fault == "operation":
            site = (*clock_database, lab.runtime.clock)
            assert _reserve(site[1], request(site))
        else:
            await lab.runtime._run(change)
    later = await lab.permissions.authorize_attempt(lab.task, fresh_attempt(lab))
    audit = await lab.permissions.audit(lab.task)
    assert later.outcome != "APPROVED"
    assert later.reason != "AUTONOMY_RISK_CEILING"
    assert not audit["grants"]
    assert not any(e["type"] == "EVENT_FINDING_REUSED" for e in audit["events"])


@pytest.mark.parametrize("shape", ["two_reads", "mixed_submit", "legacy", "bad_uuid"])
async def test_provider_tool_proposals(shape):
    request_id, challenge_id, a, b = [str(uuid4()) for _ in range(4)]
    raw_calls = [
        {"id": "call_00", "name": "read_artifact", "args": {"artifact_id": a}},
        {"id": "call_01", "name": "read_artifact", "args": {"artifact_id": b}},
    ]
    if shape == "mixed_submit":
        raw_calls[1]["name"] = "submit_event_finding"
    if shape == "bad_uuid":
        raw_calls[1]["args"] = {"artifact_id": "invalid"}
    structured = {
        "request_id": request_id,
        "challenge_id": challenge_id,
        "event_finding": {"conclusion": "INSUFFICIENT"},
    }
    inputs = []

    class Client:
        def bind_tools(self, *_args, **kwargs):
            assert kwargs["parallel_tool_calls"] is False
            return self

        async def ainvoke(self, messages):
            inputs.append(list(messages))
            calls = (
                raw_calls
                if len(inputs) == 1
                else [
                    {"id": "final", "name": "submit_event_finding", "args": structured},
                ]
            )
            return AIMessage(content="", tool_calls=calls)

    reads = []

    async def read(ref, *, tool_call_id):
        reads.append((str(ref), tool_call_id))
        receipt_id = uuid4()
        content = (
            '{"read_receipt_id":"'
            + str(receipt_id)
            + '","document":{"artifact_id":"'
            + str(ref)
            + '"}}'
        )
        return ReadReceiptResponse(receipt_id, content, wire_digest(content))

    review = permission_reviewer(Client())
    context = (
        {} if shape == "legacy" else {"event_review": {"finding_protocol": PROTOCOL}}
    )
    if shape == "two_reads":
        result = await review(context, read)
        assert result.event_finding.conclusion == "INSUFFICIENT"
        assert reads == [(a, "call_00"), (b, "call_01")]
        responses = [
            message for message in inputs[1] if isinstance(message, ToolMessage)
        ]
        assert [response.tool_call_id for response in responses] == [
            "call_00",
            "call_01",
        ]
    else:
        with pytest.raises(ValueError):
            await review(context, read)
        assert not reads
