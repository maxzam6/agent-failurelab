"""Exercise Broker provenance through Sandbox, Gateway, Agent Graph and Prepare."""

import json
from copy import deepcopy
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from test_m13_integration import (
    anyio_backend,
    client,
    dispatch,
    investigation,
    last_ref,
    logs,
    proposal,
    tool,
)
from test_repair_planner import investigate, propose, scope_for
from test_repair_prepare import TRUSTED, cite_claims, repair_claims

from agent.graph import run_agent
from agent.model_context import model_context
from agent.repair import RepairPrepareRequest, adjudicate_repair_claims, prepare_repair
from agent.repair_planner import run_repair_planner
from evaluation.permission_experiment import ENVIRONMENT
from runtime.authority import (
    OperationAuthority,
    OperationProposal,
    Principal,
    ResourceIdentity,
)
from runtime.models import PermissionStateRow
from runtime.permission_models import Snapshot
from runtime.repair_claims import CLAIM_STATEMENTS, RepairClaim
from runtime.result_store import ActionDefinition, Artifact, Completion, WriterLease
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.broker_provenance import (
    BROKER_PARSER_SOURCE,
    BROKER_RECORD_TOOL,
    BROKER_SCHEMA_SOURCE,
    read_analysis,
    read_broker_record,
)
from sandbox.events import DEPLOYMENT
from sandbox.preflight import capture_preflight
from sandbox.scenario import BROKER, CONSUMER, TOPIC
from sandbox.simulation import CAPTURED, MALFORMED, SAMPLE_OFFSET, seed_stage1

pytestmark = pytest.mark.anyio
__all__ = ["anyio_backend", "client", "investigation"]
ARGUMENTS = {
    "service_id": BROKER,
    "topic": TOPIC,
    "partition": 0,
    "offset": SAMPLE_OFFSET,
}


@pytest.mark.parametrize(
    "variant", ["version_regression", "upstream_event", "report_only", "not_ready"]
)
async def test_investigation_produces_provenance_used_by_prepare(
    database, investigation, variant, monkeypatch
):
    agent, store, _ = investigation
    sessions = database[1]
    with sessions.begin() as session:
        seed_stage1(
            session,
            ENVIRONMENT,
            "upstream_event" if variant == "upstream_event" else "version_regression",
        )
    authority = OperationAuthority(
        Principal(actor_id="repair", role="REPAIR_AGENT", environments=(ENVIRONMENT,)),
        sandbox_resource_registry((ENVIRONMENT,)),
    )
    candidate = OperationProposal(
        target=ResourceIdentity(
            environment_id=ENVIRONMENT,
            resource_type=DEPLOYMENT[0],
            resource_id=CONSUMER,
        ),
        operation=ROLLBACK,
        parameters={
            "expected_current_version": "v2",
            "expected_generation": 2,
            "target_version": "v1",
        },
    )
    capture = capture_preflight(
        sessions, store.clock, authority.assess(candidate), task_id=agent.scope.task_id
    )
    capture_store = PostgresRuntime(
        sessions,
        actor_id=store.actor_id,
        clock=store.clock,
        producer_kind="RUNTIME",
        producer_id="prepare-fixture",
    )
    capture_artifact = await capture_store.append_artifact(
        lease=agent.lease,
        artifact=Artifact(
            artifact_id=uuid4(),
            execution_id=agent.lease.execution_id,
            artifact_type="OBSERVATION",
            source="capture",
            producer_id=capture_store.producer_id,
            producer_kind="RUNTIME",
            created_at=store.clock.utc_now(),
            content={"preflight_capture": capture.model_dump(mode="json")},
            references=[],
        ),
    )
    read_before_expansion = await dispatch(agent, tool(BROKER_RECORD_TOOL, **ARGUMENTS))
    assert read_before_expansion.error is not None
    assert read_before_expansion.error.code == "INVESTIGATION_SCOPE_EXPANSION_REQUIRED"
    assert agent.budget.tool_calls == 0
    turn = 0
    observations: list[str] = []
    proof_refs: list[str] = []
    claims: list[RepairClaim] = []
    record_ref = ""
    valid = variant != "upstream_event"
    closing = None
    report_writes = 0
    append = store.append_artifact

    async def lose_report_ack(*, artifact: Artifact, lease: WriterLease):
        nonlocal report_writes
        row = await append(artifact=artifact, lease=lease)
        if artifact.artifact_type == "CONCLUSION":
            report_writes += 1
            raise TimeoutError("Report and Handoff committed before acknowledgement")
        return row

    if variant == "version_regression":
        monkeypatch.setattr(store, "append_artifact", lose_report_ack)

    async def model(context):
        nonlocal turn, record_ref, closing
        turn += 1
        visible = json.loads(json.dumps(model_context(context)))
        last = visible["last_result"]
        ledger = visible["ledger"]
        if turn == 1:
            assert BROKER_RECORD_TOOL in {entry["name"] for entry in visible["tools"]}
            return tool("get_deployment_history", service_id=CONSUMER)
        if turn == 2:
            observations.append(last_ref(last["output"]))
            return logs()
        if turn == 3:
            observations.append(last_ref(last["output"]))
            return proposal(
                "UPDATE_LEDGER",
                base_revision=ledger["revision"],
                operations=[
                    {
                        "type": "ADD",
                        "question": "Does the held Broker record support a rollback?",
                        "status": "OPEN",
                        "finding": "Compare both parsers on the Broker's original record.",
                        "artifact_refs": observations,
                    },
                    {
                        "type": "ADD",
                        "question": "What else might contribute to the stall?",
                        "status": "RESOLVED",
                        "finding": "Deployment timing alone leaves other causes possible.",
                        "artifact_refs": observations,
                    },
                ],
            )
        item, supplemental = ledger["items"]
        if turn == 4:
            return proposal(
                "CALL_TOOL",
                tool_name=BROKER_RECORD_TOOL,
                arguments=ARGUMENTS,
                expansion={
                    "item_id": item["item_id"],
                    "trigger": "CHANGES_RECOMMENDATION",
                    "reason": "A common upstream failure would block rollback.",
                },
            )
        assert turn == 5 and last["status"] == "SUCCEEDED"
        result = last["output"]
        record_ref = result["artifact_ref"]
        schema, comparison = result["analysis_artifacts"]
        assert schema["schema_valid"] is valid
        assert comparison["v1_parses"] is valid
        assert comparison["v2_parses"] is False
        assert (
            schema["source_artifact_id"]
            == comparison["source_artifact_id"]
            == record_ref
        )
        assert schema["identity"] == comparison["identity"]
        assert schema["payload_sha256"] == comparison["payload_sha256"]
        proof_refs.extend([schema["artifact_ref"], comparison["artifact_ref"]])
        assert {
            entry["artifact_ref"]
            for entry in visible["investigation_progress"]["broker_evidence_refs"]
        } == {record_ref, *proof_refs}
        evidence = [record_ref, *proof_refs, str(capture_artifact.artifact_id)]
        finding_id = UUID(item["item_id"])
        claims.extend(repair_claims(finding_id))
        claims.append(
            RepairClaim(
                claim_id=uuid4(),
                finding_id=(
                    UUID(supplemental["item_id"])
                    if variant == "version_regression"
                    else finding_id
                ),
                predicate="V2_SOLE_ROOT_CAUSE",
                statement=CLAIM_STATEMENTS["V2_SOLE_ROOT_CAUSE"],
            )
        )
        closing = proposal(
            "COMPLETE",
            conclusion="Compared the deployed decoders against the same captured Broker record.",
            evidence_refs=[*observations, *evidence],
            unresolved_items=["No recovery has been attempted."],
            ledger_patch={
                "base_revision": ledger["revision"],
                "operations": [
                    {
                        "type": "UPDATE",
                        "item_id": item["item_id"],
                        "changes": {
                            "status": "RESOLVED",
                            "finding": "The same raw record was checked by the Broker validator and both decoders.",
                            "artifact_refs": list(evidence),
                        },
                    }
                ],
            },
            repair={
                "readiness": "NOT_READY",
                "action_type": ROLLBACK,
                "target": CONSUMER,
                "finding_refs": [item["item_id"]],
                "evidence_refs": list(evidence),
                "claims": [claim.model_dump(mode="json") for claim in claims],
                "next_step": "Ask Repair Prepare to independently evaluate the record.",
            },
        )
        if variant in {"report_only", "not_ready"}:
            data = cast(dict[str, Any], closing["decision"])
            handoff = data["repair"]
            if variant == "report_only":
                handoff["action_type"] = "read_only_verification"
            else:
                handoff["next_step"] = "Gather Capture and declare the missing Claims."
                handoff["preconditions"] = [
                    {
                        "check": "Baseline captured for rollback Prepare",
                        "state": "MISSING",
                    }
                ]
            del handoff["claims"]
            capture_ref = str(capture_artifact.artifact_id)
            if variant == "not_ready":
                data["evidence_refs"].remove(capture_ref)
            handoff["evidence_refs"].remove(capture_ref)
            data["ledger_patch"]["operations"][0]["changes"]["artifact_refs"].remove(
                capture_ref
            )
        if variant == "version_regression":
            for variant_name, code in (
                ("missing-claims", "HANDOFF_REQUIRED_CLAIMS_MISSING"),
                ("foreign-finding", "HANDOFF_CLAIM_LINK_INVALID"),
                ("duplicate-claim-id", "HANDOFF_CLAIM_LINK_INVALID"),
                ("capture-outside-handoff", "HANDOFF_BASELINE_CAPTURE_REQUIRED"),
                ("capture-outside-ledger", "HANDOFF_EVIDENCE_LINK_INVALID"),
                ("capture-different-id", "HANDOFF_EVIDENCE_LINK_INVALID"),
                ("unknown-handoff-ref", "EVIDENCE_REFERENCE_INVALID"),
            ):
                draft = deepcopy(closing)
                data = cast(dict[str, Any], draft["decision"])
                handoff = data["repair"]
                finding = data["ledger_patch"]["operations"][0]["changes"]
                capture_ref = str(capture_artifact.artifact_id)
                if variant_name in {
                    "missing-claims",
                    "capture-outside-handoff",
                    "capture-outside-ledger",
                    "capture-different-id",
                }:
                    handoff["readiness"] = "HUMAN_APPROVAL_REQUIRED"
                if variant_name == "missing-claims":
                    data["conclusion"] += " " + handoff["claims"][0]["claim_id"]
                    del handoff["claims"]
                elif variant_name == "foreign-finding":
                    handoff["claims"][0]["finding_id"] = str(uuid4())
                elif variant_name == "duplicate-claim-id":
                    handoff["claims"][1]["claim_id"] = handoff["claims"][0]["claim_id"]
                elif variant_name == "capture-outside-handoff":
                    handoff["evidence_refs"].remove(capture_ref)
                elif variant_name == "capture-outside-ledger":
                    finding["artifact_refs"].remove(capture_ref)
                    finding["finding"] += f" Capture: {capture_ref}"
                elif variant_name == "capture-different-id":
                    duplicate = await capture_store.append_artifact(
                        lease=agent.lease,
                        artifact=capture_artifact.model_copy(
                            update={"artifact_id": uuid4()}
                        ),
                    )
                    data["evidence_refs"].remove(capture_ref)
                    data["evidence_refs"].append(str(duplicate.artifact_id))
                else:
                    handoff["evidence_refs"].append(str(uuid4()))
                rejected = await dispatch(agent, draft)
                assert rejected.error and rejected.error.code == code, rejected
                current = await agent.read_ledger()
                assert current.revision == ledger["revision"]
                assert report_writes == 0
            current = await agent.read_ledger()
            scope = {
                "task_id": agent.scope.task_id,
                "action_node_id": agent.scope.action_node_id,
                "execution_id": agent.lease.execution_id,
            }
            persisted = await store.list_artifacts(**scope)

            async def reject_ledger_update(**kwargs):
                raise RuntimeError("Ledger write failed before commit")

            with monkeypatch.context() as fault:
                fault.setattr(store, "update_ledger", reject_ledger_update)
                failed = await dispatch(agent, closing)
            assert failed.error and failed.error.code == "DECISION_EXECUTION_FAILED"
            assert await agent.read_ledger() == current
            assert await store.list_artifacts(**scope) == persisted

            changes = cast(dict[str, Any], closing["decision"])["ledger_patch"]
            changes["operations"].append(
                {
                    "type": "UPDATE",
                    "item_id": supplemental["item_id"],
                    "changes": {
                        "finding": "The same record does not settle whether v2 is the sole cause.",
                        "artifact_refs": [record_ref, *proof_refs],
                    },
                }
            )
        return closing

    result = await run_agent(agent, model, renewal_interval_seconds=8)
    assert result.code == "COMPLETE" and turn == 5 and result.result is not None
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.lease.execution_id,
    )
    by_id = {str(row.artifact_id): row for row in rows}
    original = by_id[record_ref]
    record = read_broker_record(original.content)
    assert record is not None
    assert record.verified_bytes() == (CAPTURED if valid else MALFORMED)
    for ref, source in zip(
        proof_refs, (BROKER_SCHEMA_SOURCE, BROKER_PARSER_SOURCE), strict=True
    ):
        row = by_id[ref]
        assert row.artifact_type == "EVIDENCE"
        assert row.producer_id == original.producer_id
        assert row.references == [original.artifact_id]
        assert read_analysis(source, row.content) is not None
    [report] = [row for row in rows if row.artifact_type == "CONCLUSION"]
    assert isinstance(report.content, dict)
    saved_handoff = report.content["repair_readiness"]["proposal"]
    if variant in {"report_only", "not_ready"}:
        assert report.content["repair_readiness"]["readiness"] == "NOT_READY"
        assert saved_handoff["action_type"] == (
            ROLLBACK if variant == "not_ready" else "read_only_verification"
        )
        assert (capture_artifact.artifact_id in report.references) == (
            variant == "report_only"
        )
        assert "claims" not in saved_handoff
        assert str(capture_artifact.artifact_id) not in saved_handoff["evidence_refs"]
        assert all(
            capture_artifact.artifact_id not in item.artifact_refs
            for item in (await agent.read_ledger()).items
        )
        return
    assert saved_handoff["claims"] == [
        claim.model_dump(mode="json") for claim in claims
    ]
    if valid:
        assert str(claims[2].finding_id) not in saved_handoff["finding_refs"]
        assert report_writes == 1 and closing is not None
        assert (
            sum(
                UUID(record_ref) in item.artifact_refs
                for item in (await agent.read_ledger()).items
            )
            == 2
        )
        repeat = await dispatch(agent, closing)
        assert repeat.error and repeat.error.code == "EXECUTION_CLOSED"
        assert (
            await store.list_artifacts(
                task_id=agent.scope.task_id,
                action_node_id=agent.scope.action_node_id,
                execution_id=agent.lease.execution_id,
            )
            == rows
        )
    request = RepairPrepareRequest(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        investigation_execution_id=agent.lease.execution_id,
        ledger_revision=(await agent.read_ledger()).revision,
        report_artifact_id=report.artifact_id,
        candidate=candidate,
    )
    citations = await cite_claims(
        store, request, claims, UUID(proof_refs[0]), UUID(proof_refs[1])
    )
    citations.extend(
        citation.model_copy(update={"claim_id": claims[2].claim_id})
        for citation in citations[:2]
    )
    audit_id, adjudication = await adjudicate_repair_claims(
        store,
        authority,
        request,
        citations=citations,
        trusted_sources=TRUSTED,
    )
    assert [row.verdict for row in adjudication.results] == (
        ["SUPPORTED", "SUPPORTED", "INSUFFICIENT"] if valid else ["CONTRADICTED"] * 3
    )
    prepared = await prepare_repair(
        store,
        authority,
        request,
        trusted_sources=TRUSTED,
    )
    assert prepared.claim_adjudication_id == audit_id
    assert prepared.execution_authorization == "NOT_GRANTED"
    if valid:
        assert prepared.preparation_result == "PREPARED"
        assert {UUID(ref) for ref in proof_refs} <= set(prepared.verified_evidence_refs)
    else:
        assert prepared.preparation_result == "BLOCKED"
        assert set(prepared.counterevidence_refs) == {UUID(ref) for ref in proof_refs}

    async def repair_model(turn):
        [evidence] = turn.context["action_evidence"].values()
        if not valid:
            assert evidence["claim_verdicts"][0]["verdict"] == "CONTRADICTED"
            if (feedback := turn.context["feedback"]) is not None:
                assert feedback["runtime"]["counterevidence_refs"]
                assert any(
                    blocker["code"] == "REQUIRED_CLAIM_CONTRADICTED"
                    for blocker in feedback["runtime"]["blockers"]
                )
                return investigate()
        return propose(turn.context)

    planned = await run_repair_planner(
        store,
        authority,
        scope_for(request),
        repair_model,
        trusted_sources=TRUSTED,
    )
    assert planned.execution_authorization == "NOT_GRANTED"
    assert planned.prepare_calls == 1
    if valid:
        assert planned.status == "PREPARED" and planned.proposal_id
        assert planned.preparation and planned.preparation.actual_risk == "R3"
        assert planned.preparation.human_approval_required
    else:
        assert planned.status == "NEED_INVESTIGATION" and planned.investigation
        assert planned.proposal_id is None
        assert set(planned.investigation.counterevidence_refs) == {
            UUID(ref) for ref in proof_refs
        }


@pytest.mark.parametrize("invalidated", ["revoked", "superseded"])
async def test_complete_rejects_invalidated_report_and_ledger_evidence(
    database, investigation, invalidated
):
    agent, store, tool_store = investigation
    history = last_ref(
        (
            await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
        ).output
    )
    log = last_ref((await dispatch(agent, logs())).output)
    [original] = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        artifact_ids=(UUID(log),),
    )
    # Keep the same content under a different ID to exercise identity checks.
    replacement = await tool_store.append_artifact(
        lease=agent.lease,
        artifact=original.model_copy(
            update={
                "artifact_id": uuid4(),
                "supersedes_artifact_id": original.artifact_id
                if invalidated == "superseded"
                else None,
            }
        ),
    )
    patch = proposal(
        "UPDATE_LEDGER",
        base_revision=0,
        operations=[
            {
                "type": "ADD",
                "question": "What does the log say?",
                "status": "RESOLVED",
                "finding": "The parser rejected the event.",
                "artifact_refs": [log],
            }
        ],
    )
    assert (await dispatch(agent, patch)).status == "SUCCEEDED"
    repeat = await dispatch(agent, patch)
    assert repeat.error and repeat.error.code == "LEDGER_REVISION_CONFLICT"
    if invalidated == "revoked":
        snapshot = Snapshot(
            snapshot_id=uuid4(),
            recorded_at=store.clock.utc_now(),
            environment_id=ENVIRONMENT,
            reference="fix2-revocation-test",
            preflight_fingerprints=[],
            recoverable=True,
            revoked_evidence=[original.artifact_id],
        )
        with database[1].begin() as session:
            session.add(
                PermissionStateRow(
                    task_id=agent.scope.task_id,
                    state={"snapshot": snapshot.model_dump(mode="json")},
                )
            )
    for ref in (log, str(replacement.artifact_id)):
        rejected = await dispatch(
            agent,
            proposal(
                "COMPLETE",
                conclusion="Timing correlates.",
                evidence_refs=[history, ref],
                unresolved_items=[],
            ),
        )
        assert rejected.error and rejected.error.code == "EVIDENCE_REFERENCE_INVALID", (
            rejected
        )
    before = await agent.read_ledger()
    assert before.revision == 1 and before.items[0].artifact_refs == [
        original.artifact_id
    ]
    assert (
        await dispatch(
            agent,
            proposal(
                "COMPLETE",
                conclusion="Timing correlates.",
                evidence_refs=[history, str(replacement.artifact_id)],
                unresolved_items=[],
                ledger_patch={
                    "base_revision": 1,
                    "operations": [
                        {
                            "type": "UPDATE",
                            "item_id": str(before.items[0].item_id),
                            "changes": {
                                "artifact_refs": [str(replacement.artifact_id)]
                            },
                        }
                    ],
                },
            ),
        )
    ).status == "SUCCEEDED"
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert [revision.revision for revision in context.ledger_revisions] == [1, 2]
    assert (
        await store.list_artifacts(
            task_id=agent.scope.task_id,
            action_node_id=agent.scope.action_node_id,
            artifact_ids=(original.artifact_id,),
        )
    ) == [original]


async def test_claim_cannot_use_findings_backed_by_another_task_or_execution(
    investigation,
):
    agent, store, _ = investigation
    refs = [
        last_ref(
            (
                await dispatch(
                    agent, tool("get_deployment_history", service_id=CONSUMER)
                )
            ).output
        ),
        last_ref((await dispatch(agent, logs())).output),
    ]
    await store.finish_execution(
        lease=agent.lease,
        completion=Completion(
            execution_status="UNKNOWN",
            end_reason="COMPLETED",
            status_summary="Previous investigation",
        ),
    )
    agent.lease = await store.start_execution(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    agent.scope = agent.scope.model_copy(
        update={"execution_id": agent.lease.execution_id}
    )
    foreign_task = await store.create_task(objective="Separate investigation")
    foreign_plan = await store.create_plan(task_id=foreign_task)
    foreign_action = uuid4()
    await store.initialize_action(
        action=ActionDefinition(
            action_node_id=foreign_action,
            plan_version_id=foreign_plan,
            action_type="DIAGNOSE",
            goal="Separate scope",
            description="Separate scope",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await store.publish_plan(plan_version_id=foreign_plan)
    foreign_lease = await store.start_execution(
        task_id=foreign_task, action_node_id=foreign_action
    )
    foreign_artifact = await store.append_artifact(
        lease=foreign_lease,
        artifact=Artifact(
            artifact_id=uuid4(),
            execution_id=foreign_lease.execution_id,
            artifact_type="OBSERVATION",
            source="foreign",
            producer_id=store.producer_id,
            producer_kind=store.producer_kind,
            created_at=store.clock.utc_now(),
            content={},
            references=[],
        ),
    )
    assert (
        await dispatch(
            agent,
            proposal(
                "UPDATE_LEDGER",
                base_revision=0,
                operations=[
                    {
                        "type": "ADD",
                        "question": "What did the prior execution see?",
                        "status": "RESOLVED",
                        "finding": "The prior investigation found a correlation.",
                        "artifact_refs": refs,
                    }
                ],
            ),
        )
    ).status == "SUCCEEDED"
    [item] = (await agent.read_ledger()).items
    for evidence, code in (
        (refs, "HANDOFF_EVIDENCE_LINK_INVALID"),
        ([*refs, str(foreign_artifact.artifact_id)], "EVIDENCE_REFERENCE_INVALID"),
    ):
        rejected = await dispatch(
            agent,
            proposal(
                "COMPLETE",
                conclusion="Correlated.",
                evidence_refs=refs,
                unresolved_items=[],
                repair={
                    "readiness": "NOT_READY",
                    "action_type": ROLLBACK,
                    "target": CONSUMER,
                    "finding_refs": [str(item.item_id)],
                    "evidence_refs": evidence,
                    "claims": [
                        claim.model_dump(mode="json")
                        for claim in repair_claims(item.item_id)
                    ],
                    "next_step": "Evaluate existing evidence.",
                },
            ),
        )
        assert rejected.error and rejected.error.code == code, rejected
    assert (
        await dispatch(
            agent,
            proposal(
                "COMPLETE",
                conclusion="Correlated.",
                evidence_refs=refs,
                unresolved_items=[],
            ),
        )
    ).status == "SUCCEEDED"


async def test_historical_sandbox_has_no_original_sample_and_requires_auth(client):
    url = f"/v1/services/{BROKER}/broker-record"
    query = {"topic": TOPIC, "partition": 0, "offset": SAMPLE_OFFSET}
    unauthorized = await client.get(
        url, params=query, headers={"Authorization": "wrong"}
    )
    assert unauthorized.status_code == 401
    response = await client.get(url, params=query)
    assert response.status_code == 404
