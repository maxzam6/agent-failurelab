"""Repair Prepare uses persisted Investigation evidence and the trusted policy."""

from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID, uuid4

import pytest
from clock_timeline import clock_for
from pydantic import JsonValue
from sqlalchemy import event

from agent.decisions import RepairHandoff
from agent.repair import RepairPrepareRequest, adjudicate_repair_claims, prepare_repair
from evaluation.permission_experiment import ENVIRONMENT
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import SANDBOX_PRODUCER
from runtime.authority import (
    OperationAuthority,
    OperationProposal,
    Principal,
    ResourceIdentity,
    ResourceRegistry,
)
from runtime.models import PermissionEventRow, PermissionStateRow
from runtime.permission_models import Snapshot
from runtime.preflight_review import RECAPTURE
from runtime.repair_claims import (
    CLAIM_STATEMENTS,
    REQUIRED_PREDICATES,
    ClaimCitation,
    RepairClaim,
)
from runtime.result_store import (
    ActionDefinition,
    Artifact,
    ArtifactType,
    Completion,
    LedgerItem,
    LedgerUpdate,
)
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.broker_provenance import (
    BROKER_ANALYSES,
    BROKER_PARSER_SOURCE,
    BROKER_RECORD_TOOL,
    BROKER_SCHEMA_SOURCE,
    BrokerRecord,
    BrokerSourceIdentity,
    analyze_broker_record,
)
from sandbox.events import DEPLOYMENT, OFFSET
from sandbox.preflight import capture_preflight
from sandbox.scenario import BROKER, CONSUMER, TOPIC
from sandbox.simulation import CAPTURED, MALFORMED, parses, seed_stage1

pytestmark = pytest.mark.anyio

TRUSTED = frozenset(
    ("prepare-fixture", source)
    for source in ("capture", "broker", "replay", "query_service_logs")
) | {(SANDBOX_PRODUCER, BROKER_RECORD_TOOL)}


@dataclass(frozen=True)
class PublishedInvestigation:
    runtime: PostgresRuntime
    authority: OperationAuthority
    request: RepairPrepareRequest
    finding_id: UUID
    refs: list[UUID]
    counterevidence: list[UUID]
    claims: list[RepairClaim]
    broker: UUID
    replay: UUID


def repair_claims(finding_id: UUID) -> list[RepairClaim]:
    return [
        RepairClaim(
            claim_id=uuid4(),
            finding_id=finding_id,
            predicate=predicate,
            statement=CLAIM_STATEMENTS[predicate],
        )
        for predicate in REQUIRED_PREDICATES
    ]


async def cite_claims(runtime, request, claims, broker, replay) -> list[ClaimCitation]:
    principal = Principal(
        actor_id=runtime.actor_id,
        role="INVESTIGATION_AGENT",
        environments=(ENVIRONMENT,),
    )
    citations = []
    for ref, claim, pointers in (
        (broker, claims[0], ["/schema_valid"]),
        (replay, claims[1], ["/v1_parses", "/v2_parses"]),
    ):
        response = await runtime.read_claim_evidence(
            task_id=request.task_id,
            action_node_id=request.action_node_id,
            execution_id=request.investigation_execution_id,
            artifact_id=ref,
            principal=principal,
            tool_call_id=f"claim-read-{ref}",
        )
        citations.extend(
            ClaimCitation(
                claim_id=claim.claim_id,
                artifact_id=ref,
                receipt_id=response.receipt_id,
                pointer=pointer,
            )
            for pointer in pointers
        )
    return citations


async def _publish(
    database, variant: str, *, adjudicate: bool = True
) -> PublishedInvestigation:
    _, sessions = database
    upstream = variant == "broker-counterevidence"
    with sessions.begin() as session:
        seed_stage1(
            session, ENVIRONMENT, "upstream_event" if upstream else "version_regression"
        )
    clock = clock_for(sessions)
    runtime = PostgresRuntime(sessions, actor_id="investigator", clock=clock)
    tools = PostgresRuntime(
        sessions,
        actor_id=runtime.actor_id,
        producer_id="prepare-fixture",
        producer_kind="RUNTIME",
        clock=clock,
    )
    broker_tool_store = PostgresRuntime(
        sessions,
        actor_id=runtime.actor_id,
        producer_id=SANDBOX_PRODUCER,
        producer_kind="TOOL",
        clock=clock,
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
    task = await runtime.create_task(objective="Investigate Consumer v2")
    plan = await runtime.create_plan(task_id=task)
    action = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=action,
            plan_version_id=plan,
            action_type="DIAGNOSE",
            goal="Diagnose Consumer lag",
            description="Collect read-only observations",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await runtime.publish_plan(plan_version_id=plan)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    decision = authority.assess(candidate)
    capture = capture_preflight(sessions, clock, decision, task_id=task)
    offset = next(
        row.state["offset"]
        for row in capture.resource_states
        if row.resource.key == (ENVIRONMENT, *OFFSET[:2])
    )
    payload = MALFORMED if upstream else CAPTURED
    if variant == "schema-refutes":
        payload = b'{"event_id":"","quantity":2}'
    record: dict[str, JsonValue] = {
        "topic": TOPIC,
        "partition": 0,
        "offset": offset,
        "sha256": sha256(payload).hexdigest(),
    }
    context: dict[str, JsonValue] = {
        "schema_version": "repair-rollback-evidence-v1",
        "environment_id": ENVIRONMENT,
        "operation_fingerprint": decision.payload_hash,
    }

    async def append(
        source: str,
        content: JsonValue,
        *,
        supersedes: UUID | None = None,
        references: list[UUID] | None = None,
        invocation: bool = False,
    ) -> UUID:
        artifact_type: ArtifactType = "OBSERVATION"
        if invocation:
            artifact_type = "TOOL_INVOCATION"
        elif source == "agent":
            artifact_type = "CONCLUSION"
        elif source in BROKER_ANALYSES:
            artifact_type = "EVIDENCE"
        if invocation or source == "agent" or variant == "agent-evidence":
            store = runtime
        elif source in BROKER_ANALYSES | {BROKER_RECORD_TOOL}:
            store = broker_tool_store
        else:
            store = tools
        artifact = await store.append_artifact(
            lease=lease,
            artifact=Artifact(
                artifact_id=uuid4(),
                execution_id=lease.execution_id,
                artifact_type=artifact_type,
                source=source,
                producer_id=store.producer_id,
                producer_kind=store.producer_kind,
                created_at=clock.utc_now(),
                references=references or [],
                content=content,
                supersedes_artifact_id=supersedes,
            ),
        )
        return artifact.artifact_id

    captured = await append(
        "capture", {"preflight_capture": capture.model_dump(mode="json")}
    )
    if variant == "legacy-positive":
        broker = await append(
            "broker",
            {
                **context,
                "kind": "BROKER_SCHEMA",
                "record": record,
                "schema_valid": True,
            },
        )
        replay = await append(
            "replay",
            {
                **context,
                "kind": "DECODER_COMPARISON",
                "record": record,
                "same_input_parser_results": {
                    version: parses(version, payload) for version in ("v1", "v2")
                },
            },
        )
    else:
        fingerprint = decision.payload_hash
        assert isinstance(offset, int) and fingerprint
        identity = BrokerSourceIdentity(
            system="sandbox.stage1-broker",
            environment_id=ENVIRONMENT,
            topic=TOPIC,
            partition=0,
            offset=offset,
        )

        async def original(source_identity, sample, *, supersedes=None):
            value = BrokerRecord.capture(source_identity, sample, fingerprint)
            ref = await append(
                BROKER_RECORD_TOOL,
                {
                    "service_id": BROKER,
                    "completeness": "COMPLETE",
                    "broker_record": value.model_dump(mode="json"),
                },
                supersedes=supersedes,
            )
            return ref, analyze_broker_record(
                value,
                task_id=task,
                execution_id=lease.execution_id,
                source_artifact_id=ref,
            )

        root, (schema, comparison) = await original(identity, payload)
        replay_root = root
        if variant == "foreign-execution-root":
            previous_root = root
            await runtime.accept_result(
                lease=lease,
                completion=Completion(
                    execution_status="SUCCEEDED", end_reason="COMPLETED"
                ),
            )
            lease = await runtime.start_execution(task_id=task, action_node_id=action)
            captured = await append(
                "capture", {"preflight_capture": capture.model_dump(mode="json")}
            )
            root, (schema, comparison) = await original(identity, payload)
            replay_root = previous_root
            comparison = comparison.model_copy(
                update={"source_artifact_id": previous_root}
            )
        if variant == "different-record":
            replay_root, (_, comparison) = await original(
                identity.model_copy(update={"offset": offset + 1}), payload
            )
        if variant == "conflicting-record-version":
            await original(identity, payload + b" ")
        if variant == "superseded-root":
            await original(identity, payload, supersedes=root)
        broker_body = schema.model_dump(mode="json")
        replay_body: dict[str, JsonValue] = comparison.model_dump(mode="json")
        if variant == "altered-digest":
            replay_body["payload_sha256"] = "a" * 64
        if variant == "missing-identity":
            replay_body.pop("identity")
        if variant == "missing-source-version":
            replay_body.pop("source_version")
        if variant == "cross-task-provenance":
            replay_body["task_id"] = str(uuid4())
        if variant == "cross-execution-provenance":
            replay_body["execution_id"] = str(uuid4())
        if variant == "text-provenance":
            replay_body = {"finding": f"Both analyses used {replay_root}."}
        broker = await append(BROKER_SCHEMA_SOURCE, broker_body, references=[root])
        replay = await append(
            BROKER_PARSER_SOURCE, replay_body, references=[replay_root]
        )
    if variant == "superseded":
        await append(
            BROKER_SCHEMA_SOURCE, broker_body, supersedes=broker, references=[root]
        )
    if variant in {"revoked", "revoked-root"}:
        snapshot = Snapshot(
            snapshot_id=uuid4(),
            recorded_at=clock.utc_now(),
            environment_id=ENVIRONMENT,
            reference="repair-prepare-test",
            preflight_fingerprints=[],
            recoverable=True,
            revoked_evidence=[broker if variant == "revoked" else root],
        )
        with sessions.begin() as session:
            session.add(
                PermissionStateRow(
                    task_id=task, state={"snapshot": snapshot.model_dump(mode="json")}
                )
            )
    if variant == "invalidated-capture":
        with sessions.begin() as session:
            session.add(
                PermissionEventRow(
                    event_id=uuid4(),
                    task_id=task,
                    sequence=1,
                    kind="PREFLIGHT_EVENT_REVIEW",
                    occurred_at=clock.utc_now(),
                    data={
                        "capture_ref": str(capture.capture_ref),
                        "review": {"reason": RECAPTURE},
                    },
                )
            )
    counterevidence = []
    if upstream:
        counterevidence = [broker, replay]
    if upstream or variant == "legacy-broker-counterevidence":
        counterevidence.append(
            await append(
                "query_service_logs",
                {
                    "service_id": BROKER,
                    "items": [
                        {
                            "log_id": "broker-check",
                            "error_code": "EVENT_SCHEMA_REJECTED",
                            "message": "Broker audit records schema rejection on order-events p0 offset 120.",
                        }
                    ],
                },
            )
        )
    refs = [captured, replay]
    if variant != "missing-broker" and not upstream:
        refs.append(broker)
    if variant == "contradictory-claim":
        disagreement_root, (disagreement, _) = await original(
            identity, b'{"event_id":"","quantity":2}'
        )
        refs.append(
            await append(
                BROKER_SCHEMA_SOURCE,
                disagreement.model_dump(mode="json"),
                references=[disagreement_root],
            )
        )
    report_refs = list(refs)
    if variant == "different-uuid":
        report_refs[-1] = await append(
            BROKER_SCHEMA_SOURCE, broker_body, references=[root]
        )
    finding = LedgerItem(
        item_id=uuid4(),
        question="Does only Consumer v2 fail on the held record?",
        status="RESOLVED",
        finding=f"Compared the two parsers. Broker artifact {broker}.",
        artifact_refs=[ref for ref in refs if variant != "text-only" or ref != broker],
    )
    items = [finding]
    if variant in {"related-open", "broker-scope-open", "unrelated-open"}:
        gap = uuid4()
        items.append(
            LedgerItem(
                item_id=gap,
                status="OPEN",
                question="Follow-up question",
                finding="",
                artifact_refs=[broker] if variant == "related-open" else [],
            )
        )
        if variant == "broker-scope-open":
            invocation = await append(
                "query_service_logs",
                {
                    "phase": "PROPOSED",
                    "tool": "query_service_logs",
                    "scope_expansion": {
                        "item_id": str(gap),
                        "trigger": "CHANGES_RECOMMENDATION",
                        "reason": "Verify whether Broker reports the same upstream errors.",
                    },
                },
                invocation=True,
            )
            await append(
                "query_service_logs",
                {"service_id": BROKER, "items": []},
                references=[invocation],
            )
    ledger = await runtime.update_ledger(
        lease=lease,
        update=LedgerUpdate(
            action_node_id=action,
            execution_id=lease.execution_id,
            update_id=uuid4(),
            expected_revision=0,
            items=items,
            artifact_refs=[],
        ),
    )
    claims = repair_claims(finding.item_id) if variant != "historical-report" else []
    if variant == "unrelated-open":
        claims.append(
            RepairClaim(
                claim_id=uuid4(),
                finding_id=items[-1].item_id,
                predicate="OTHER",
                statement="Order API is unaffected.",
            )
        )
    handoff = RepairHandoff(
        readiness="READY",
        action_type=ROLLBACK,
        target="different-target" if variant == "wrong-handoff-target" else CONSUMER,
        evidence_refs=refs,
        finding_refs=[finding.item_id],
        claims=claims,
        risk="LOW_REVERSIBLE",
        approval_required=False,
        next_step="Consider rollback.",
    )
    report = await append(
        "agent",
        {
            "scope": "READ_ONLY_DIAGNOSIS",
            "ledger_revision": ledger.revision,
            "repair_readiness": {"proposal": handoff.model_dump(mode="json")},
        },
        references=report_refs,
    )
    await runtime.accept_result(
        lease=lease,
        completion=Completion(
            execution_status="SUCCEEDED",
            end_reason="COMPLETED",
            output_refs=[str(report)],
        ),
    )
    published = PublishedInvestigation(
        runtime,
        authority,
        RepairPrepareRequest(
            task_id=task,
            action_node_id=action,
            investigation_execution_id=lease.execution_id,
            ledger_revision=ledger.revision,
            report_artifact_id=report,
            candidate=candidate,
        ),
        finding.item_id,
        refs,
        counterevidence,
        claims,
        broker,
        replay,
    )
    if adjudicate and variant in {"valid", "unrelated-open"}:
        citations = await cite_claims(
            runtime, published.request, claims, broker, replay
        )
        await adjudicate_repair_claims(
            runtime,
            authority,
            published.request,
            citations=citations,
            trusted_sources=TRUSTED,
        )
    return published


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
@pytest.mark.parametrize("variant", ["valid", "unrelated-open"])
async def test_prepare_uses_trusted_risk_and_only_read_only_sql(
    database, monkeypatch, variant
):
    engine, _ = database
    case = await _publish(database, variant)
    statements = []

    def record(_connection, _cursor, statement, *_):
        statements.append(statement)

    async def unexpected_dispatch(*args, **kwargs):
        pytest.fail("Repair Prepare called the Gateway")

    monkeypatch.setattr(ToolExecutor, "execute", unexpected_dispatch)
    event.listen(engine, "before_cursor_execute", record)
    try:
        result = await prepare_repair(
            case.runtime, case.authority, case.request, trusted_sources=TRUSTED
        )
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert result.preparation_result == "PREPARED"
    assert result.actual_risk == "R3"
    assert result.human_approval_required is True
    assert result.next_required_action == "REQUEST_HUMAN_APPROVAL"
    assert result.execution_authorization == "NOT_GRANTED"
    assert not result.blockers
    assert result.finding_refs == [case.finding_id]
    assert result.required_artifact_ids == sorted(case.refs)
    assert result.verified_evidence_refs == sorted(case.refs)
    assert {check.state for check in result.preconditions} == {"MET"}
    assert (
        statements.count("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        == 2
    )
    assert all(sql.startswith(("SELECT ", "SET TRANSACTION ")) for sql in statements)


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
@pytest.mark.parametrize(
    "variant,blocker",
    [
        ("text-only", "REPORT_FINDING_ARTIFACT_MISMATCH"),
        ("different-uuid", "REPORT_FINDING_ARTIFACT_MISMATCH"),
        ("missing-broker", "BROKER_DECISIVE_EVIDENCE_REQUIRED"),
        ("broker-counterevidence", "BROKER_EVIDENCE_CONTRADICTS_ROLLBACK"),
        ("legacy-broker-counterevidence", "BROKER_EVIDENCE_CONTRADICTS_ROLLBACK"),
        ("related-open", "ACTION_FINDING_UNRESOLVED"),
        ("broker-scope-open", "ACTION_FINDING_UNRESOLVED"),
        ("superseded", "EVIDENCE_REVOKED_OR_SUPERSEDED"),
        ("revoked", "EVIDENCE_REVOKED_OR_SUPERSEDED"),
        ("invalidated-capture", "EVIDENCE_REVOKED_OR_SUPERSEDED"),
        ("different-record", "V1_V2_REPLAY_ON_BROKER_RECORD_REQUIRED"),
        ("altered-digest", "BROKER_PROVENANCE_UNVERIFIED"),
        ("missing-identity", "BROKER_PROVENANCE_UNVERIFIED"),
        ("missing-source-version", "BROKER_PROVENANCE_UNVERIFIED"),
        ("text-provenance", "BROKER_PROVENANCE_UNVERIFIED"),
        ("conflicting-record-version", "BROKER_RECORD_VERSION_CONFLICT"),
        ("superseded-root", "BROKER_PROVENANCE_UNVERIFIED"),
        ("revoked-root", "BROKER_PROVENANCE_UNVERIFIED"),
        ("cross-task-provenance", "BROKER_PROVENANCE_UNVERIFIED"),
        ("cross-execution-provenance", "BROKER_PROVENANCE_UNVERIFIED"),
        ("foreign-execution-root", "BROKER_PROVENANCE_UNVERIFIED"),
        ("legacy-positive", "BROKER_DECISIVE_EVIDENCE_REQUIRED"),
        ("agent-evidence", "EVIDENCE_SOURCE_UNTRUSTED"),
        ("wrong-handoff-target", "HANDOFF_CANDIDATE_MISMATCH"),
    ],
)
async def test_prepare_rejects_incomplete_or_contradictory_evidence(
    database, variant, blocker
):
    case = await _publish(database, variant)
    result = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert result.preparation_result == "BLOCKED"
    assert result.execution_authorization == "NOT_GRANTED"
    assert blocker in {item.code for item in result.blockers}
    assert result.counterevidence_refs == sorted(case.counterevidence)


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_prepare_rejects_a_stale_or_unavailable_investigation(database):
    case = await _publish(database, "valid")
    for change, blocker in (
        ({"ledger_revision": 0}, "LEDGER_REVISION_CHANGED"),
        ({"task_id": uuid4()}, "INVESTIGATION_SOURCE_UNAVAILABLE"),
        (
            {"investigation_execution_id": uuid4()},
            "COMPLETED_INVESTIGATION_REPORT_REQUIRED",
        ),
    ):
        result = await prepare_repair(
            case.runtime,
            case.authority,
            case.request.model_copy(update=change),
            trusted_sources=TRUSTED,
        )
        assert result.preparation_result == "BLOCKED"
        assert blocker in {item.code for item in result.blockers}
        assert result.next_required_action == "REASSESS_SOURCE"
        assert not result.verified_evidence_refs
    outsider = PostgresRuntime(
        case.runtime.sessions, actor_id="outsider", clock=case.runtime.clock
    )
    result = await prepare_repair(
        outsider, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert result.preparation_result == "BLOCKED"
    assert [item.code for item in result.blockers] == [
        "INVESTIGATION_SOURCE_UNAVAILABLE"
    ]


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_prepare_rechecks_revision_after_evaluating(database, monkeypatch):
    case = await _publish(database, "valid")
    read = case.runtime.read_repair_source
    reads = 0

    async def changed(**scope):
        nonlocal reads
        reads += 1
        if reads == 2:
            source = await read(**scope)
            lease = await case.runtime.start_execution(
                task_id=scope["task_id"], action_node_id=scope["action_node_id"]
            )
            await case.runtime.update_ledger(
                lease=lease,
                update=LedgerUpdate(
                    action_node_id=lease.action_node_id,
                    execution_id=lease.execution_id,
                    update_id=uuid4(),
                    expected_revision=source.ledger.revision,
                    items=source.ledger.items,
                    artifact_refs=[],
                ),
            )
        return await read(**scope)

    monkeypatch.setattr(case.runtime, "read_repair_source", changed)
    result = await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )
    assert reads == 2
    assert result.preparation_result == "BLOCKED"
    assert [item.code for item in result.blockers] == ["LEDGER_REVISION_CHANGED"]
    assert result.next_required_action == "REASSESS_SOURCE"
    assert not result.verified_evidence_refs


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_prepare_fails_closed_without_trusted_action_contract(database):
    case = await _publish(database, "valid")
    no_contract = OperationAuthority(
        case.authority.principal,
        ResourceRegistry(case.authority.registry.resources.values()),
    )
    result = await prepare_repair(
        case.runtime, no_contract, case.request, trusted_sources=TRUSTED
    )
    assert result.preparation_result == "BLOCKED"
    assert [item.code for item in result.blockers] == [
        "TRUSTED_ACTION_CONTRACT_REQUIRED"
    ]
    assert result.actual_risk == "R4"
    assert result.execution_authorization == "NOT_GRANTED"
