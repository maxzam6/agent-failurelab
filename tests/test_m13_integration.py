import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from clock_timeline import TEST_UTC, clock_for
from psycopg.errors import StatementCompletionUnknown
from sqlalchemy import Engine
from sqlalchemy.exc import IntegrityError, InterfaceError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from agent import model as model_adapter
from agent.budget import ExecutionBudget, ExecutionLimits
from agent.context_cache import ExecutionContextCache
from agent.context_models import ContextScope
from agent.context_service import ContextService
from agent.decisions import DecisionEnvelope, DecisionResult
from agent.graph import run_agent
from agent.model_context import model_context
from agent.nodes.investigate import MODEL_OUTPUT_TRUNCATED
from agent.orchestrator import ArtifactIntegrityConflict, DecisionOrchestrator
from agent.skill_registry import SkillRegistry
from agent.trace import ExecutionTrace
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import SANDBOX_PRODUCER, SANDBOX_READ, sandbox_registry
from runtime.result_store import (
    ActionDefinition,
    ActionWriterConflict,
    Artifact,
    Completion,
    LedgerItem,
    LedgerUpdate,
    WorkerCleanupTimeout,
    WriterLease,
)
from runtime.service import PostgresRuntime
from sandbox.database import get_db
from sandbox.main import app
from sandbox.models import service_logs
from sandbox.scenario import BROKER, CONSUMER, DEMO_SERVICES, GROUP, PROJECTION
from sandbox.seed import seed_regression

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def client(
    database: tuple[Engine, sessionmaker[Session]],
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[httpx.AsyncClient]:
    with database[1].begin() as session:
        seed_regression(session)
        seed_regression(session)

    def sandbox_session() -> Iterator[Session]:
        with database[1]() as session:
            yield session

    monkeypatch.setenv("SANDBOX_READ_TOKEN", "test-token")
    monkeypatch.setitem(app.dependency_overrides, get_db, sandbox_session)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app),
        base_url="http://sandbox",
        headers={"Authorization": "Bearer test-token"},
    ) as http:
        yield http


@pytest.fixture
async def investigation(
    database: tuple[Engine, sessionmaker[Session]],
    client: httpx.AsyncClient,
    request: pytest.FixtureRequest,
) -> tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime]:
    clock = clock_for(database[1])
    store = PostgresRuntime(database[1], actor_id="investigator", clock=clock)
    tool_store = PostgresRuntime(
        database[1],
        actor_id="investigator",
        producer_id=SANDBOX_PRODUCER,
        clock=clock,
        producer_kind="TOOL",
    )
    task = await store.create_task(objective="Diagnose stalled consumption")
    plan = await store.create_plan(task_id=task)
    node = uuid4()
    await store.initialize_action(
        action=ActionDefinition(
            action_node_id=node,
            plan_version_id=plan,
            action_type="DIAGNOSE",
            goal="Explain regression",
            description="A test investigation",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await store.publish_plan(plan_version_id=plan)
    lease = await store.start_execution(task_id=task, action_node_id=node)
    scope = ContextScope(
        task_id=task,
        plan_version_id=plan,
        action_node_id=node,
        execution_id=lease.execution_id,
    )
    registry = sandbox_registry(
        client,
        execution_id=lease.execution_id,
        services=DEMO_SERVICES,
        groups=frozenset({GROUP}),
    )
    profile = getattr(request, "param", None)
    generic_report = profile == "evidence-report"
    orchestrator = DecisionOrchestrator(
        store=store,
        tool_stores={SANDBOX_PRODUCER: tool_store},
        context_service=ContextService(store),
        cache=ExecutionContextCache(),
        skills=SkillRegistry.local(),
        gateway=ToolExecutor(registry, permissions=frozenset({SANDBOX_READ})),
        scope=scope,
        lease=lease,
        agent_producer="investigator",
        budget=ExecutionBudget(ExecutionLimits()),
        service_id=PROJECTION if generic_report else CONSUMER,
        initial_skill=None if generic_report else profile,
        completion_policy="EVIDENCE_REPORT" if generic_report else "CORRELATION",
    )
    return orchestrator, store, tool_store


def proposal(kind: str, **fields: object) -> dict[str, object]:
    return {"decision": {"type": kind, **fields}}


def tool(name: str, **arguments: object) -> dict[str, object]:
    return proposal("CALL_TOOL", tool_name=name, arguments=arguments)


def logs() -> dict[str, object]:
    now = TEST_UTC
    return tool(
        "query_service_logs",
        service_id=CONSUMER,
        start=(now - timedelta(days=1)).isoformat(),
        end=now.isoformat(),
    )


def last_ref(result: object) -> str:
    assert isinstance(result, dict)
    return str(result["artifact_ref"])


@pytest.mark.parametrize("recover", [True, False])
async def test_truncated_report_retries_without_replaying_committed_steps(
    investigation, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, recover: bool
) -> None:
    agent, store, _ = investigation
    agent.trace = ExecutionTrace(
        tmp_path / "truncation.jsonl", agent.lease.execution_id
    )
    monkeypatch.setenv("OPENAI_MODEL", "deepseek-test")
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    refs = []
    calls = 0

    def response(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        body = json.loads(request.content)
        working = json.loads(body["messages"][1]["content"])
        finish_reason = "tool_calls"
        assert body["max_tokens"] == 2200
        [function] = body["tools"]
        assert "RepairClaim" in function["function"]["parameters"]["$defs"]
        assert (
            "Keep the report and each Finding concise" in body["messages"][0]["content"]
        )
        if calls == 1:
            choice = tool("get_deployment_history", service_id=CONSUMER)
        elif calls == 2:
            refs.append(last_ref(working["last_result"]["output"]))
            choice = logs()
        elif calls == 3:
            refs.append(last_ref(working["last_result"]["output"]))
            choice = proposal(
                "UPDATE_LEDGER",
                base_revision=0,
                operations=[
                    {
                        "type": "ADD",
                        "question": "Does deployment timing corroborate the parse errors?",
                        "status": "PARTIAL",
                        "finding": "Deployment and errors were observed.",
                        "artifact_refs": refs,
                    }
                ],
            )
        else:
            if calls >= 5 and (not recover or calls == 5):
                feedback = working["schema_feedback"]
                assert feedback["code"] == MODEL_OUTPUT_TRUNCATED
                assert feedback["finish_reason"] == "length"
                assert feedback["remaining_corrections"] == 7 - calls
                assert (
                    "Nothing from that response was applied"
                    in body["messages"][0]["content"]
                )
                assert (
                    "Do not repeat completed reads or patches"
                    in body["messages"][0]["content"]
                )
                assert working["ledger"]["revision"] == 1
                assert working["ledger"]["items"][0]["artifact_refs"] == refs
            if calls == 4 or not recover:
                finish_reason = "length"
                choice = None
            elif calls == 5:
                [item] = working["ledger"]["items"]
                choice = proposal(
                    "UPDATE_LEDGER",
                    base_revision=1,
                    operations=[
                        {
                            "type": "UPDATE",
                            "item_id": item["item_id"],
                            "changes": {
                                "status": "RESOLVED",
                                "finding": "The parse errors followed the deployment.",
                            },
                        }
                    ],
                )
            else:
                assert calls == 6 and working["ledger"]["revision"] == 2
                assert "schema_feedback" not in working
                choice = proposal(
                    "COMPLETE",
                    conclusion="The deployment and subsequent parse errors correlate.",
                    evidence_refs=refs,
                    unresolved_items=["Causality is unconfirmed."],
                )
        arguments = (
            '{"decision":{"type":"COMPLETE","ledger_patch":{"base_revision":1,"operations":['
            if choice is None
            else json.dumps(choice)
        )
        return httpx.Response(
            200,
            json={
                "id": f"proposal-{calls}",
                "model": "deepseek-test",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": finish_reason,
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": f"call-{calls}",
                                    "type": "function",
                                    "function": {
                                        "name": "DecisionEnvelope",
                                        "arguments": arguments,
                                    },
                                }
                            ],
                        },
                    }
                ],
            },
        )

    adapter = model_adapter.DeepSeekChatOpenAI
    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        monkeypatch.setattr(
            model_adapter,
            "DeepSeekChatOpenAI",
            lambda **kwargs: adapter(http_async_client=client, **kwargs),
        )
        result = await run_agent(
            agent,
            model_adapter.openai_decider("Read only.", repair_claims=True),
            renewal_interval_seconds=8,
        )
    assert result.code == ("COMPLETE" if recover else "SCHEMA_BUDGET_EXHAUSTED")
    assert calls == agent.budget.llm_turns == 6
    assert agent.budget.tool_calls == 2
    ledger = await agent.read_ledger()
    assert ledger.revision == (2 if recover else 1)
    assert len(ledger.items) == 1
    assert [str(ref) for ref in ledger.items[0].artifact_refs] == refs
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.lease.execution_id,
    )
    assert sum(row.artifact_type == "CONCLUSION" for row in artifacts) == int(recover)
    assert sum(row.artifact_type == "OBSERVATION" for row in artifacts) == 2
    rows = [
        json.loads(line)
        for line in agent.trace.path.read_text(encoding="utf-8").splitlines()
    ]
    rejected = [
        row["turn"]
        for row in rows
        if row["event"] == "decision_validation" and not row["accepted"]
    ]
    assert rejected == ([4] if recover else [4, 5, 6])
    assert not any(
        row["turn"] in rejected
        and row["event"]
        in {"gateway_execution", "ledger_patch_committed", "final_diagnosis"}
        for row in rows
    )


@pytest.mark.parametrize("trace_enabled", [False, True])
async def test_optional_trace_records_cache_visibility_and_omitted_ledger_refs(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    tmp_path: Path,
    trace_enabled: bool,
) -> None:
    agent, store, _ = investigation
    path = tmp_path / "execution.trace.jsonl"
    if trace_enabled:
        assert agent.scope.execution_id is not None
        agent.trace = ExecutionTrace(
            path, agent.scope.execution_id, scenario_label="mock-case"
        )
    turn = 0
    observation_ref = ""

    async def model(context: dict[str, object]) -> object:
        nonlocal turn, observation_ref
        turn += 1
        if turn == 1:
            return tool("get_service_health", service_id=CONSUMER)
        if turn == 2:
            last = context["last_result"]
            assert isinstance(last, dict)
            observation_ref = last_ref(last["output"])
            return tool("get_service_health", service_id=CONSUMER)
        if turn == 3:
            return proposal(
                "UPDATE_LEDGER",
                base_revision=0,
                operations=[
                    {
                        "type": "ADD",
                        "question": "What caused the incident?",
                        "status": "OPEN",
                        "finding": f"Health observation {observation_ref} needs explanation.",
                        "artifact_refs": [],
                    }
                ],
            )
        return proposal(
            "YIELD",
            reason="Need external evidence to distinguish causes.",
            unresolved_items=["Cause unknown"],
            evidence_refs=[observation_ref],
        )

    outcome = await run_agent(agent, model, renewal_interval_seconds=5)
    assert outcome.code == "YIELD"
    assert agent.budget.tool_calls == 1
    ledger = await store.read_ledger(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
    )
    assert ledger.revision == 1
    assert ledger.items[0].artifact_refs == []
    if not trace_enabled:
        assert not path.exists()
        return
    events = [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()
    ]
    assert events[0]["scenario_label"] == "mock-case"
    cache = [event for event in events if event["event"] == "tool_cache"]
    assert [event["status"] for event in cache] == ["MISS", "HIT"]
    assert (
        next(event for event in events if event["event"] == "gateway_execution")[
            "dispatch_status"
        ]
        == "DISPATCHED"
    )
    contexts = [event for event in events if event["event"] == "context_availability"]
    assert observation_ref in contexts[1]["visible_artifact_ids"]
    patch = next(
        event for event in events if event["event"] == "ledger_patch_validated"
    )
    assert patch["submitted_fields"][0]["artifact_refs"] == []
    assert patch["text_artifact_ids_without_refs"] == [
        {"item_id": str(ledger.items[0].item_id), "artifact_id": observation_ref}
    ]
    committed = next(
        event for event in events if event["event"] == "ledger_patch_committed"
    )
    assert committed["after_revision"] == 1
    assert committed["after_items"][0]["artifact_refs"] == []
    final = next(event for event in events if event["event"] == "final_diagnosis")
    assert final["decision"] == "YIELD"
    assert final["claims"][0]["artifact_refs"] == [observation_ref]


@pytest.mark.parametrize("investigation", ["consumer-regression"], indirect=True)
async def test_preloaded_skill_and_bundled_report(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    update_ledger = store.update_ledger
    append_artifact = store.append_artifact
    accept_result = store.accept_result
    update_ids = []
    conclusion_writes = 0
    completion_writes = 0

    async def lose_first_ack(*, update: LedgerUpdate, lease: WriterLease):
        update_ids.append(update.update_id)
        ledger = await update_ledger(update=update, lease=lease)
        if len(update_ids) == 1:
            raise ConnectionError("Ledger acknowledgement lost")
        return ledger

    monkeypatch.setattr(store, "update_ledger", lose_first_ack)

    async def lose_conclusion_ack(*, artifact: Artifact, lease: WriterLease):
        nonlocal conclusion_writes
        saved = await append_artifact(artifact=artifact, lease=lease)
        if artifact.artifact_type == "CONCLUSION":
            conclusion_writes += 1
            raise ConnectionError("Conclusion acknowledgement lost")
        return saved

    async def lose_completion_ack(*, completion: Completion, lease: WriterLease):
        nonlocal completion_writes
        await accept_result(completion=completion, lease=lease)
        completion_writes += 1
        raise ConnectionError("Execution completion acknowledgement lost")

    monkeypatch.setattr(store, "append_artifact", lose_conclusion_ack)
    monkeypatch.setattr(store, "accept_result", lose_completion_ack)
    turn = 0

    async def model(context: dict[str, object]) -> object:
        nonlocal turn
        skill = context["selected_skill"]
        assert isinstance(skill, dict) and skill["name"] == "consumer-regression"
        turn += 1
        progress = context["investigation_progress"]
        assert isinstance(progress, dict)
        if turn == 1:
            return tool("get_deployment_history", service_id=CONSUMER)
        if turn == 2:
            deployment = progress["current_deployment"]
            assert (
                isinstance(deployment, dict)
                and deployment["deployment_id"] == "consumer-v2"
            )
            return logs()
        if turn == 3:
            return tool("get_consumer_group_metrics", group_id=GROUP, partition=0)
        match, metrics = progress["match"], progress["consumer_metrics"]
        assert isinstance(match, dict) and isinstance(metrics, dict)
        refs = [*match["evidence_refs"], metrics["artifact_ref"]]
        return proposal(
            "COMPLETE",
            conclusion="Deployment timing correlates with the errors. Check the raw event and both parsers.",
            evidence_refs=refs,
            unresolved_items=[],
            ledger_patch={
                "base_revision": 0,
                "operations": [
                    {
                        "type": "ADD",
                        "question": "Did the parse errors follow the v2 deployment?",
                        "status": "RESOLVED",
                        "finding": "Matched errors followed the deployment.",
                        "artifact_refs": refs[:2],
                    },
                    {
                        "type": "ADD",
                        "question": "Can v1 and v2 parse the same failing event?",
                        "status": "OPEN",
                        "finding": "No parser comparison was performed.",
                        "artifact_refs": [],
                    },
                ],
            },
        )

    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == "COMPLETE" and turn == 4
    assert (agent.budget.tool_calls, agent.budget.context_needs) == (3, 0)
    assert len(update_ids) == 2 and update_ids[0] == update_ids[1]
    assert conclusion_writes == completion_writes == 1
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert context.ledger.revision == 1 and len(context.ledger_revisions) == 1
    [execution] = context.result_blocks
    assert execution.execution_status == "SUCCEEDED"
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [conclusion] = [
        artifact for artifact in artifacts if artifact.artifact_type == "CONCLUSION"
    ]
    assert isinstance(conclusion.content, dict)
    gap = context.ledger.items[1]
    assert conclusion.content["unresolved_ledger_item_refs"] == [str(gap.item_id)]
    assert conclusion.content["unresolved_items"] == [gap.question]
    assert conclusion.content["ledger_revision"] == 1
    assert execution.output_refs == [str(conclusion.artifact_id)]


@pytest.mark.parametrize("investigation", ["consumer-regression"], indirect=True)
async def test_preloaded_skill_can_follow_contradictory_evidence(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    database: tuple[Engine, sessionmaker[Session]],
) -> None:
    agent, store, _ = investigation
    previous_error = TEST_UTC - timedelta(minutes=30)
    log_id = str(uuid4())
    with database[1].begin() as session:
        session.execute(
            service_logs.insert().values(
                log_id=log_id,
                service_id=CONSUMER,
                deployment_id="consumer-v1",
                occurred_at=previous_error,
                level="ERROR",
                error_code="EVENT_PARSE_ERROR",
                message="Partition 0 offset 120: event format could not be parsed.",
            )
        )
    turn = 0

    async def model(context: dict[str, object]) -> object:
        nonlocal turn
        turn += 1
        skill = context["selected_skill"]
        assert isinstance(skill, dict) and skill["name"] == "consumer-regression"
        if turn == 1:
            return tool("get_deployment_history", service_id=CONSUMER)
        if turn == 2:
            return tool(
                "query_service_logs",
                service_id=CONSUMER,
                start=(previous_error - timedelta(minutes=1)).isoformat(),
                end=(previous_error + timedelta(minutes=1)).isoformat(),
            )
        previous = cast(dict[str, object], context["last_result"])
        if turn == 3:
            output = cast(dict[str, object], previous["output"])
            observation = cast(dict[str, object], output["observation"])
            rows = cast(list[dict[str, object]], observation["items"])
            assert rows[0]["deployment_id"] == "consumer-v1"
            progress = cast(dict[str, object], context["investigation_progress"])
            assert progress["evidence_floor"] == "NOT_YET_MET"
            return proposal(
                "UPDATE_LEDGER",
                base_revision=0,
                operations=[
                    {
                        "type": "ADD",
                        "question": "Could the same bad event predate the deployment?",
                        "status": "OPEN",
                        "finding": "The same error appears under v1; check upstream.",
                        "artifact_refs": [last_ref(output)],
                    }
                ],
            )
        if turn == 4:
            [gap] = (await agent.read_ledger()).items
            return proposal(
                "CALL_TOOL",
                tool_name="get_service_health",
                arguments={"service_id": BROKER},
                expansion={
                    "item_id": str(gap.item_id),
                    "trigger": "CONTRADICTORY_EVIDENCE",
                    "reason": "The v1 parse error weakens the v2-only hypothesis.",
                },
            )
        assert previous["status"] == "SUCCEEDED"
        return proposal(
            "YIELD",
            reason="The parser error predates v2 and the event sample is unavailable.",
            unresolved_items=["Compare the event sample across versions."],
        )

    try:
        outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    finally:
        with database[1].begin() as session:
            session.execute(
                service_logs.delete().where(service_logs.c.log_id == log_id)
            )
    assert outcome.code == "YIELD" and turn == 5 and agent.budget.tool_calls == 3
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert context.ledger.revision == 1
    assert context.result_blocks[0].execution_status == "UNKNOWN"


@pytest.mark.parametrize(
    "invalid, expected",
    [
        ("stale", "LEDGER_REVISION_CONFLICT"),
        ("write_race", "LEDGER_REVISION_CONFLICT"),
        ("patch_refs", "EVIDENCE_REFERENCE_INVALID"),
        ("report_ids", "LEDGER_ITEM_INVALID"),
    ],
)
async def test_bundled_report_validates_before_writing(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    invalid: str,
    expected: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    if invalid == "write_race":
        save = store.update_ledger

        async def advance_revision(*, update: LedgerUpdate, lease: WriterLease):
            other_item = LedgerItem(
                item_id=uuid4(),
                question="Another finding",
                status="OPEN",
                finding="Saved after the report was validated.",
                artifact_refs=[],
            )
            await save(
                update=update.model_copy(
                    update={
                        "update_id": uuid4(),
                        "items": [other_item],
                        "artifact_refs": [],
                    }
                ),
                lease=lease,
            )
            return await save(update=update, lease=lease)

        monkeypatch.setattr(store, "update_ledger", advance_revision)
    rejected = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="Timing is correlated.",
            evidence_refs=refs,
            unresolved_items=[],
            unresolved_item_ids=[str(uuid4())] if invalid == "report_ids" else [],
            ledger_patch={
                "base_revision": 1 if invalid == "stale" else 0,
                "operations": [
                    {
                        "type": "ADD",
                        "question": "Does timing correlate?",
                        "status": "RESOLVED",
                        "finding": "Matched the timeline.",
                        "artifact_refs": [str(uuid4())]
                        if invalid == "patch_refs"
                        else refs,
                    },
                ],
            },
        ),
    )
    assert rejected.error and rejected.error.code == expected
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    expected_revision = int(invalid == "write_race")
    assert context.ledger.revision == len(context.ledger_revisions) == expected_revision
    if invalid == "write_race":
        assert rejected.output == {"revision": 1}
        assert [item.question for item in context.ledger.items] == ["Another finding"]
    assert context.result_blocks[0].execution_status == "RUNNING"
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert all(artifact.artifact_type != "CONCLUSION" for artifact in artifacts)


@pytest.mark.parametrize(
    "failing_method, revision, conclusions",
    [("update_ledger", 0, 0), ("append_artifact", 1, 0), ("accept_result", 1, 1)],
)
async def test_bundled_write_failure_keeps_only_confirmed_records(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    failing_method: str,
    revision: int,
    conclusions: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    rejecting_write = AsyncMock(side_effect=IntegrityError(None, None, ValueError()))
    monkeypatch.setattr(store, failing_method, rejecting_write)
    model = AsyncMock(
        return_value=proposal(
            "COMPLETE",
            conclusion="Timing is correlated.",
            evidence_refs=refs,
            unresolved_items=[],
            ledger_patch={
                "base_revision": 0,
                "operations": [
                    {
                        "type": "ADD",
                        "question": "Does timing correlate?",
                        "status": "RESOLVED",
                        "finding": "Matched the timeline.",
                        "artifact_refs": refs,
                    },
                ],
            },
        )
    )
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == "DECISION_EXECUTION_FAILED"
    rejecting_write.assert_awaited_once()
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert context.ledger.revision == len(context.ledger_revisions) == revision
    [execution] = context.result_blocks
    assert execution.execution_status == "UNKNOWN" and execution.output_refs == []
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert sum(row.artifact_type == "CONCLUSION" for row in artifacts) == conclusions
    with pytest.raises(ActionWriterConflict):
        await store.renew_lease(lease=agent.lease)


@pytest.mark.parametrize("investigation", ["evidence-report"], indirect=True)
async def test_limited_projection_report_delivers_without_claiming_root_cause(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    malformed = await dispatch(agent, tool("get_service_health"))
    assert malformed.error and malformed.error.stage == "tool_read"
    assert malformed.error.write_state == "NOT_ATTEMPTED"
    assert malformed.error.next_action == "CORRECT"
    assert malformed.output == {
        "tool_name": "get_service_health",
        "attempts": 0,
        "details": {"fields": [{"field": "service_id", "rule": "missing"}]},
    }
    no_blocker = await dispatch(
        agent, proposal("YIELD", reason="Cause uncertain", unresolved_items=[])
    )
    assert no_blocker.error and no_blocker.error.code == "PAUSE_REQUIRES_BLOCKER"
    health = await dispatch(agent, tool("get_service_health", service_id=PROJECTION))
    metrics = await dispatch(agent, tool("get_consumer_group_metrics", group_id=GROUP))
    refs = [last_ref(health.output), last_ref(metrics.output)]
    report = {
        "conclusion": "The projection and consumer share a recorded offset. The cause is unconfirmed.",
        "evidence_refs": refs,
        "unresolved_items": [
            "Inspect the failed record before selecting a recovery action."
        ],
    }
    premature = await dispatch(agent, proposal("COMPLETE", **report))
    assert premature.error and premature.error.code == "REPORT_NOT_READY"
    ledger = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": "Does a consumer error explain the projection gap?",
                    "status": "OPEN",
                    "finding": "Check whether the consumer has relevant errors.",
                    "artifact_refs": refs,
                },
            ],
        ),
    )
    assert ledger.status == "SUCCEEDED"
    [gap] = (await agent.read_ledger()).items
    log_query = logs()["decision"]
    assert isinstance(log_query, dict)
    log_query["expansion"] = {
        "item_id": str(gap.item_id),
        "trigger": "CHANGES_RECOMMENDATION",
        "reason": "Check if the consumer logs can explain the recorded lag.",
    }
    log = await dispatch(agent, {"decision": log_query})
    refs.append(last_ref(log.output))
    avoid_yield = await dispatch(
        agent,
        proposal(
            "YIELD",
            reason="Need the raw message to verify root cause.",
            wait_for="EXTERNAL_EVIDENCE",
            unresolved_items=[],
        ),
    )
    assert avoid_yield.error and avoid_yield.error.code == "REPORT_READY_USE_COMPLETE"
    completed = await dispatch(
        agent, proposal("COMPLETE", **report, unresolved_item_ids=[str(gap.item_id)])
    )
    assert completed.status == "SUCCEEDED"
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [execution] = context.result_blocks
    assert execution.execution_status == "SUCCEEDED"
    [conclusion] = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        artifact_ids=(UUID(execution.output_refs[0]),),
    )
    assert isinstance(conclusion.content, dict)
    assert conclusion.content["evidence_assessment"] == "LIMITED_DIAGNOSIS"
    assert conclusion.content["causal_root_cause_verified"] is False
    unresolved = conclusion.content["unresolved_items"]
    assert isinstance(unresolved, list) and gap.question in unresolved


@pytest.mark.parametrize("first_tool", ["get_deployment_history", "get_service_health"])
async def test_model_directed_loop_on_postgres(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    first_tool: str,
) -> None:
    agent, store, _ = investigation
    kinds: list[str] = []
    refs: list[str] = []
    saw_deployment_history = False

    async def model(context: dict[str, object]) -> object:
        nonlocal saw_deployment_history
        assert "writer_token" not in json.dumps(context)
        ledger = cast(dict[str, object], context["ledger"])
        previous = context["last_result"]
        turn = len(kinds)
        if turn == 0:
            decision = proposal(
                "REQUEST_CONTEXT",
                cache_refs=[],
                runtime_needs=[{"need_type": "ACTION_STATUS", "purpose": "Scope"}],
            )
        elif turn == 1:
            decision = proposal(
                "SELECT_SKILL", skill_name="consumer-regression", purpose="Diagnose"
            )
        elif turn == 2:
            decision = tool(first_tool, service_id=CONSUMER)
        elif turn in (3, 5):
            assert isinstance(previous, dict) and previous["status"] == "SUCCEEDED"
            refs.append(last_ref(previous["output"]))
            if turn == 3:
                assert isinstance(previous["output"], dict)
                observed = previous["output"]["observation"]
                assert isinstance(observed, dict)
                saw_deployment_history = any(
                    isinstance(row, dict) and row.get("version") == "v2"
                    for row in observed.get("items", [])
                )
            decision = proposal(
                "UPDATE_LEDGER",
                base_revision=ledger["revision"],
                operations=[
                    {
                        "type": "ADD",
                        "question": f"Evidence {turn}?",
                        "status": "FOUND",
                        "finding": "Observation recorded",
                        "artifact_refs": [refs[-1]],
                    }
                ],
            )
        elif turn == 4:
            decision = (
                logs()
                if saw_deployment_history
                else tool("get_consumer_group_metrics", group_id=GROUP)
            )
        elif saw_deployment_history:
            decision = proposal(
                "COMPLETE",
                conclusion="v2 deployment precedes parser errors.",
                evidence_refs=refs,
                unresolved_items=["Recovery not attempted"],
            )
        else:
            decision = proposal(
                "YIELD",
                reason="Lag and health alone do not identify the cause",
                unresolved_items=["Correlate logs"],
            )
        validated = DecisionEnvelope.model_validate_json(json.dumps(decision)).decision
        kinds.append(validated.type)
        if turn >= 3:
            assert context["context_index"]
        return decision

    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    expected = "COMPLETE" if first_tool == "get_deployment_history" else "YIELD"
    assert outcome.code == expected, outcome
    assert kinds == [
        "REQUEST_CONTEXT",
        "SELECT_SKILL",
        "CALL_TOOL",
        "UPDATE_LEDGER",
        "CALL_TOOL",
        "UPDATE_LEDGER",
        expected,
    ]
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert context.ledger.revision == 2
    [execution] = context.result_blocks
    assert execution.execution_status == (
        "SUCCEEDED" if expected == "COMPLETE" else "UNKNOWN"
    )
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=execution.execution_id,
    )
    assert len([row for row in rows if row.producer_kind == "TOOL"]) == 2
    assert any(
        row.artifact_type == ("CONCLUSION" if expected == "COMPLETE" else "DECISION")
        for row in rows
    )
    assert not agent.cache.get_index()


async def test_sandbox_observations_and_scope(client: httpx.AsyncClient) -> None:
    health = await client.get(f"/v1/services/{PROJECTION}/health")
    assert health.json()["projection_offset"] == 120
    assert (await client.get("/v1/alerts")).json()["items"][0]["service_id"] == CONSUMER
    dependencies = await client.get(f"/v1/services/{PROJECTION}/dependencies")
    assert dependencies.json()["items"][0]["depends_on_service_id"] == CONSUMER
    metrics = (await client.get(f"/v1/consumer-groups/{GROUP}/metrics")).json()[
        "items"
    ][0]
    assert (
        metrics["lag"] == metrics["high_watermark"] - metrics["committed_offset"] == 330
    )
    path = f"/v1/services/{CONSUMER}/deployments"
    first = (await client.get(path, params={"limit": 1})).json()
    current = first["current_deployment_id"]
    cursor = first["next_cursor"]
    assert current == "consumer-v2" and first["items"][0]["version"] == "v1"
    second = (await client.get(path, params={"limit": 1, "cursor": cursor})).json()
    assert second["items"][0]["version"] == "v2" and second["next_cursor"] is None
    assert (
        await client.get("/v1/alerts", params={"cursor": cursor})
    ).status_code == 422
    assert (
        await client.get("/v1/alerts", headers={"Authorization": "wrong"})
    ).status_code == 401
    assert (await client.get("/v1/services/unknown/health")).status_code == 404
    assert (await client.post("/v1/operations", json={})).status_code == 404


async def dispatch(
    agent: DecisionOrchestrator, value: dict[str, object]
) -> DecisionResult:
    validated = DecisionEnvelope.model_validate_json(json.dumps(value))
    return await agent.dispatch(validated.decision)


async def test_rejects_stale_patches_forged_evidence_and_unknown_discovery(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    skill = await dispatch(
        agent, proposal("SELECT_SKILL", skill_name="unknown", purpose="Discover")
    )
    assert (
        skill.error
        and skill.error.code == "SKILL_NOT_FOUND"
        and skill.output == ["consumer-regression"]
    )
    unknown = await dispatch(agent, tool("pause-task"))
    assert unknown.error and unknown.error.code == "TOOL_NOT_REGISTERED"
    stale = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[{"type": "MARK_OBSOLETE", "item_id": str(uuid4())}],
        ),
    )
    assert (
        stale.error
        and stale.error.code == "LEDGER_REVISION_CONFLICT"
        and stale.output == {"revision": 0}
    )
    fabricated = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="claimed",
            evidence_refs=[str(uuid4())],
            unresolved_items=[],
        ),
    )
    assert fabricated.error and fabricated.error.code == "EVIDENCE_REFERENCE_INVALID"
    no_evidence = await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    assert no_evidence.status == "SUCCEEDED"
    rejected = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="claimed",
            evidence_refs=[last_ref(no_evidence.output)],
            unresolved_items=[],
        ),
    )
    assert rejected.error and rejected.error.code == "DIAGNOSIS_EVIDENCE_INSUFFICIENT"
    assert isinstance(no_evidence.output, dict)
    mixed = await dispatch(
        agent,
        proposal(
            "REQUEST_CONTEXT",
            cache_refs=[no_evidence.output["cache_ref"], str(uuid4())],
            runtime_needs=[
                {"need_type": "CURRENT_LEDGER", "purpose": "Read actual revision"}
            ],
        ),
    )
    assert (
        mixed.status == "PARTIAL"
        and isinstance(mixed.output, list)
        and len(mixed.output) == 3
    )
    assert (
        await store.read_ledger(
            task_id=agent.scope.task_id,
            plan_version_id=agent.scope.plan_version_id,
            action_node_id=agent.scope.action_node_id,
        )
    ).revision == 0


async def test_response_loss_reuses_ledger_update_and_confirms_conclusion(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    update_ledger = store.update_ledger
    updates: list[LedgerUpdate] = []

    async def lost_update(*, update: LedgerUpdate, lease: WriterLease):
        updates.append(update)
        saved = await update_ledger(update=update, lease=lease)
        if len(updates) == 1:
            raise InterfaceError(
                None,
                None,
                ConnectionError("Ledger response lost"),
                connection_invalidated=True,
            )
        return saved

    monkeypatch.setattr(store, "update_ledger", lost_update)
    patched = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": "Why?",
                    "status": "FOUND",
                    "finding": "Parser regression",
                    "artifact_refs": refs,
                }
            ],
        ),
    )
    assert (
        patched.status == "SUCCEEDED" and len(updates) == 2 and updates[0] == updates[1]
    )
    ledger = await agent.read_ledger()
    mark = {"type": "MARK_OBSOLETE", "item_id": str(ledger.items[0].item_id)}
    assert (
        await dispatch(
            agent, proposal("UPDATE_LEDGER", base_revision=1, operations=[mark])
        )
    ).status == "SUCCEEDED"
    obsolete = (await agent.read_ledger()).items[0]
    assert obsolete.status == "OBSOLETE" and obsolete.finding == ledger.items[0].finding
    no_change = await dispatch(
        agent, proposal("UPDATE_LEDGER", base_revision=2, operations=[mark])
    )
    assert no_change.error and no_change.error.code == "LEDGER_PATCH_NO_CHANGE"

    append = store.append_artifact
    accept = store.accept_result

    async def lost_append(*, artifact: Artifact, lease: WriterLease):
        await append(artifact=artifact, lease=lease)
        raise ConnectionError("response lost")

    async def lost_accept(*, completion: Completion, lease: WriterLease):
        await accept(completion=completion, lease=lease)
        raise ConnectionError("response lost")

    monkeypatch.setattr(store, "append_artifact", lost_append)
    monkeypatch.setattr(store, "accept_result", lost_accept)
    finished = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="Observed regression",
            evidence_refs=refs,
            unresolved_items=["Verify remediation"],
        ),
    )
    assert finished.status == "SUCCEEDED", finished
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [conclusion] = [row for row in rows if row.artifact_type == "CONCLUSION"]
    assert conclusion.content == {
        "diagnosis": "Observed regression",
        "unresolved_items": ["Verify remediation"],
        "scope": "READ_ONLY_DIAGNOSIS",
        "rollback_or_recovery_verified": False,
        "causal_root_cause_verified": False,
        "evidence_assessment": "CORRELATION_ONLY",
        "ledger_revision": 2,
        "unresolved_ledger_item_refs": [],
    }


@pytest.mark.parametrize(
    "limit, expected", [(1, "LLM_BUDGET_EXHAUSTED"), (9, "SCHEMA_BUDGET_EXHAUSTED")]
)
async def test_model_errors_stop_without_agent_yield(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    limit: int,
    expected: str,
) -> None:
    agent, store, _ = investigation
    agent.budget = ExecutionBudget(ExecutionLimits(llm_turns=limit))
    model = AsyncMock(return_value=proposal("PAUSE", writer_token="invalid"))
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == expected
    assert model.await_count == min(3, limit)
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [row] = context.result_blocks
    assert row.execution_status == "UNKNOWN" and row.end_reason == "COMPLETED"
    assert row.status_summary == expected


@pytest.mark.parametrize("yield_successfully", [True, False])
async def test_closing_retains_ledger_repair_and_evidence(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    yield_successfully: bool,
) -> None:
    agent, store, _ = investigation
    log = await dispatch(agent, logs())
    ref = last_ref(log.output)
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": "Is the reportable cause confirmed?",
                    "status": "OPEN",
                    "finding": "Pending log review.",
                    "artifact_refs": [],
                }
            ],
        ),
    )
    [item] = (await agent.read_ledger()).items
    item_id = str(item.item_id)
    patch = {
        "base_revision": 1,
        "operations": [
            {
                "type": "UPDATE",
                "item_id": item_id,
                "changes": {
                    "status": "PARTIAL",
                    "finding": "The logs show parser errors; the raw message is unavailable.",
                    "artifact_refs": [item_id, ref],
                },
            }
        ],
    }
    agent.budget = ExecutionBudget(ExecutionLimits(llm_turns=3))
    turn = 0

    async def model(context: dict[str, object]) -> object:
        nonlocal turn
        turn += 1
        if turn == 1:
            assert context["closing"] is None
            return proposal("UPDATE_LEDGER", **patch)
        repair = context["pending_ledger_repair"]
        assert isinstance(repair, dict) and repair["patch"] == patch
        assert repair["details"]["invalid_refs"] == [
            {
                "ref": item_id,
                "paths": ["operations[0].changes.artifact_refs[0]"],
                "reason": "LEDGER_ITEM_ID_NOT_ARTIFACT",
            }
        ]
        assert context["closing"] is not None
        if turn == 2 or not yield_successfully:
            return tool("get_service_health", service_id=CONSUMER)
        corrected_patch = repair["patch"]
        corrected_patch["operations"][0]["changes"]["artifact_refs"] = [ref]
        return proposal(
            "YIELD",
            reason="Cannot determine the cause without the raw event.",
            evidence_refs=[ref],
            unresolved_items=["Review the event sample."],
            ledger_patch=corrected_patch,
        )

    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == ("YIELD" if yield_successfully else "LLM_BUDGET_EXHAUSTED")
    assert turn == 3 and agent.budget.tool_calls == 0
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [execution] = context.result_blocks
    assert execution.execution_status == "UNKNOWN"
    [handoff_id] = execution.output_refs
    [handoff] = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        artifact_ids=(UUID(handoff_id),),
    )
    assert handoff.artifact_type == "DECISION" and list(
        map(str, handoff.references)
    ) == [ref]
    assert isinstance(handoff.content, dict)
    if yield_successfully:
        assert context.ledger.revision == 2
        assert "raw message is unavailable" in context.ledger.items[0].finding
    else:
        assert context.ledger.revision == 1
        assert handoff.content["uncommitted_ledger_repair"] is not None


async def test_lease_loss_stops_blocked_model_and_no_tool_is_dispatched(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    model_entered, model_cancelled = asyncio.Event(), asyncio.Event()

    async def lose_lease(*, lease: WriterLease) -> WriterLease:
        assert lease == agent.lease
        await model_entered.wait()
        raise ActionWriterConflict("internal details")

    async def model(_context: dict[str, object]) -> object:
        model_entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            model_cancelled.set()
        raise AssertionError

    monkeypatch.setattr(store, "renew_lease", lose_lease)
    async with asyncio.timeout(4):
        outcome = await run_agent(agent, model, renewal_interval_seconds=0.01)
    assert outcome.code == "LEASE_LOST"
    assert model_cancelled.is_set()
    assert agent.budget.tool_calls == 0


async def test_long_model_call_renews_actual_lease(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    original = store.renew_lease
    renewed = asyncio.Event()
    original_expiry = agent.lease.lease_expires_at

    async def signal_renewal(*, lease: WriterLease) -> WriterLease:
        fresh = await original(lease=lease)
        assert fresh.lease_generation == lease.lease_generation
        assert fresh.lease_expires_at > original_expiry
        renewed.set()
        return fresh

    async def wait_for_renewal(_context: dict[str, object]) -> object:
        await renewed.wait()
        return proposal(
            "YIELD", reason="Evidence remains incomplete", unresolved_items=[]
        )

    monkeypatch.setattr(store, "renew_lease", signal_renewal)
    async with asyncio.timeout(8):
        outcome = await run_agent(
            agent, wait_for_renewal, renewal_interval_seconds=0.02
        )
    assert outcome.code == "YIELD"


async def test_wall_budget_stops_without_overwriting_unconfirmed_worker(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    agent.budget = ExecutionBudget(ExecutionLimits(seconds=1))
    entered = asyncio.Event()

    async def unconfirmed(*, artifact: Artifact, lease: WriterLease) -> Artifact:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise WorkerCleanupTimeout("worker unconfirmed") from None
        raise AssertionError

    monkeypatch.setattr(store, "append_artifact", unconfirmed)
    model = AsyncMock(return_value=tool("get_service_health", service_id=CONSUMER))
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert entered.is_set() and outcome.code == "WORKER_STATE_UNCONFIRMED"
    assert agent.budget.tool_calls == 0
    [row] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert row.execution_status == "RUNNING"


async def test_history_request_can_read_previous_execution_of_same_action(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, tool_store = investigation
    first = await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    ref = last_ref(first.output)
    original_id = agent.lease.execution_id
    assert (
        await dispatch(
            agent, proposal("YIELD", reason="Continue later", unresolved_items=[])
        )
    ).status == "SUCCEEDED"
    lease = await store.start_execution(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    second = DecisionOrchestrator(
        store=store,
        tool_stores={SANDBOX_PRODUCER: tool_store},
        context_service=ContextService(store),
        cache=ExecutionContextCache(),
        skills=agent.skills,
        gateway=agent.gateway,
        scope=agent.scope.model_copy(update={"execution_id": lease.execution_id}),
        lease=lease,
        agent_producer="investigator",
        budget=ExecutionBudget(ExecutionLimits()),
        service_id=CONSUMER,
    )
    history = await dispatch(
        second,
        proposal(
            "REQUEST_CONTEXT",
            cache_refs=[],
            runtime_needs=[
                {"need_type": "EXECUTION_HISTORY", "purpose": "Review prior attempts"},
                {
                    "need_type": "ARTIFACTS",
                    "purpose": "Read earlier health observation",
                    "artifact_refs": [ref],
                },
            ],
        ),
    )
    assert history.status == "SUCCEEDED" and isinstance(history.output, list)
    executions, old_evidence = history.output
    assert isinstance(executions, dict) and isinstance(old_evidence, dict)
    assert executions["source_refs"] == [str(original_id), str(lease.execution_id)]
    assert old_evidence["source_refs"] == [ref]
    old_payload = old_evidence["content"]
    assert isinstance(old_payload, list) and isinstance(old_payload[0], dict)
    assert "producer_id" not in old_payload[0]


async def test_complete_lost_receipt_is_confirmed_before_next_heartbeat(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    closing = asyncio.Event()
    heartbeat_attempted = asyncio.Event()
    renew = agent.renew_lease
    accept = store.accept_result
    persisted = 0

    async def lost_receipt(*, completion: Completion, lease: WriterLease) -> None:
        nonlocal persisted
        closing.set()
        await accept(completion=completion, lease=lease)
        persisted += 1
        await heartbeat_attempted.wait()
        raise InterfaceError(
            None,
            None,
            ConnectionError("completion response lost"),
            connection_invalidated=True,
        )

    async def observe_renewal() -> bool:
        if closing.is_set():
            heartbeat_attempted.set()
        return await renew()

    monkeypatch.setattr(store, "accept_result", lost_receipt)
    monkeypatch.setattr(agent, "renew_lease", observe_renewal)
    model = AsyncMock(
        return_value=proposal(
            "COMPLETE",
            conclusion="Correlated deployment and parser errors.",
            evidence_refs=refs,
            unresolved_items=[],
        )
    )
    async with asyncio.timeout(8):
        outcome = await run_agent(agent, model, renewal_interval_seconds=0.01)
    assert outcome.code == "COMPLETE"
    assert persisted == 1 and heartbeat_attempted.is_set()
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    [conclusion] = [row for row in rows if row.artifact_type == "CONCLUSION"]
    [execution] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert execution.output_refs == [str(conclusion.artifact_id)]


async def test_second_cancellation_waits_for_active_work_and_clears_cache(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    assert agent.cache.get_index()
    writing, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def blocked_append(*, artifact: Artifact, lease: WriterLease) -> Artifact:
        writing.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
        raise AssertionError

    monkeypatch.setattr(store, "append_artifact", blocked_append)
    model = AsyncMock(return_value=tool("get_service_health", service_id=CONSUMER))
    task = asyncio.create_task(run_agent(agent, model, renewal_interval_seconds=10))
    try:
        async with asyncio.timeout(8):
            await writing.wait()
            task.cancel()
            await cleaning.wait()
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
    assert agent.budget.tool_calls == 1
    assert not agent.cache.get_index()


async def test_unconfirmed_renewal_cleanup_has_distinct_outcome(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    calling_model = asyncio.Event()

    async def unconfirmed_renewal(*, lease: WriterLease) -> WriterLease:
        await calling_model.wait()
        raise WorkerCleanupTimeout("renewal transaction still active")

    async def blocked_model(_context: dict[str, object]) -> object:
        calling_model.set()
        await asyncio.Event().wait()
        raise AssertionError

    monkeypatch.setattr(store, "renew_lease", unconfirmed_renewal)
    async with asyncio.timeout(8):
        outcome = await run_agent(agent, blocked_model, renewal_interval_seconds=0.01)
    assert outcome.code == "WORKER_STATE_UNCONFIRMED"


@pytest.mark.parametrize("kind", ["TOOL_INVOCATION", "OBSERVATION", "DECISION"])
async def test_artifact_commit_with_lost_response(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    agent, store, tool_store = investigation
    writer = tool_store if kind == "OBSERVATION" else store
    append = writer.append_artifact
    submitted: list[Artifact] = []

    async def lost_response(*, artifact: Artifact, lease: WriterLease) -> Artifact:
        persisted = await append(artifact=artifact, lease=lease)
        if artifact.artifact_type == kind:
            submitted.append(artifact)
            if kind == "OBSERVATION":
                raise TimeoutError("Artifact response timed out")
            if kind == "DECISION":
                raise OperationalError(None, None, StatementCompletionUnknown())
            raise ConnectionError("Artifact was committed but its response was lost")
        return persisted

    monkeypatch.setattr(writer, "append_artifact", lost_response)
    request = (
        proposal("YIELD", reason="Waiting for more evidence", unresolved_items=[])
        if kind == "DECISION"
        else tool("get_service_health", service_id=CONSUMER)
    )
    result = await dispatch(agent, request)
    assert result.status == "SUCCEEDED", result
    [sent] = submitted
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    [persisted] = [row for row in rows if row.artifact_type == kind]
    assert persisted.artifact_id == sent.artifact_id
    assert persisted.content == sent.content


async def test_missing_artifact_replays_once_with_same_id_and_valid_lease(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    append = store.append_artifact
    renew = store.renew_lease
    writes: list[Artifact] = []
    renewed: list[WriterLease] = []

    async def lose_first_write(*, artifact: Artifact, lease: WriterLease) -> Artifact:
        writes.append(artifact)
        if len(writes) == 1:
            raise TimeoutError("First write did not commit")
        assert renewed and lease == renewed[0]
        return await append(artifact=artifact, lease=lease)

    async def checked_renewal(*, lease: WriterLease) -> WriterLease:
        result = await renew(lease=lease)
        renewed.append(result)
        return result

    monkeypatch.setattr(store, "append_artifact", lose_first_write)
    monkeypatch.setattr(store, "renew_lease", checked_renewal)
    result = await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    assert result.status == "SUCCEEDED"
    assert len(renewed) == 1 and len(writes) == 2 and writes[0] == writes[1]
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        artifact_ids=(writes[0].artifact_id,),
    )
    assert len(rows) == 1


async def test_artifact_id_collision_rejects_different_content(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    first = await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    assert first.status == "SUCCEEDED"
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    [invocation] = [row for row in rows if row.artifact_type == "TOOL_INVOCATION"]
    monkeypatch.setattr("agent.orchestrator.uuid4", lambda: invocation.artifact_id)
    result = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    assert result.error and result.error.code == "ARTIFACT_INTEGRITY_CONFLICT"
    assert agent.budget.tool_calls == 1
    assert len(
        await store.list_artifacts(
            task_id=agent.scope.task_id,
            action_node_id=agent.scope.action_node_id,
        )
    ) == len(rows)


async def test_unavailable_artifact_readback_prevents_tool_dispatch(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    append = store.append_artifact
    find = store.list_artifacts
    writes: list[Artifact] = []

    async def unacknowledged(*, artifact: Artifact, lease: WriterLease) -> Artifact:
        writes.append(artifact)
        await append(artifact=artifact, lease=lease)
        raise TimeoutError("commit response lost")

    async def database_unavailable(**_kwargs: object) -> list[Artifact]:
        raise ConnectionError("database unavailable while checking")

    monkeypatch.setattr(store, "append_artifact", unacknowledged)
    monkeypatch.setattr(store, "list_artifacts", database_unavailable)
    model = AsyncMock(return_value=tool("get_service_health", service_id=CONSUMER))
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == "ARTIFACT_WRITE_UNCONFIRMED"
    assert model.await_count == 1 and agent.budget.tool_calls == 0
    [sent] = writes
    [row] = await find(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    assert row.artifact_id == sent.artifact_id


@pytest.mark.parametrize("source", ["model", "decision"])
async def test_ordinary_agent_failure_closes_unknown_and_releases_lease(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
    source: str,
) -> None:
    agent, store, _ = investigation
    if source == "model":
        model = AsyncMock(side_effect=RuntimeError("sensitive internal details"))
        expected = "AGENT_EXECUTION_FAILED"
    else:
        model = AsyncMock(return_value=tool("get_service_health", service_id=CONSUMER))
        monkeypatch.setattr(
            store,
            "append_artifact",
            AsyncMock(side_effect=RuntimeError("write rejected")),
        )
        expected = "DECISION_EXECUTION_FAILED"
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == expected
    [row] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert row.execution_status == "UNKNOWN" and row.end_reason == "COMPLETED"
    assert row.status_summary == expected
    with pytest.raises(ActionWriterConflict):
        await store.renew_lease(lease=agent.lease)
    next_lease = await store.start_execution(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
    )
    assert next_lease.execution_id != row.execution_id


@pytest.mark.parametrize(
    "error, code",
    [
        (ActionWriterConflict, "LEASE_LOST"),
        (WorkerCleanupTimeout, "WORKER_STATE_UNCONFIRMED"),
    ],
)
async def test_unsafe_shutdown_does_not_write_a_terminal_result(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
    error: type[Exception],
    code: str,
) -> None:
    agent, store, _ = investigation
    monkeypatch.setattr(store, "renew_lease", AsyncMock(side_effect=error("unsafe")))
    finish = AsyncMock(wraps=store.finish_execution)
    monkeypatch.setattr(store, "finish_execution", finish)
    model = AsyncMock(side_effect=RuntimeError("model failed"))
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == code
    finish.assert_not_awaited()
    [row] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert row.execution_status == "RUNNING"


async def test_deterministic_artifact_database_failure_is_not_retried(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation
    append = AsyncMock(
        side_effect=IntegrityError(None, None, ValueError("constraint failed"))
    )
    lookup = AsyncMock(wraps=store.list_artifacts)
    monkeypatch.setattr(store, "append_artifact", append)
    monkeypatch.setattr(store, "list_artifacts", lookup)
    result = await dispatch(agent, tool("get_service_health", service_id=CONSUMER))
    assert result.error and result.error.code == "DECISION_EXECUTION_FAILED"
    append.assert_awaited_once()
    lookup.assert_not_awaited()
    assert agent.budget.tool_calls == 0


async def test_graph_construction_failure_still_closes_unknown(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, store, _ = investigation

    def broken_graph(_loop: object) -> None:
        raise RuntimeError("graph failed")

    monkeypatch.setattr("agent.graph.build_graph", broken_graph)
    model = AsyncMock()
    outcome = await run_agent(agent, model, renewal_interval_seconds=10)
    assert outcome.code == "AGENT_EXECUTION_FAILED"
    model.assert_not_awaited()
    [row] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert row.execution_status == "UNKNOWN" and row.status_summary == outcome.code


async def test_artifact_conflict_preserves_json_value_types(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    created = await agent._append("DECISION", "agent", {"flag": True})
    with pytest.raises(ArtifactIntegrityConflict):
        await agent._append(
            "DECISION",
            "agent",
            {"flag": 1},
            artifact_id=created.artifact_id,
        )
    [persisted] = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        artifact_ids=(created.artifact_id,),
    )
    assert isinstance(persisted.content, dict) and persisted.content["flag"] is True


async def test_duplicate_question_updates_original_gap_and_keeps_history(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    question = "Do alert and upstream observations contradict the hypothesis?"
    created = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": question,
                    "status": "Gap: not inspected",
                    "finding": "Alerts and upstream state need checking.",
                    "artifact_refs": [],
                }
            ],
        ),
    )
    assert created.status == "SUCCEEDED"
    [gap] = (await agent.read_ledger()).items
    observed = await dispatch(agent, tool("list_active_alerts", service_id=CONSUMER))
    ref = last_ref(observed.output)
    duplicate = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[
                {
                    "type": "ADD",
                    "question": question.upper(),
                    "status": "PARTIAL",
                    "finding": "Alerts support lag; upstream format changes remain unverified.",
                    "artifact_refs": [ref],
                }
            ],
        ),
    )
    assert duplicate.error and duplicate.error.code == "LEDGER_QUESTION_EXISTS"
    assert str(gap.item_id) in duplicate.error.message
    assert (await agent.read_ledger()).revision == 1
    updated = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[
                {
                    "type": "UPDATE",
                    "item_id": str(gap.item_id),
                    "changes": {
                        "status": "PARTIAL",
                        "finding": "Alerts support lag; upstream format changes remain unverified.",
                        "artifact_refs": [ref],
                    },
                }
            ],
        ),
    )
    assert updated.status == "SUCCEEDED"
    ledger = await agent.read_ledger()
    [item] = ledger.items
    assert item.item_id == gap.item_id and item.status == "PARTIAL"
    assert "upstream format changes remain unverified" in item.finding
    context = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert len(context.ledger_revisions) == 2
    changes = context.ledger_revisions[-1].diff["changed"]
    assert isinstance(changes, list) and isinstance(changes[0], dict)
    before = changes[0]["before"]
    assert isinstance(before, dict) and before["status"] == gap.status


async def test_progress_and_evidence_backed_scope_expansion(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    empty = await agent.read_ledger()
    assert agent.investigation_progress(empty)["evidence_floor"] == "NOT_YET_MET"
    outside = tool("get_service_health", service_id=PROJECTION)
    denied = await dispatch(agent, outside)
    assert (
        denied.error and denied.error.code == "INVESTIGATION_SCOPE_EXPANSION_REQUIRED"
    )
    now = TEST_UTC
    wide_logs = await dispatch(
        agent,
        tool(
            "query_service_logs",
            service_id=CONSUMER,
            start=(now - timedelta(days=2)).isoformat(),
            end=now.isoformat(),
        ),
    )
    assert wide_logs.error and wide_logs.error.code == denied.error.code
    assert agent.budget.tool_calls == 0
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    assert agent.investigation_progress(empty)["evidence_floor"] == "NOT_YET_MET"
    log = await dispatch(agent, logs())
    progress = agent.investigation_progress(empty)
    assert progress["evidence_floor"] == "CORRELATION_READY"
    match = progress["match"]
    assert isinstance(match, dict)
    assert match["evidence_refs"] == [last_ref(history.output), last_ref(log.output)]
    assert match["deployment_to_error_seconds"] == 20
    assert match["matched_log_sample_errors_after_deploy_seconds"] == [20, 40, 60]
    assert progress["observations_by_tool"] == {
        "get_deployment_history": [last_ref(history.output)],
        "query_service_logs": [last_ref(log.output)],
    }
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": "Would independent projection failure change recovery order?",
                    "status": "OPEN",
                    "priority": "CORE",
                    "finding": "Assess independent impact before recommending recovery.",
                    "artifact_refs": [],
                }
            ],
        ),
    )
    ledger = await agent.read_ledger()
    [gap] = ledger.items
    assert agent.investigation_progress(ledger)["unresolved_item_ids"] == [
        str(gap.item_id)
    ]
    unsupported = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=ledger.revision,
            operations=[
                {
                    "type": "UPDATE",
                    "item_id": str(gap.item_id),
                    "changes": {"status": "PARTIAL"},
                },
            ],
        ),
    )
    assert unsupported.error and unsupported.error.code == "LEDGER_EVIDENCE_REQUIRED"
    expansion = {
        "item_id": str(gap.item_id),
        "trigger": "CHANGES_RECOMMENDATION",
        "reason": "Independent projection failure would require separate remediation.",
    }
    expanded = proposal(
        "CALL_TOOL",
        tool_name="get_service_health",
        arguments={"service_id": PROJECTION},
        expansion=expansion,
    )
    denied = await dispatch(agent, expanded)
    assert (
        denied.error and denied.error.code == "INVESTIGATION_SCOPE_EXPANSION_REQUIRED"
    )
    assert agent.budget.tool_calls == 2
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[
                {
                    "type": "UPDATE",
                    "item_id": str(gap.item_id),
                    "changes": {
                        "priority": "FOLLOW_UP",
                        "artifact_refs": [last_ref(log.output)],
                    },
                }
            ],
        ),
    )
    [gap] = (await agent.read_ledger()).items
    assert gap.priority == "FOLLOW_UP"
    result = await dispatch(agent, expanded)
    assert result.status == "SUCCEEDED" and agent.budget.tool_calls == 3
    forbidden = await dispatch(
        agent,
        proposal(
            "CALL_TOOL",
            tool_name="get_service_health",
            arguments={"service_id": "outside-gateway-scope"},
            expansion=expansion,
        ),
    )
    assert forbidden.error and forbidden.error.code == "TOOL_RESOURCE_DENIED"
    assert agent.budget.tool_calls == 3
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    invocations = [
        row
        for row in rows
        if row.artifact_type == "TOOL_INVOCATION" and row.source == "get_service_health"
    ]
    assert len(invocations) == 2
    for invocation in invocations:
        assert isinstance(invocation.content, dict)
        assert invocation.content["scope_expansion"] == expansion
    reused_scope = await dispatch(
        agent, tool("get_deployment_history", service_id=PROJECTION)
    )
    assert reused_scope.status == "SUCCEEDED" and agent.budget.tool_calls == 4
    still_wide = await dispatch(
        agent,
        tool(
            "query_service_logs",
            service_id=PROJECTION,
            start=(now - timedelta(days=2)).isoformat(),
            end=now.isoformat(),
        ),
    )
    assert still_wide.error and still_wide.error.code == denied.error.code
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=2,
            operations=[{"type": "MARK_OBSOLETE", "item_id": str(gap.item_id)}],
        ),
    )
    expired_scope = await dispatch(agent, outside)
    assert expired_scope.error and expired_scope.error.code == denied.error.code
    assert agent.budget.tool_calls == 4


def broker_log_arguments(*, empty_window: bool = False) -> dict[str, object]:
    start = TEST_UTC - timedelta(minutes=20)
    return {
        "service_id": BROKER,
        "start": start.isoformat(),
        "end": (start if empty_window else TEST_UTC).isoformat(),
        "level": "ERROR",
    }


async def test_broker_observation_reaches_model_and_ledger(
    investigation, database
) -> None:
    agent, store, _ = investigation
    with database[1].begin() as session:
        session.execute(
            service_logs.insert().values(
                log_id="broker-check",
                service_id=BROKER,
                occurred_at=TEST_UTC - timedelta(minutes=16),
                level="ERROR",
                error_code="EVENT_SCHEMA_REJECTED",
                message="Producer omitted order_id. Both v1 and v2 reject offset 120.",
            )
        )
    question = "Did an upstream schema error predate the v2 deployment?"
    refs: list[str] = []
    item_id = broker_ref = ""
    finding = ""
    turn = 0
    arguments = broker_log_arguments()

    async def model(context):
        nonlocal turn, item_id, broker_ref, finding
        turn += 1
        visible = json.loads(json.dumps(model_context(context)))
        last = visible["last_result"]
        ledger = visible["ledger"]
        if turn == 1:
            return tool("get_deployment_history", service_id=CONSUMER)
        if turn == 2:
            refs.append(last_ref(last["output"]))
            return logs()
        if turn == 3:
            refs.append(last_ref(last["output"]))
            scope = visible["investigation_progress"]["scope"]
            assert scope["broker_log_check"]["tool_name"] == "query_service_logs"
            return proposal(
                "UPDATE_LEDGER",
                base_revision=ledger["revision"],
                operations=[
                    {
                        "type": "ADD",
                        "question": question,
                        "status": "OPEN",
                        "priority": "CORE",
                        "finding": "Test an upstream alternative to a v2 regression.",
                        "artifact_refs": refs,
                    }
                ],
            )
        if turn == 4:
            [item] = ledger["items"]
            item_id = item["item_id"]
            assert visible["investigation_progress"]["scope"]["expansion_item_ids"] == [
                item_id
            ]
            return proposal(
                "CALL_TOOL", tool_name="query_service_logs", arguments=arguments
            )
        if turn == 5:
            assert last["error"]["code"] == "INVESTIGATION_SCOPE_EXPANSION_REQUIRED"
            assert last["output"]["eligible_item_ids"] == [item_id]
            assert "expansion.item_id" in last["output"]["correction"]
            assert agent.budget.tool_calls == 2
            return proposal(
                "CALL_TOOL",
                tool_name="query_service_logs",
                arguments=arguments,
                expansion={
                    "item_id": last["output"]["eligible_item_ids"][0],
                    "trigger": "CHANGES_RECOMMENDATION",
                    "reason": "An earlier upstream rejection would weaken a v2-only diagnosis.",
                },
            )
        if turn == 6:
            assert last["status"] == "SUCCEEDED"
            broker_ref = last_ref(last["output"])
            [row] = last["output"]["observation"]["items"]
            assert row["error_code"] == "EVENT_SCHEMA_REJECTED"
            assert "Both v1 and v2" in row["message"]
            assert any(
                broker_ref in entry["artifact_refs"]
                for entry in visible["context_index"]
            )
            broker = visible["investigation_progress"]["scope"]["broker_log_check"]
            assert broker["checks"] == [
                {"item_id": item_id, "artifact_refs": [broker_ref], "linked": False}
            ]
            assert broker["observations"][0]["rows"][0]["log_id"] == "broker-check"
            finding = (
                f"Broker audit {broker_ref} reports both decoders rejected offset 120."
            )
            changes = {"status": "RESOLVED", "finding": finding}
        elif turn == 7:
            assert last["error"]["code"] == "BROKER_EVIDENCE_LINK_REQUIRED"
            assert last["output"]["required_artifact_refs"] == [broker_ref]
            assert ledger["revision"] == 1
            changes = {
                "status": "RESOLVED",
                "finding": finding,
                "artifact_refs": [*refs, broker_ref],
            }
        elif turn == 8:
            assert ledger["revision"] == 2
            assert visible["investigation_progress"]["scope"]["broker_log_check"][
                "checks"
            ][0]["linked"]
            changes = {"finding": "Only v2 rejected the event."}
        elif turn == 9:
            assert last["error"]["code"] == "BROKER_EVIDENCE_LINK_REQUIRED"
            changes = {"artifact_refs": refs}
        else:
            assert turn in {10, 11}
            assert last["error"]["code"] == "BROKER_EVIDENCE_LINK_REQUIRED"
            assert ledger["revision"] == 2
            return proposal(
                "COMPLETE",
                conclusion="The Broker audit weakens a v2-only explanation.",
                evidence_refs=[*refs, broker_ref] if turn == 11 else refs,
                unresolved_items=["No independent replay of the original bytes."],
            )
        return proposal(
            "UPDATE_LEDGER",
            base_revision=ledger["revision"],
            operations=[{"type": "UPDATE", "item_id": item_id, "changes": changes}],
        )

    result = await run_agent(agent, model, renewal_interval_seconds=8)
    assert result.code == "COMPLETE" and turn == 11 and agent.budget.tool_calls == 3
    ledger = await agent.read_ledger()
    [item] = ledger.items
    assert item.finding == finding and str(item.artifact_refs[-1]) == broker_ref
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    by_id = {str(artifact.artifact_id): artifact for artifact in artifacts}
    observed = by_id[broker_ref]
    assert (
        observed.artifact_type == "OBSERVATION"
        and observed.producer_id == SANDBOX_PRODUCER
    )
    assert (
        isinstance(observed.content, dict) and observed.content["service_id"] == BROKER
    )
    [invocation_ref] = observed.references
    invocation = by_id[str(invocation_ref)]
    assert isinstance(invocation.content, dict)
    assert invocation.content["scope_expansion"]["item_id"] == item_id
    [report] = (
        artifact for artifact in artifacts if artifact.artifact_type == "CONCLUSION"
    )
    assert observed.artifact_id in report.references


@pytest.mark.parametrize("broker_result", ["empty", "unrelated", "failed"])
async def test_inconclusive_broker_check_keeps_gap_open(
    investigation, database, broker_result
) -> None:
    agent, _, _ = investigation
    if broker_result == "unrelated":
        with database[1].begin() as session:
            session.execute(
                service_logs.insert().values(
                    log_id="broker-other",
                    service_id=BROKER,
                    occurred_at=TEST_UTC - timedelta(minutes=16),
                    level="ERROR",
                    error_code="UNRELATED",
                    message="Unrelated Broker observation.",
                )
            )
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    consumer_logs = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(consumer_logs.output)]
    question = "Did an upstream schema error predate the v2 deployment?"
    recorded = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": question,
                    "status": "OPEN",
                    "finding": "Upstream schema evidence is pending.",
                    "artifact_refs": refs,
                }
            ],
        ),
    )
    assert recorded.status == "SUCCEEDED"
    [gap] = (await agent.read_ledger()).items
    broker = await dispatch(
        agent,
        proposal(
            "CALL_TOOL",
            tool_name="query_service_logs",
            arguments=broker_log_arguments(empty_window=broker_result == "failed"),
            expansion={
                "item_id": str(gap.item_id),
                "trigger": "CHANGES_RECOMMENDATION",
                "reason": "A pre-deployment schema rejection would change the diagnosis.",
            },
        ),
    )
    if broker_result == "failed":
        assert broker.error is not None
    else:
        assert broker.status == "SUCCEEDED"
        refs.append(last_ref(broker.output))
    rejected = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[
                {
                    "type": "UPDATE",
                    "item_id": str(gap.item_id),
                    "changes": {
                        "status": "RESOLVED",
                        "finding": "The Broker confirmed the cause.",
                        "artifact_refs": refs,
                    },
                }
            ],
        ),
    )
    assert rejected.error and rejected.error.code == "BROKER_EVIDENCE_MISSING"
    assert (await agent.read_ledger()).items == [gap]
    report = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="Consumer parse errors correlate with deployment. Upstream cause is unknown.",
            evidence_refs=refs,
            unresolved_items=[question],
            unresolved_item_ids=[str(gap.item_id)],
        ),
    )
    assert report.status == "SUCCEEDED"
    assert (await agent.read_ledger()).items == [gap]


async def test_log_reuse_requires_full_coverage_and_complete_page(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, _, _ = investigation
    now = TEST_UTC
    window = {
        "service_id": CONSUMER,
        "start": (now - timedelta(hours=1)).isoformat(),
        "end": now.isoformat(),
    }
    page = await dispatch(agent, tool("query_service_logs", **window, limit=1))
    assert page.status == "PARTIAL"
    complete = await dispatch(agent, tool("query_service_logs", **window))
    assert complete.status == "SUCCEEDED" and agent.budget.tool_calls == 2
    narrow = {
        **window,
        "start": (now - timedelta(minutes=25)).isoformat(),
        "level": "ERROR",
    }
    repeat = await dispatch(agent, tool("query_service_logs", **narrow))
    assert last_ref(repeat.output) == last_ref(complete.output)
    assert agent.budget.tool_calls == 2
    wider = {**window, "end": (now + timedelta(minutes=1)).isoformat()}
    new_window = await dispatch(agent, tool("query_service_logs", **wider))
    assert last_ref(new_window.output) != last_ref(complete.output)
    assert agent.budget.tool_calls == 3
    refreshed = await dispatch(
        agent,
        proposal(
            "CALL_TOOL",
            tool_name="query_service_logs",
            arguments=narrow,
            refresh_reason="Check for logs that arrived late.",
        ),
    )
    assert last_ref(refreshed.output) != last_ref(complete.output)
    assert agent.budget.tool_calls == 4


async def test_metrics_reuse_preserves_scope_and_timestamps(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    arguments = {"group_id": GROUP, "partition": 0}
    first = await dispatch(agent, tool("get_consumer_group_metrics", **arguments))
    repeat = await dispatch(
        agent, tool("get_consumer_group_metrics", **arguments, limit=20, cursor=None)
    )
    assert first.status == repeat.status == "SUCCEEDED"
    assert last_ref(first.output) == last_ref(repeat.output)
    assert isinstance(repeat.output, dict) and repeat.output["reused"] is True
    assert agent.budget.tool_calls == 1
    metrics = agent.investigation_progress(await agent.read_ledger())[
        "consumer_metrics"
    ]
    assert isinstance(metrics, dict) and metrics["artifact_ref"] == last_ref(
        first.output
    )
    snapshots = metrics["snapshots"]
    assert isinstance(snapshots, list) and len(snapshots) == 1
    snapshot = snapshots[0]
    assert isinstance(snapshot, dict)
    assert snapshot["offset_to_watermark_update_seconds"] == 700
    assert snapshot["lag"] == 330

    expanded = await dispatch(agent, tool("get_consumer_group_metrics", group_id=GROUP))
    assert expanded.status == "SUCCEEDED"
    assert last_ref(expanded.output) != last_ref(first.output)
    refreshed = await dispatch(
        agent,
        proposal(
            "CALL_TOOL",
            tool_name="get_consumer_group_metrics",
            arguments=arguments,
            refresh_reason="Check the offset after a reported consumer restart.",
        ),
    )
    assert refreshed.status == "SUCCEEDED"
    assert last_ref(refreshed.output) != last_ref(first.output)
    assert agent.budget.tool_calls == 3
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert sum(row.artifact_type == "TOOL_INVOCATION" for row in rows) == 3
    assert sum(row.artifact_type == "OBSERVATION" for row in rows) == 3


@pytest.mark.parametrize("gap_status", ["Gap: incomplete", "OPEN", "PARTIAL"])
async def test_completion_requires_gap_disclosure_without_erasing_alternatives(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
    gap_status: str,
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    question = "Could an upstream event format change explain the parsing failure?"
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": question,
                    "status": gap_status,
                    "finding": "Deployment and errors correlate; upstream cause is unverified.",
                    "artifact_refs": refs,
                }
            ],
        ),
    )
    [gap] = (await agent.read_ledger()).items
    rejected = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="The observed timing supports a deployment-regression hypothesis.",
            evidence_refs=refs,
            unresolved_items=["Rollback not performed"],
        ),
    )
    assert rejected.error and rejected.error.code == "LEDGER_GAPS_UNDISCLOSED"
    assert isinstance(rejected.output, dict) and rejected.output["revision"] == 1
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert not any(row.artifact_type == "CONCLUSION" for row in rows)
    [execution] = await store.list_result_blocks(
        task_id=agent.scope.task_id,
        plan_version_id=agent.scope.plan_version_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert execution.execution_status == "RUNNING"

    invalid = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="The observed timing supports a deployment-regression hypothesis.",
            evidence_refs=refs,
            unresolved_items=[],
            unresolved_item_ids=[str(uuid4())],
        ),
    )
    assert invalid.error and invalid.error.code == "LEDGER_ITEM_INVALID"
    accepted = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="The observed timing supports a deployment-regression hypothesis; upstream alternatives remain open.",
            evidence_refs=refs,
            unresolved_items=["Rollback not performed or verified"]
            if gap_status == "PARTIAL"
            else [question, "Rollback not performed or verified"],
            unresolved_item_ids=[str(gap.item_id)] if gap_status == "PARTIAL" else [],
        ),
    )
    assert accepted.status == "SUCCEEDED"
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [conclusion] = [row for row in rows if row.artifact_type == "CONCLUSION"]
    assert isinstance(conclusion.content, dict)
    assert conclusion.content["causal_root_cause_verified"] is False
    assert conclusion.content["rollback_or_recovery_verified"] is False
    assert conclusion.content["evidence_assessment"] == "CORRELATION_ONLY"
    disclosed = conclusion.content["unresolved_items"]
    assert isinstance(disclosed, list)
    assert sorted(str(item) for item in disclosed) == sorted(
        [question, "Rollback not performed or verified"]
    )
    assert conclusion.content["unresolved_ledger_item_refs"] == [str(gap.item_id)]
    assert conclusion.content["ledger_revision"] == 1
    assert (await agent.read_ledger()).items[0].status == gap_status


async def test_answered_gap_can_be_resolved_before_completion(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],
) -> None:
    agent, store, _ = investigation
    history = await dispatch(agent, tool("get_deployment_history", service_id=CONSUMER))
    log = await dispatch(agent, logs())
    refs = [last_ref(history.output), last_ref(log.output)]
    await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=0,
            operations=[
                {
                    "type": "ADD",
                    "question": "When did the parse errors start?",
                    "status": "OPEN",
                    "finding": "Need a time-correlated log query.",
                    "artifact_refs": [],
                }
            ],
        ),
    )
    [gap] = (await agent.read_ledger()).items
    result = await dispatch(
        agent,
        proposal(
            "UPDATE_LEDGER",
            base_revision=1,
            operations=[
                {
                    "type": "UPDATE",
                    "item_id": str(gap.item_id),
                    "changes": {
                        "status": "RESOLVED",
                        "finding": "Logs show parse errors after the v2 deployment.",
                        "artifact_refs": refs,
                    },
                }
            ],
        ),
    )
    assert result.status == "SUCCEEDED"
    completed = await dispatch(
        agent,
        proposal(
            "COMPLETE",
            conclusion="Logs correlate deployment timing and parse errors; causal proof remains open.",
            evidence_refs=refs,
            unresolved_items=[
                "Event format and parser source not independently checked"
            ],
        ),
    )
    assert completed.status == "SUCCEEDED"
    rows = await store.list_artifacts(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    [conclusion] = [row for row in rows if row.artifact_type == "CONCLUSION"]
    assert isinstance(conclusion.content, dict)
    assert conclusion.content["unresolved_ledger_item_refs"] == []
    assert (await agent.read_ledger()).items[0].item_id == gap.item_id
