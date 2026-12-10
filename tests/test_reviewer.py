import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from test_m13_integration import client, investigation, tool  # noqa: F401

from agent import reviewer
from agent.graph import run_agent
from agent.trace import ExecutionTrace
from evaluation.reviewer_metrics import reviewer_metrics
from sandbox.scenario import CONSUMER


def answer(verdict="APPROVE", refs=()):
    return json.dumps(
        {
            "verdict": verdict,
            "rationale": "Compare evidence before committing",
            "concerns": [
                {
                    "type": "evidence",
                    "description": "Check omitted observations",
                    "severity": "IMPORTANT" if verdict == "REVISE" else "NOTE",
                    "evidence_refs": list(refs),
                }
            ],
            "required_changes": ["Check the conflicting observation"]
            if verdict == "REVISE"
            else [],
            "suggestions": ["Consult current evidence"],
        }
    )


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (answer(), "APPROVE"),
        (answer(refs=("missing",)), "ESCALATE"),
        ("{}", "ESCALATE"),
        (TimeoutError(), "ESCALATE"),
        (RuntimeError(), "ESCALATE"),
    ],
)
async def test_validation_and_errors(monkeypatch, raw, expected):
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    invoke = (
        AsyncMock(side_effect=raw)
        if isinstance(raw, Exception)
        else AsyncMock(return_value=(raw, {}))
    )
    instance = reviewer.Reviewer(invoke=invoke)
    context = {"proposal": {}, "evidence": {}, "remaining": {"seconds": 3}}
    events = []
    outcome, _ = await instance.inspect(
        context, "closure", lambda name, **kw: events.append(name)
    )
    assert outcome == expected and events[-1] == "review_completed"
    instance.limit = 1
    assert (await instance.inspect(context, "closure", lambda *a, **kw: None))[
        0
    ] == "SKIP"
    assert invoke.await_count == 1


@pytest.mark.anyio
async def test_real_timeout(monkeypatch):
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    monkeypatch.setenv("REVIEWER_TIMEOUT", "0.01")

    async def slow(*args):
        await asyncio.sleep(2)

    instance = reviewer.Reviewer(invoke=slow)
    outcome, reason = await instance.inspect(
        {"remaining": {"seconds": 3}, "proposal": {}}, "closure", lambda *a, **kw: None
    )
    assert outcome == "ESCALATE" and reason["reason"] == "TimeoutError"


@pytest.mark.anyio
async def test_revision_handoff(investigation, tmp_path, monkeypatch):  # noqa: F811
    agent, store, _ = investigation
    monkeypatch.setenv("REVIEWER_ENABLED", "1")
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    invoke = AsyncMock(return_value=(answer("REVISE"), {"total_tokens": 5}))
    monkeypatch.setattr(reviewer, "request", invoke)
    dispatch = AsyncMock(wraps=agent.dispatch)
    monkeypatch.setattr(agent, "dispatch", dispatch)
    path = tmp_path / "test.jsonl"
    agent.trace = ExecutionTrace(path, agent.scope.execution_id)
    turns = []

    async def decide(context):
        turns.append(context)
        return {
            "decision": {
                "type": "YIELD",
                "reason": "Need external evidence",
                "unresolved_items": ["Unknown source"],
                "wait_for": "EXTERNAL_EVIDENCE",
            }
        }

    result = await run_agent(agent, decide, renewal_interval_seconds=8)
    assert result.code == "REVIEW_ESCALATED"
    dispatch.assert_not_awaited()
    assert len(turns) == 2 and turns[1]["schema_feedback"]["code"] == "REVIEW_REVISION"
    snapshot = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert snapshot.result_blocks[-1].output_refs
    events = [json.loads(s) for s in path.read_text(encoding="utf8").splitlines()]
    req = [e for e in events if e["event"] == "review_request"]
    assert len(req) == 2
    assert req[0]["context"]["other_nodes_and_edges"]["nodes"]
    assert req[0]["context"]["ledger"]["revision"] == snapshot.ledger.revision
    assert not any("tools" in e["context"] for e in req)
    assert any(e["event"] == "primary_revision" for e in events)
    assert events[-1]["status"] == "REVIEW_ESCALATED"


@pytest.mark.anyio
@pytest.mark.parametrize("evidence", ["omitted", "cited", "no_new_constraint"])
async def test_approve_checks_current_evidence_before_closure(
    investigation,  # noqa: F811
    tmp_path,
    monkeypatch,
    evidence,
):
    agent, store, _ = investigation
    monkeypatch.setenv("REVIEWER_ENABLED", "1")
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    path = tmp_path / "review.jsonl"
    agent.trace = ExecutionTrace(path, agent.scope.execution_id)
    dispatch = AsyncMock(wraps=agent.dispatch)
    monkeypatch.setattr(agent, "dispatch", dispatch)
    evidence_ref = None
    turns = 0
    review_calls = 0

    async def approve(context, *_args):
        nonlocal review_calls
        review_calls += 1
        assert evidence_ref in context["evidence"]
        raw = json.loads(answer())
        if review_calls == 1 and evidence != "no_new_constraint":
            raw["proposed_constraints"] = [
                {
                    "type": "MUST_CONSIDER_EVIDENCE",
                    "reason": "Address the deployment observation before yielding",
                    "evidence_refs": [evidence_ref],
                }
            ]
        return json.dumps(raw), {}

    monkeypatch.setattr(reviewer, "request", approve)

    async def decide(context):
        nonlocal turns, evidence_ref
        turns += 1
        if turns == 1:
            return tool("get_deployment_history", service_id=CONSUMER)
        decision: dict[str, object] = {
            "type": "YIELD",
            "reason": "Need external evidence",
            "unresolved_items": ["Unknown source"],
            "wait_for": "EXTERNAL_EVIDENCE",
        }
        if turns == 2:
            assert context["last_result"]["status"] == "SUCCEEDED"
            evidence_ref = context["last_result"]["output"]["artifact_ref"]
            if evidence == "cited":
                decision["evidence_refs"] = [evidence_ref]
        else:
            assert evidence == "omitted" and turns == 3
            assert dispatch.await_count == 1 and not agent.finalized
            assert context["last_result"]["error"]["code"] == "REVIEW_CONSTRAINT"
            feedback = context["schema_feedback"]
            assert feedback["code"] == "REVIEW_CONSTRAINT"
            [constraint] = feedback["constraints"]
            assert feedback["blocked"] == [constraint["id"]]
            assert constraint["status"] == "ACTIVE"
            assert constraint["evidence_refs"] == [evidence_ref]
            decision["evidence_responses"] = [
                {
                    "evidence_id": evidence_ref,
                    "disposition": "USED",
                    "reason": "Deployment history narrows the next investigation.",
                }
            ]
        return {"decision": decision}

    result = await run_agent(agent, decide, renewal_interval_seconds=8)
    assert result.code == "YIELD"
    assert review_calls == (2 if evidence == "omitted" else 1)
    assert [call.args[0].type for call in dispatch.await_args_list] == [
        "CALL_TOOL",
        "YIELD",
    ]
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert any(str(item.artifact_id) == evidence_ref for item in artifacts)
    assert (
        sum(
            item.artifact_type == "DECISION" and item.source == "agent"
            for item in artifacts
        )
        == 1
    )
    events = [json.loads(line) for line in path.read_text(encoding="utf8").splitlines()]
    if evidence == "omitted":
        approval = next(e for e in events if e["event"] == "review_decision")
        blocked = next(e for e in events if e["event"] == "review_constraint_blocked")
        assert approval["verdict"] == "APPROVE"
        assert approval["sequence"] < blocked["sequence"]
        assert any(
            item.source == "review_control"
            and isinstance(item.content, dict)
            and item.content["constraints"]
            and item.content["constraints"][0]["id"]
            == blocked["feedback"]["blocked"][0]
            for item in artifacts
        )


@pytest.mark.anyio
async def test_approve_cannot_repeat_tool_under_new_constraint(
    investigation,  # noqa: F811
    monkeypatch,
):
    agent, _, _ = investigation
    monkeypatch.setenv("REVIEWER_ENABLED", "1")
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    call_tool = AsyncMock(wraps=agent._call_tool)
    execute = AsyncMock(wraps=agent.gateway.execute)
    monkeypatch.setattr(agent, "_call_tool", call_tool)
    monkeypatch.setattr(agent.gateway, "execute", execute)
    turns = 0

    async def approve(context, *_args):
        raw = json.loads(answer())
        if context["proposal"]["type"] == "CALL_TOOL":
            raw["proposed_constraints"] = [
                {
                    "type": "NO_REPEAT_WITHOUT_NEW_EVIDENCE",
                    "reason": "The deployment history was already read",
                    "evidence_refs": [],
                }
            ]
        return json.dumps(raw), {}

    monkeypatch.setattr(reviewer, "request", approve)

    async def decide(context):
        nonlocal turns
        turns += 1
        if turns <= 2:
            return tool("get_deployment_history", service_id=CONSUMER)
        assert turns == 3
        call_tool.assert_awaited_once()
        execute.assert_awaited_once()
        feedback = context["schema_feedback"]
        assert feedback["code"] == "REVIEW_CONSTRAINT"
        [constraint] = feedback["constraints"]
        assert constraint["type"] == "NO_REPEAT_WITHOUT_NEW_EVIDENCE"
        assert feedback["blocked"] == [constraint["id"]]
        return {
            "decision": {
                "type": "YIELD",
                "reason": "Need external evidence",
                "unresolved_items": ["Unknown source"],
            }
        }

    result = await run_agent(agent, decide, renewal_interval_seconds=8)
    assert result.code == "YIELD"
    call_tool.assert_awaited_once()
    execute.assert_awaited_once()


def test_unknown_metrics():
    result = reviewer_metrics([], [], [])
    assert (
        result["revision_acceptance"]["rate"] is None
        and result["latency_change_ms"] is None
    )


@pytest.mark.anyio
async def test_reviewer_wire_request_has_no_tools(monkeypatch):
    import httpx

    monkeypatch.setenv("OPENAI_API_KEY", "mock-credential")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://mock.invalid")
    original = reviewer.DeepSeekChatOpenAI

    def server(req):
        body = json.loads(req.content)
        assert "tools" not in body and "tool_choice" not in body
        assert body["model"] == "independent" and body["max_tokens"] == 300
        return httpx.Response(
            200,
            json={
                "id": "mock",
                "model": "independent",
                "object": "chat.completion",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": answer()},
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as http:
        monkeypatch.setattr(
            reviewer,
            "DeepSeekChatOpenAI",
            lambda **kw: original(http_async_client=http, **kw),
        )
        raw, _ = await reviewer.request({}, "independent", 2, 300)
    assert json.loads(raw)["verdict"] == "APPROVE"


@pytest.mark.anyio
async def test_default_graph_isolated_from_review(investigation, tmp_path, monkeypatch):  # noqa: F811
    from agent import active_review

    agent, store, _ = investigation
    monkeypatch.delenv("REVIEWER_ENABLED", raising=False)
    monkeypatch.delenv("REVIEWER_MODEL", raising=False)

    def unexpected(*args, **kwargs):
        pytest.fail("Default graph entered the optional reviewer")

    monkeypatch.setattr(reviewer.Reviewer, "__init__", unexpected)
    monkeypatch.setattr(reviewer.ReviewConstraints, "__init__", unexpected)
    monkeypatch.setattr(active_review, "review_context", unexpected)
    monkeypatch.setattr(reviewer, "request", unexpected)
    path = tmp_path / "primary.jsonl"
    agent.trace = ExecutionTrace(path, agent.scope.execution_id)
    turns = 0

    async def decide(context):
        nonlocal turns
        turns += 1
        assert "reviewer_feedback" not in context
        decision = {
            "type": "YIELD",
            "reason": "Waiting for external evidence",
            "unresolved_items": ["Unknown source"],
            "wait_for": "EXTERNAL_EVIDENCE",
        }
        if turns == 1:
            decision["evidence_responses"] = []
        else:
            assert turns == 2
            assert context["schema_feedback"]["code"] == "REQUEST_INVALID"
        return {"decision": decision}

    result = await run_agent(agent, decide, renewal_interval_seconds=8)
    assert result.code == "YIELD"
    assert agent.budget.llm_turns == 2 and agent.budget.tool_calls == 0
    events = [
        json.loads(s)["event"] for s in path.read_text(encoding="utf8").splitlines()
    ]
    assert not any(name.startswith("review") for name in events)
    artifacts = await store.list_artifacts(
        task_id=agent.scope.task_id,
        action_node_id=agent.scope.action_node_id,
        execution_id=agent.scope.execution_id,
    )
    assert artifacts and all(item.source != "review_control" for item in artifacts)


@pytest.mark.anyio
async def test_shadow_cli_isolated_replay(tmp_path, monkeypatch):
    import sys

    from evaluation import reviewer_shadow

    source = tmp_path / "primary.jsonl"
    out = tmp_path / "shadow.jsonl"
    events = [
        {
            "event": "context_availability",
            "context_index_candidates": [],
            "model_context_projection": {
                "ledger": {"items": []},
                "investigation_progress": {},
                "budget": {"seconds": 20},
            },
        },
        {
            "event": "decision_validation",
            "accepted": True,
            "decision": {"type": "YIELD"},
        },
        {
            "event": "artifact_persisted",
            "artifact_id": "later",
            "artifact_type": "DECISION",
            "source": "agent",
        },
    ]
    original = "\n".join(
        json.dumps(dict(event, sequence=i, turn=1)) for i, event in enumerate(events, 1)
    )
    source.write_text(original, encoding="utf8")
    monkeypatch.delenv("REVIEWER_ENABLED", raising=False)
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    monkeypatch.setattr(sys, "argv", ["shadow", str(source), "2", str(out)])
    invoke = AsyncMock(return_value=(answer(), {"total_tokens": 5}))
    monkeypatch.setattr(reviewer, "request", invoke)
    await reviewer_shadow.main()
    invoke.assert_awaited_once()
    assert invoke.await_args is not None
    assert "later" not in invoke.await_args.args[0]["evidence"]
    assert source.read_text(encoding="utf8") == original
    rows = [json.loads(line) for line in out.read_text(encoding="utf8").splitlines()]
    assert all(row["source_sequence"] == 2 for row in rows)
    assert rows[-1]["outcome"] == "APPROVE"


@pytest.mark.anyio
async def test_invalid_active_config_stops_before_primary(investigation, monkeypatch):  # noqa: F811
    agent, store, _ = investigation
    monkeypatch.setenv("REVIEWER_ENABLED", "1")
    monkeypatch.setenv("REVIEWER_MODEL", "mock")
    monkeypatch.setenv("REVIEWER_TIMEOUT", "invalid")
    decide = AsyncMock()
    result = await run_agent(agent, decide, renewal_interval_seconds=8)
    decide.assert_not_awaited()
    assert result.code == "AGENT_EXECUTION_FAILED" and agent.finalized
    snapshot = await store.read_context(
        task_id=agent.scope.task_id, action_node_id=agent.scope.action_node_id
    )
    assert snapshot.result_blocks[-1].execution_status == "UNKNOWN"
