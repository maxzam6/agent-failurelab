"""Exercise the actual graph, provider adapter and writer through the offline importer."""

from pathlib import Path

import httpx
import pytest
from test_m13_integration import client, investigation  # noqa: F401 - pytest fixtures

from agent import model as adapter
from agent.graph import run_agent
from agent.orchestrator import DecisionOrchestrator
from agent.trace import ExecutionTrace
from evaluation.ingest import load_trace
from evaluation.operational import repair_assessment
from runtime.service import PostgresRuntime

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def test_import_actual_agent_trace(
    investigation: tuple[DecisionOrchestrator, PostgresRuntime, PostgresRuntime],  # noqa: F811 - pytest fixture
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent, _, _ = investigation
    execution_id = agent.scope.execution_id
    assert execution_id is not None
    path = tmp_path / "execution.trace.jsonl"
    trace = ExecutionTrace(path, execution_id, scenario_label="inconclusive")
    agent.trace = trace
    monkeypatch.setenv("OPENAI_MODEL", "mock-task017")
    monkeypatch.setenv("OPENAI_API_KEY", "task017-placeholder-credential")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://mock.invalid")

    def provider(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "model": "mock-task017",
                "created": 1,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "read-health",
                                    "type": "function",
                                    "function": {
                                        "name": "DecisionEnvelope",
                                        "arguments": '{"decision":{"type":"CALL_TOOL","tool_name":"get_service_health","arguments":{"service_id":"order-event-consumer"}}}',
                                    },
                                }
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 20,
                    "total_tokens": 120,
                    "prompt_tokens_details": {"cached_tokens": 10},
                },
            },
        )

    original = adapter.DeepSeekChatOpenAI
    observation_id = ""
    report_ref = ""

    async with httpx.AsyncClient(transport=httpx.MockTransport(provider)) as http:
        monkeypatch.setattr(
            adapter,
            "DeepSeekChatOpenAI",
            lambda **kw: original(http_async_client=http, **kw),
        )
        model = adapter.openai_decider("Local integration test")

        async def decide(context: dict[str, object]) -> object:
            nonlocal observation_id, report_ref
            if trace.turn == 1:
                return await model(context)
            if trace.turn == 2:
                last = context["last_result"]
                assert isinstance(last, dict)
                observation_id = last["output"]["artifact_ref"]
                return {
                    "decision": {
                        "type": "CALL_TOOL",
                        "tool_name": "get_deployment_history",
                        "arguments": {"service_id": "order-event-consumer"},
                    }
                }
            if trace.turn == 3:
                last = context["last_result"]
                assert isinstance(last, dict)
                report_ref = last["output"]["artifact_ref"]
                return {
                    "decision": {
                        "type": "UPDATE_LEDGER",
                        "base_revision": 0,
                        "operations": [
                            {
                                "type": "ADD",
                                "question": "Consumer status",
                                "status": "OPEN",
                                "finding": "Health result recorded",
                                "artifact_refs": [observation_id],
                            }
                        ],
                    }
                }
            return {
                "decision": {
                    "type": "YIELD",
                    "reason": "Continue manually",
                    "unresolved_items": ["Unknown cause"],
                    "evidence_refs": [report_ref],
                    "repair": {
                        "readiness": "NOT_READY",
                        "next_step": "Obtain a fresh progress sample.",
                    },
                }
            }

        outcome = await run_agent(agent, decide, renewal_interval_seconds=5)

    assert outcome.code == "YIELD"
    [run] = load_trace(path, "integration", provider="mock")
    assert run.resources["trace_complete"].value is True
    assert run.metadata["execution_id"].value == str(execution_id)
    assert run.metadata["run_id"].value == trace.run_id
    assert run.efficiency["llm_calls"].value == 1
    assert run.efficiency["decision_turns"].value == 4
    footer = run.events[-1]
    assert footer["event"] == "execution_finished"
    assert footer["total_model_calls"] == 1
    assert footer["decision_turns"] == 4
    assert run.efficiency["tool_dispatches"].value == 2
    assert run.resources["total_tokens"].value == 120
    assert run.resources["cached_input_tokens"].value == 10
    assert run.resources["tool_returned_records"].value == len(
        run.observations[report_ref]["content"]["items"]
    )
    assert observation_id in run.artifact_ids
    assert observation_id in run.observations
    assert report_ref != observation_id
    assert run.report_refs == {report_ref}
    assert run.ledger_refs == {observation_id}
    assert repair_assessment(run)["readiness"] == "NOT_READY"
    assert repair_assessment(run)["recovery_status"] == "NOT_APPLICABLE"
    assert run.resources["structured_claims"].status == "NOT_INSTRUMENTED"
    assert {
        "model_request",
        "model_response",
        "provider_response_raw",
        "gateway_execution",
        "tool_observation",
        "artifact_persisted",
        "decision_result",
        "final_diagnosis",
        "execution_finished",
    } <= {row["event"] for row in run.events}
    assert "task017-placeholder-credential" not in path.read_text(encoding="utf-8")
    # Crash after the last complete event with a partially written footer.
    partial_path = tmp_path / "interrupted.trace.jsonl"
    rows = path.read_text(encoding="utf-8").splitlines()
    partial_path.write_text("\n".join(rows[:-1] + [rows[-1][:20]]), encoding="utf-8")
    [partial] = load_trace(partial_path, "integration")
    assert partial.resources["trace_complete"].value is False
    assert partial.efficiency["llm_calls"].value is None
    assert partial.efficiency["gateway_attempts"].value is None
    assert partial.resources["artifact_count"].value is None
    assert observation_id in partial.artifact_ids
    assert partial.report_refs == {report_ref}
    assert repair_assessment(partial)["readiness"] == "UNKNOWN"
