"""Trace fidelity and redaction without a live model or database."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from openai import InternalServerError
from pydantic import BaseModel, ConfigDict

from agent import model
from agent.trace import ExecutionTrace, trace_scope
from evaluation.ingest import load_trace
from gateway.contracts import ToolContract, ToolResponse
from gateway.executor import ToolExecutor
from gateway.registry import RegisteredTool, ToolRegistry

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def records(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.mark.parametrize("invalid_later", [False, True])
async def test_all_provider_proposals_are_traced_without_changing_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, invalid_later: bool
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "deepseek-test")
    monkeypatch.setenv("OPENAI_API_KEY", "private-test-key")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://api.deepseek.com")
    path = tmp_path / "run.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())

    def completion(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["parallel_tool_calls"] is False
        return httpx.Response(
            200,
            json={
                "id": "response-1",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "deepseek-test",
                "usage": {
                    "prompt_tokens": 11,
                    "completion_tokens": 3,
                    "total_tokens": 14,
                    "prompt_tokens_details": {"cached_tokens": 5},
                },
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": "Observed response",
                            "tool_calls": [
                                {
                                    "id": f"proposal-{index}",
                                    "type": "function",
                                    "function": {
                                        "name": "DecisionEnvelope",
                                        "arguments": arguments,
                                    },
                                }
                                for index, arguments in enumerate(
                                    [
                                        json.dumps(
                                            {
                                                "decision": {
                                                    "type": "YIELD",
                                                    "reason": "Need evidence",
                                                    "unresolved_items": [],
                                                }
                                            }
                                        ),
                                        "{broken"
                                        if invalid_later
                                        else json.dumps(
                                            {
                                                "decision": {
                                                    "type": "CALL_TOOL",
                                                    "tool_name": "get_service_health",
                                                    "arguments": {
                                                        "service_id": "broker-simulator"
                                                    },
                                                }
                                            }
                                        ),
                                    ]
                                )
                            ],
                        },
                    }
                ],
            },
        )

    adapter = model.DeepSeekChatOpenAI
    async with httpx.AsyncClient(transport=httpx.MockTransport(completion)) as client:
        monkeypatch.setattr(
            model,
            "DeepSeekChatOpenAI",
            lambda **kwargs: adapter(http_async_client=client, **kwargs),
        )
        decider = model.openai_decider("Read only. Bearer private-test-key")
        with trace_scope(trace):
            selected = await decider({"ledger": {"revision": 3, "items": []}})
    trace.finish(
        status="YIELD" if selected else "REJECTED",
        model="deepseek-test",
        budget={"llm_turns": 20},
        tool_dispatches=0,
    )

    assert (selected is None) is invalid_later
    if selected is not None:
        assert isinstance(selected, dict)
        assert selected["decision"]["type"] == "YIELD"
    events = records(path)
    request = next(row for row in events if row["event"] == "model_request")
    response = next(row for row in events if row["event"] == "model_response")
    finished = next(row for row in events if row["event"] == "execution_finished")
    assert request["model"] == "deepseek-test"
    assert request["ledger_revision"] == 3
    assert request["visible_artifact_ids"] == []
    assert request["messages"][0]["role"] == "system"
    assert json.loads(request["messages"][1]["content"])["ledger"]["revision"] == 3
    assert request["tools"][0]["function"]["name"] == "DecisionEnvelope"
    assert [call["proposal_id"] for call in response["candidates"]] == [
        "proposal-0",
        "proposal-1",
    ]
    assert [call["order"] for call in response["candidates"]] == [0, 1]
    assert [call["disposition"] for call in response["candidates"]] == (
        ["rejected", "rejected"] if invalid_later else ["accepted", "discarded"]
    )
    assert response["adapter_result"] == ("NONE" if invalid_later else "FIRST")
    assert response["usage"]["input_tokens"] == 11
    assert response["usage"]["input_token_details"]["cache_read"] == 5
    assert finished["model_parameters"]["max_tokens"] == 2200
    assert finished["total_cached_tokens"] == 5
    assert "private-test-key" not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "attempts",
    [
        pytest.param([(1, 200), (3, 200)], id="multiple-turns"),
        pytest.param([(1, 503)], id="failed-request"),
        pytest.param([(1, 503), (1, 200), (2, 200)], id="retry-within-turn"),
    ],
)
async def test_footer_counts_adapter_requests_including_failures_and_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, attempts: list[tuple[int, int]]
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "trace-test")
    monkeypatch.setenv("OPENAI_API_KEY", "placeholder-key")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://mock.invalid")
    path = tmp_path / "requests.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())
    received: list[int] = []

    def provider(_: httpx.Request) -> httpx.Response:
        status = attempts[len(received)][1]
        received.append(status)
        if status == 503:
            return httpx.Response(status, json={"error": {"message": "unavailable"}})
        return httpx.Response(
            status,
            json={
                "id": "mock-completion",
                "object": "chat.completion",
                "created": 1,
                "model": "trace-test",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": ""},
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    original = model.DeepSeekChatOpenAI
    async with httpx.AsyncClient(transport=httpx.MockTransport(provider)) as client:
        monkeypatch.setattr(
            model,
            "DeepSeekChatOpenAI",
            lambda **kwargs: original(http_async_client=client, **kwargs),
        )
        decide = model.openai_decider("Read only")
        trace.emit("execution_started")
        with trace_scope(trace):
            for turn, status in attempts:
                trace.turn = turn
                if status == 503:
                    with pytest.raises(InternalServerError):
                        await decide({})
                else:
                    await decide({})
        trace.finish(status="TEST", model="trace-test", budget={}, tool_dispatches=0)

    events = records(path)
    requests = [event for event in events if event["event"] == "model_request"]
    failures = [event for event in events if event["event"] == "model_request_failed"]
    assert received == [status for _, status in attempts]
    assert events[-1]["total_model_calls"] == len(requests) == len(received)
    assert events[-1]["decision_turns"] == attempts[-1][0]
    assert len(failures) == received.count(503)
    [run] = load_trace(path, "request-count")
    assert run.efficiency["llm_calls"].value == len(received)
    assert run.efficiency["decision_turns"].value == attempts[-1][0]


def test_trace_redacts_nested_and_inline_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "RUNTIME_DATABASE_URL", "postgresql://user:db%20placeholder@localhost/db"
    )
    path = tmp_path / "redaction.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())
    trace.emit(
        "sample",
        authorization="Bearer hidden-value",
        arguments={
            "api_key": "unknownsecret",
            "input_token_details": {"cache_read": 5},
        },
        raw_arguments='{"api_key":"unknownsecret"}',
        url="postgresql://user:password@localhost/db",
        provider_body='{"authorization":"Basic placeholder-value","clientSecret":"multi word placeholder"}',
        database_message="connection rejected for db placeholder",
        headers="Set-Cookie: session=cookie-placeholder; Path=/\nX-Status: ok",
    )
    saved = path.read_text(encoding="utf-8")
    assert "hidden-value" not in saved
    assert "unknownsecret" not in saved
    assert "user:password" not in saved
    assert "placeholder-value" not in saved
    assert "multi word placeholder" not in saved
    assert "db placeholder" not in saved
    assert "cookie-placeholder" not in saved
    assert records(path)[0]["arguments"]["input_token_details"]["cache_read"] == 5


def test_trace_redacts_dynamic_keys_in_objects_and_encoded_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credential = "fixture-configured-trace"
    dynamic = "sk-fixture-trace-123456"
    monkeypatch.setenv("OPENAI_API_KEY", credential)
    path = tmp_path / "dynamic-keys.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())
    payload = {
        "nested": [
            {
                credential: {"status": "active"},
                dynamic: {"status": "closed"},
                "api_key": "fixture-hidden-value",
                "username": "max",
            }
        ]
    }
    trace.emit("sample", arguments=payload, raw_arguments=json.dumps(payload))
    saved = path.read_text(encoding="utf-8")
    assert all(
        key not in saved for key in (credential, dynamic, "fixture-hidden-value")
    )
    [event] = records(path)
    assert (
        event["arguments"]
        == json.loads(event["raw_arguments"])
        == {
            "nested": [
                {
                    "[REDACTED]": {"status": "active"},
                    "[REDACTED]#2": {"status": "closed"},
                    "api_key": "[REDACTED]",
                    "username": "max",
                }
            ]
        }
    )


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    service_id: str


async def test_gateway_rejection_stage_and_normalized_dispatch_are_recorded(
    tmp_path: Path,
) -> None:
    path = tmp_path / "gateway.trace.jsonl"
    trace = ExecutionTrace(path, uuid4())
    registry = ToolRegistry()

    async def handler(_parameters: BaseModel) -> ToolResponse:
        return ToolResponse(
            execution_id=uuid4(),
            attempt_id=None,
            observed_at=datetime.now(UTC),
            source="test",
            payload={"items": []},
        )

    registry.register(
        RegisteredTool(
            ToolContract(
                name="read",
                description="Read",
                effect="READ_ONLY",
                required_permissions=["read"],
                input_schema={},
            ),
            Input,
            handler,
            lambda inp: isinstance(inp, Input) and inp.service_id == "allowed",
            "test",
        )
    )
    gateway = ToolExecutor(registry, permissions=frozenset({"read"}))
    with trace_scope(trace):
        denied = await gateway.execute(
            "read", {"service_id": "denied"}, reserve_attempt=lambda: True
        )
        allowed = await gateway.execute(
            "read", {"service_id": "allowed"}, reserve_attempt=lambda: True
        )
    assert denied.code == "TOOL_RESOURCE_DENIED"
    assert allowed.response is not None
    events = [row for row in records(path) if row["event"] == "gateway_execution"]
    assert events[0]["stage"] == "resource_policy"
    assert events[0]["dispatch_status"] == "NOT_DISPATCHED"
    assert events[1]["normalized_arguments"] == {"service_id": "allowed"}
    assert events[1]["dispatch_status"] == "DISPATCHED"
