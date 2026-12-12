"""Exercise the actual model adapter against the compatibility protocol."""

import json
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from agent import model
from agent.decisions import DecisionEnvelope
from agent.model_context import LOG_MESSAGE_PREVIEW, model_context
from agent.nodes.investigate import TruncatedModelOutput
from agent.trace import ExecutionTrace, trace_scope

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def test_observation_projection_preserves_diagnostic_text_and_result_shape() -> None:
    prefix = "Captured identical bytes and topic schema. " * 5
    verdict = "v1 parsed successfully; v2 rejected the required legacy field."
    message = prefix + verdict
    for observation, expected in (
        (
            {"health": "DEGRADED", "projection_offset": 120},
            {"health": "DEGRADED", "projection_offset": 120},
        ),
        (
            {
                "items": [
                    {"message": message},
                    {"message": "x" * (LOG_MESSAGE_PREVIEW + 1)},
                ]
            },
            {
                "items": [
                    {"message": message},
                    {"message": "x" * LOG_MESSAGE_PREVIEW, "message_truncated": True},
                ],
                "item_count": 2,
            },
        ),
    ):
        projected = model_context(
            {
                "last_result": {
                    "decision_type": "CALL_TOOL",
                    "output": {
                        "artifact_ref": "evidence-id",
                        "observation": observation,
                    },
                }
            }
        )
        assert projected["last_result"] == {
            "decision_type": "CALL_TOOL",
            "output": {"artifact_ref": "evidence-id", "observation": expected},
        }


@pytest.mark.parametrize(
    "base_url, request_url",
    [
        ("https://api.deepseek.com/v1", "https://api.deepseek.com/v1/chat/completions"),
        (None, "https://api.deepseek.com/chat/completions"),
        ("", "https://api.deepseek.com/chat/completions"),
    ],
)
@pytest.mark.parametrize("closing", [False, True])
async def test_model_adapter_uses_structured_function_call(
    monkeypatch: pytest.MonkeyPatch,
    base_url: str | None,
    request_url: str,
    closing: bool,
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "deepseek-test-model")
    if base_url is None:
        monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    else:
        monkeypatch.setenv("OPENAI_BASE_URL", base_url)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def completion(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert str(request.url) == request_url
        assert request.method == "POST"
        assert request.headers["authorization"] == "Bearer test-key"
        assert body["model"] == "deepseek-test-model"
        assert body["thinking"] == {"type": "disabled"}
        assert body["max_tokens"] == 2200
        assert "max_completion_tokens" not in body
        assert "extra_body" not in body
        assert body["tool_choice"] == "required"
        [function] = body["tools"]
        assert function["function"]["name"] == "DecisionEnvelope"
        assert function["function"]["strict"] is False
        schema = function["function"]["parameters"]
        assert schema["additionalProperties"] is False
        assert len(schema["properties"]["decision"]["oneOf"]) == (2 if closing else 6)
        working = json.loads(body["messages"][1]["content"])
        assert working["ledger"]["items"] == [
            {
                "item_id": "ledger-id",
                "question": "Finished",
                "status": "RESOLVED",
                "artifact_refs": ["obs-id"],
            }
        ]
        assert "full-resolved-finding" not in body["messages"][1]["content"]
        if closing:
            assert "tools" not in working
        else:
            assert working["tools"] == [
                {"name": "health", "required": ["service_id"], "optional": []}
            ]
        assert body["parallel_tool_calls"] is False
        assert "secret-placeholder" not in request.content.decode()
        return httpx.Response(
            200,
            json={
                "id": "completion-test",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "test-compat",
                "usage": {
                    "prompt_tokens": 123,
                    "completion_tokens": 17,
                    "total_tokens": 140,
                },
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "tool-1",
                                    "type": "function",
                                    "function": {
                                        "name": "DecisionEnvelope",
                                        "arguments": json.dumps(
                                            {
                                                "decision": {
                                                    "type": "YIELD",
                                                    "reason": "Not enough evidence",
                                                    "unresolved_items": [],
                                                }
                                            }
                                        ),
                                    },
                                }
                            ],
                        },
                    }
                ],
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(completion)) as client:
        adapter = model.DeepSeekChatOpenAI
        monkeypatch.setattr(
            model,
            "DeepSeekChatOpenAI",
            lambda **kwargs: adapter(http_async_client=client, **kwargs),
        )
        usage = []
        decide = model.openai_decider("Read only.", on_usage=usage.append)
        raw = await decide(
            {
                "closing": {"allowed": ["COMPLETE", "YIELD"]} if closing else None,
                "ledger": {
                    "revision": 1,
                    "items": [
                        {
                            "item_id": "ledger-id",
                            "question": "Finished",
                            "status": "RESOLVED",
                            "artifact_refs": ["obs-id"],
                            "finding": "full-resolved-finding",
                        }
                    ],
                },
                "tools": [
                    {
                        "name": "health",
                        "input_schema": {
                            "required": ["service_id"],
                            "properties": {"service_id": {"type": "string"}},
                        },
                    }
                ],
            }
        )
    assert DecisionEnvelope.model_validate(raw).decision.type == "YIELD"
    assert usage == [
        {
            "input_tokens": 123,
            "output_tokens": 17,
            "total_tokens": 140,
            "input_token_details": {},
            "output_token_details": {},
        }
    ]


@pytest.mark.parametrize(
    "first_name, first_arguments, later_name, later_arguments, expected_type",
    [
        (
            "DecisionEnvelope",
            '{"decision":{"type":"YIELD","reason":"Need evidence","unresolved_items":[]}}',
            "DecisionEnvelope",
            '{"decision":{"type":"COMPLETE","conclusion":"Unobserved","evidence_refs":[],"unresolved_items":[]}}',
            "YIELD",
        ),
        (
            "DecisionEnvelope",
            '{"decision":{"type":"CALL_TOOL","tool_name":"get_service_health","arguments":{"service_id":"consumer"}}}',
            "DecisionEnvelope",
            '{"decision":{"type":"YIELD","reason":"Later proposal","unresolved_items":[]}}',
            "CALL_TOOL",
        ),
        (
            "unexpected",
            '{"decision":{"type":"YIELD","reason":"First proposal","unresolved_items":[]}}',
            "DecisionEnvelope",
            '{"decision":{"type":"YIELD","reason":"Later proposal","unresolved_items":[]}}',
            None,
        ),
        (
            "DecisionEnvelope",
            "{broken",
            "DecisionEnvelope",
            '{"decision":{"type":"YIELD","reason":"Later proposal","unresolved_items":[]}}',
            None,
        ),
        (
            "DecisionEnvelope",
            '{"decision":{"type":"YIELD","reason":"First proposal","unresolved_items":[]}}',
            "DecisionEnvelope",
            "{broken",
            None,
        ),
    ],
)
async def test_multiple_calls_only_select_first_provider_proposal(
    monkeypatch: pytest.MonkeyPatch,
    first_name: str,
    first_arguments: str,
    later_name: str,
    later_arguments: str,
    expected_type: str | None,
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "deepseek-test")
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://api.deepseek.com")

    def completion(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["parallel_tool_calls"] is False
        return httpx.Response(
            200,
            json={
                "id": "completion-test",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "deepseek-test",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": f"call-{index}",
                                    "type": "function",
                                    "function": {"name": name, "arguments": arguments},
                                }
                                for index, (name, arguments) in enumerate(
                                    [
                                        (first_name, first_arguments),
                                        (later_name, later_arguments),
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
        decide = model.openai_decider("Read only.")
        result = await decide({"ledger": {"revision": 0, "items": []}})
    if expected_type is None:
        assert result is None
    else:
        assert DecisionEnvelope.model_validate(result).decision.type == expected_type
        assert result == json.loads(first_arguments)


@pytest.mark.parametrize(
    ("finish_reason", "partial", "expected"),
    [
        ("tool_calls", False, "YIELD"),
        ("length", True, None),
        ("length", False, None),
        ("max_tokens", True, None),
    ],
)
async def test_output_at_token_limit_uses_provider_finish_reason(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    finish_reason: str,
    partial: bool,
    expected: str | None,
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "deepseek-test")
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    arguments = '{"decision":{"type":"YIELD","reason":"Need external evidence"'
    if not partial:
        arguments += ',"unresolved_items":[]}}'

    def reply(request: httpx.Request) -> httpx.Response:
        assert json.loads(request.content)["max_tokens"] == 2200
        return httpx.Response(
            200,
            json={
                "id": "output-limit-test",
                "model": "deepseek-test",
                "usage": {
                    "prompt_tokens": 321,
                    "completion_tokens": 2200,
                    "total_tokens": 2521,
                },
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": finish_reason,
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "limit",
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

    adapter = model.DeepSeekChatOpenAI
    trace = ExecutionTrace(tmp_path / "limit.jsonl", uuid4())
    usage = []
    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        monkeypatch.setattr(
            model,
            "DeepSeekChatOpenAI",
            lambda **kwargs: adapter(http_async_client=client, **kwargs),
        )
        with trace_scope(trace):
            result = await model.openai_decider("Read only.", on_usage=usage.append)({})
    assert usage[0]["output_tokens"] == 2200
    response = next(
        row
        for row in map(json.loads, trace.path.read_text(encoding="utf-8").splitlines())
        if row["event"] == "model_response"
    )
    assert response["finish_reason"] == finish_reason
    assert response["candidates"][0]["raw_arguments"] == arguments
    if expected is not None:
        assert DecisionEnvelope.model_validate(result).decision.type == expected
        assert response["adapter_result"] == "FIRST"
    else:
        assert result == TruncatedModelOutput(finish_reason)
        assert response["adapter_result"] == "TRUNCATED"
        assert response["selected_proposal_id"] is None


def test_model_context_preserves_const_repair_candidate_and_baseline_capture():
    from agent.model_context import model_context

    projected = model_context(
        {
            "action": {
                "required_state": {
                    "service_id": "order-event-consumer",
                    "repair_candidate": {
                        "operation": "ROLLBACK_DEPLOYMENT",
                        "target": {
                            "environment_id": "final-e2e-isolated",
                            "resource_type": "DEPLOYMENT",
                            "resource_id": "order-event-consumer",
                        },
                    },
                }
            },
            "baseline_capture": {"artifact_ref": "capture-1"},
            "tools": [
                {
                    "name": "read_broker_record",
                    "description": "Read broker record",
                    "input_schema": {
                        "required": ["service_id", "topic"],
                        "properties": {
                            "service_id": {"const": "broker-simulator"},
                            "topic": {"const": "order-events"},
                        },
                    },
                }
            ],
            "ledger": {"revision": 0, "items": []},
        }
    )
    assert projected["repair_candidate"] == {
        "operation": "ROLLBACK_DEPLOYMENT",
        "target": {
            "environment_id": "final-e2e-isolated",
            "resource_type": "DEPLOYMENT",
            "resource_id": "order-event-consumer",
        },
    }
    assert "repair_candidate" not in projected["action"]["required_state"]
    assert projected["baseline_capture"] == {"artifact_ref": "capture-1"}
    assert projected["tools"][0]["constraints"] == {
        "service_id": {"const": "broker-simulator"},
        "topic": {"const": "order-events"},
    }
