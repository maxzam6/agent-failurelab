"""Exercise the actual model adapter against the compatibility protocol."""

import json

import httpx
import pytest

from agent import model
from agent.decisions import DecisionEnvelope

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.parametrize(
    "base_url, request_url",
    [
        ("https://api.deepseek.com/v1", "https://api.deepseek.com/v1/chat/completions"),
        (None, "https://api.deepseek.com/chat/completions"),
        ("", "https://api.deepseek.com/chat/completions"),
    ],
)
async def test_model_adapter_uses_structured_function_call(
    monkeypatch: pytest.MonkeyPatch,
    base_url: str | None,
    request_url: str,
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
        assert len(schema["properties"]["decision"]["oneOf"]) == 6
        assert body["parallel_tool_calls"] is False
        assert "secret-placeholder" not in request.content.decode()
        return httpx.Response(
            200,
            json={
                "id": "completion-test",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "test-compat",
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
        decide = model.openai_decider("Read only.")
        raw = await decide({"ledger": {"revision": 0, "items": []}})
    assert DecisionEnvelope.model_validate(raw).decision.type == "YIELD"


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
