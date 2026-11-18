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
