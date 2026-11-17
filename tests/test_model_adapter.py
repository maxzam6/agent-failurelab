"""Exercise the actual model adapter against the compatibility protocol."""

import json

import httpx
import pytest
from langchain_openai import ChatOpenAI

from agent import model
from agent.decisions import DecisionEnvelope

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def test_model_adapter_uses_structured_function_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_MODEL", "test-compat")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://local-model.invalid/v1")
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def completion(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert request.url.path == "/v1/chat/completions"
        [function] = body["tools"]
        assert function["function"]["name"] == "DecisionEnvelope"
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
        monkeypatch.setattr(
            model,
            "ChatOpenAI",
            lambda **kwargs: ChatOpenAI(http_async_client=client, **kwargs),
        )
        decide = model.openai_decider("Read only.")
        raw = await decide({"ledger": {"revision": 0, "items": []}})
    assert DecisionEnvelope.model_validate(raw).decision.type == "YIELD"
