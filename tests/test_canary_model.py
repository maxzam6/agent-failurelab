"""Exercise the Canary provider request, without network calls or credentials."""

import json

import httpx
import pytest

from agent import model
from evaluation.autonomous_canary_e2e import PROMPT


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_canary_provider_projects_read_then_assessment(monkeypatch):
    monkeypatch.setenv("OPENAI_MODEL", "test-model")
    monkeypatch.setenv("OPENAI_API_KEY", "test-only")
    monkeypatch.setenv("REVIEWER_ENABLED", "0")
    seen = []

    def respond(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.append(body)
        return httpx.Response(
            200,
            json={
                "id": "mock",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "test-model",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": "call-1",
                                    "type": "function",
                                    "function": {
                                        "name": "DecisionEnvelope",
                                        "arguments": json.dumps(
                                            {
                                                "decision": {
                                                    "type": "YIELD",
                                                    "wait_for": "EXTERNAL_EVIDENCE",
                                                    "unresolved_items": [],
                                                    "reason": "Need evidence",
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

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        adapter = model.DeepSeekChatOpenAI
        monkeypatch.setattr(
            model,
            "DeepSeekChatOpenAI",
            lambda **kwargs: adapter(http_async_client=client, **kwargs),
        )
        decide = model.openai_decider(PROMPT, canary=True)
        progress = {"completion_policy": "CANARY_REPORT"}
        await decide({"investigation_progress": progress})
        observation = {
            "artifact_ref": "read-1",
            "collection_enabled": False,
            "generation": 0,
            "sample_count": 0,
            "pause_reason": "FAULT_INJECTION",
        }
        await decide(
            {"investigation_progress": {**progress, "canary_observation": observation}}
        )
        await decide(
            {
                "investigation_progress": progress,
                "closing": {"allowed": ["COMPLETE", "YIELD"]},
            }
        )
    for body, allowed in zip(
        seen,
        [
            {"CALL_TOOL", "YIELD"},
            {"UPDATE_LEDGER", "COMPLETE", "YIELD"},
            {"COMPLETE", "YIELD"},
        ],
        strict=True,
    ):
        assert "BROKER_SCHEMA_VALID" not in str(body)
        params = body["tools"][0]["function"]["parameters"]
        choices = params["properties"]["decision"]["oneOf"]
        assert {
            params["$defs"][choice["$ref"].split("/")[-1]]["properties"]["type"][
                "const"
            ]
            for choice in choices
        } == allowed
    assert (
        json.loads(seen[1]["messages"][-1]["content"])["investigation_progress"][
            "canary_observation"
        ]
        == observation
    )
    assert len({body["messages"][0]["content"] for body in seen}) == 1
