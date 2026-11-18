"""DeepSeek non-thinking structured tool calls using ChatOpenAI."""

import json
import os
from typing import Any

from langchain_core.language_models import LanguageModelInput
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from agent.decisions import DecisionEnvelope
from agent.nodes.investigate import ModelDecision


class DeepSeekChatOpenAI(ChatOpenAI):
    """Keep DeepSeek's token field after LangChain normalizes OpenAI parameters."""

    def _get_request_payload(
        self,
        input_: LanguageModelInput,
        *,
        stop: list[str] | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        # langchain-openai 1.8.0 renames max_tokens for OpenAI. DeepSeek
        # Chat Completions accepts max_tokens, so restore it before SDK dispatch.
        if "max_completion_tokens" in payload:
            payload["max_tokens"] = payload.pop("max_completion_tokens")
        return payload


def openai_decider(prompt: str) -> ModelDecision:
    client = DeepSeekChatOpenAI(
        model=os.environ["OPENAI_MODEL"],
        base_url=os.getenv("OPENAI_BASE_URL") or "https://api.deepseek.com",
        max_retries=0,
        timeout=30,
        max_tokens=2200,
        extra_body={"thinking": {"type": "disabled"}},
    ).bind_tools(
        [DecisionEnvelope],
        tool_choice="required",
        parallel_tool_calls=False,
        strict=False,
    )

    async def decide(context: dict[str, object]) -> object:
        raw = await client.ainvoke(
            [
                SystemMessage(content=prompt),
                HumanMessage(content=json.dumps(context, ensure_ascii=False)),
            ]
        )
        if (
            not isinstance(raw, AIMessage)
            or raw.invalid_tool_calls
            or len(raw.tool_calls) != 1
        ):
            return None
        call = raw.tool_calls[0]
        return call["args"] if call["name"] == DecisionEnvelope.__name__ else None

    return decide
