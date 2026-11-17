"""Real OpenAI-compatible structured model adapter."""

import json
import os

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from agent.decisions import DecisionEnvelope
from agent.nodes.investigate import ModelDecision


def openai_decider(prompt: str) -> ModelDecision:
    client = ChatOpenAI(
        model=os.environ["OPENAI_MODEL"],
        base_url=os.getenv("OPENAI_BASE_URL") or "https://api.openai.com/v1",
        max_retries=0,
        timeout=30,
        max_completion_tokens=2200,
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
