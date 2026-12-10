"""Model-facing LangGraph node. Per-turn data remains outside AgentState."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

ModelDecision = Callable[[dict[str, object]], Awaitable[object]]
MODEL_OUTPUT_TRUNCATED = "MODEL_OUTPUT_TRUNCATED"


@dataclass(frozen=True)
class TruncatedModelOutput:
    finish_reason: str


async def investigate(model: ModelDecision, context: dict[str, object]) -> object:
    return await model(context)
