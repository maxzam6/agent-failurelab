"""Model-facing LangGraph node. Per-turn data remains outside AgentState."""

from collections.abc import Awaitable, Callable

ModelDecision = Callable[[dict[str, object]], Awaitable[object]]


async def investigate(model: ModelDecision, context: dict[str, object]) -> object:
    return await model(context)
