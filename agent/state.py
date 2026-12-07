"""Reference-based LangGraph state. Rehydrate from Runtime after checkpoint restore."""

from dataclasses import dataclass, field
from typing import Annotated, cast
from uuid import UUID

from langchain_core.messages import BaseMessage, ToolMessage
from langgraph.graph.message import Messages, add_messages

from agent.context_cache import CacheIndexEntry


def replace_refs(
    _previous: tuple[UUID, ...], current: tuple[UUID, ...]
) -> tuple[UUID, ...]:
    """Store only the current investigation's reference window."""
    return tuple(dict.fromkeys(current))[:50]


def merge_messages(
    previous: list[BaseMessage], current: list[BaseMessage]
) -> list[BaseMessage]:
    """Preserve LangGraph message ID edits and bound the stored message window."""
    merged = cast(
        list[BaseMessage],
        add_messages(cast(Messages, previous), cast(Messages, current)),
    )
    window = merged[-32:]
    # The corresponding assistant tool call may have fallen outside the window.
    start = 0
    while start < len(window) and isinstance(window[start], ToolMessage):
        start += 1
    return window[start:]


@dataclass
class AgentState:
    """Working references. Observing a ledger revision grants no write authority."""

    task_id: UUID
    plan_version_id: UUID
    active_action_node_id: UUID | None = None
    execution_id: UUID | None = None
    observed_ledger_revision: int | None = None
    result_refs: Annotated[tuple[UUID, ...], replace_refs] = ()
    artifact_refs: Annotated[tuple[UUID, ...], replace_refs] = ()
    messages: Annotated[list[BaseMessage], merge_messages] = field(default_factory=list)
    current_focus: str | None = None
    context_index: tuple[CacheIndexEntry, ...] = ()
