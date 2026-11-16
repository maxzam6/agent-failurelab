"""LangGraph 工作上下文占位；权威记录由 Runtime 提供。"""

from dataclasses import dataclass
from uuid import UUID

from langchain_core.messages import BaseMessage
from pydantic import JsonValue

from runtime.result_store import ActionLedger, ActionNode


@dataclass
class AgentState:
    """只装载当前需要的计划片段、快照及历史引用。

    TODO：确定消息 reducer、预算引用和恢复装载边界。
    Ledger 副本与版本仅用于工作上下文，恢复必须重读 Runtime。
    Checkpoint 不替代 Ledger、ResultBlock，也不保存数据库凭据。
    """

    task_id: UUID
    plan_version_id: UUID
    active_action_node_id: UUID | None
    execution_id: UUID | None
    ledger_context: ActionLedger | None
    action_context: list[ActionNode]
    result_block_refs: list[UUID]
    evidence_refs: list[UUID]
    messages: list[BaseMessage]
    investigation_context: dict[str, JsonValue]
