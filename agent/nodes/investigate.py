"""自主调查节点占位。"""

from agent.state import AgentState


async def investigate(state: AgentState) -> dict[str, object]:
    """返回 LangGraph 状态字段更新；当前不调用模型或工具。"""
    # TODO：由 Agent 维护 Ledger；OCC 冲突后重读，自主决定合并再提交。
    # TODO：真实 LLM 调用、结构化提案、证据引用和 Result Artifact 提交。
    raise NotImplementedError("调查决策待项目负责人实现")
