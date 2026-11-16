"""动态路由接口占位；路由选项留待调查循环评审。"""

from agent.state import AgentState


def route_next(state: AgentState) -> str:
    """根据 Agent 决策及执行约束选择下一节点。"""
    # 主动暂停须结束本轮并保存 Ledger；路由不直接写数据库。
    # TODO：校验模型决策、预算及停止条件，不写固定故障诊断路径。
    raise NotImplementedError("条件路由待项目负责人实现")
