"""LangGraph 组装入口占位；当前没有可运行的 Agent 图。"""

from langgraph.graph import StateGraph

from agent.state import AgentState
from gateway.executor import ToolExecutor
from runtime.result_store import ResultStore


def build_graph(
    *, result_store: ResultStore, executor: ToolExecutor
) -> StateGraph[AgentState]:
    """构建编排图；模型、节点、条件路由和 Checkpoint 接入待实现。"""
    # TODO：原生 Checkpoint 恢复后重读 Ledger，比较 Revision / Diff 并核验环境。
    # 主动让出后的新轮次与崩溃后原 execution_id 接管须由 Runtime 区分。
    # TODO：接入真实 LLM 决策与 Gateway，评审后编译，禁止固定故障流程替代 Agent。
    raise NotImplementedError("M1 图组装待项目负责人实现")
