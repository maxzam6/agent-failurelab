"""类型与存储接口的基础导入测试，不验收业务行为。"""

from agent.state import AgentState
from runtime.result_store import ActionNode, Artifact, ResultBlock, ResultStore


def test_state_and_result_types_import() -> None:
    assert AgentState.__name__ == "AgentState"
    assert all(
        item is not None for item in (ActionNode, Artifact, ResultBlock, ResultStore)
    )
