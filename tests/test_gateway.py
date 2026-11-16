"""Gateway 契约可独立导入，不派发任何请求。"""

from gateway.contracts import OperationBinding, ToolContract, ToolRequest, ToolResponse
from gateway.executor import ToolExecutor
from gateway.registry import ToolRegistry


def test_gateway_interfaces_import() -> None:
    assert all(
        item is not None
        for item in (
            OperationBinding,
            ToolContract,
            ToolRequest,
            ToolResponse,
            ToolExecutor,
            ToolRegistry,
        )
    )
