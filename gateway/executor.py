"""统一派发协议占位，不包含 HTTP 或 Tool Calling 实现。"""

from typing import Protocol

from gateway.contracts import ToolRequest, ToolResponse


class ToolExecutor(Protocol):
    """实现前须明确可信身份、权限、预算和执行事件记录。

    M1 只允许 READ_ONLY，SIDE_EFFECT 必须在派发前拒绝。
    工具返回及异常作为 Artifact 提交 Runtime；Gateway 不修改 Ledger 内容。
    TODO：有副作用调用通过 Operation / Outbox；每次实际派发分配独立
    attempt_id，保持原业务绑定。只读调用同样需要权限和预算校验。
    """

    async def execute(self, request: ToolRequest) -> ToolResponse:
        """校验并派发工具；传输失败不得推断 Operation 失败。"""
        ...
