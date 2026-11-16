"""工具注册与查找协议；当前不注册任何实际工具。"""

from typing import Protocol

from gateway.contracts import ToolContract


class ToolRegistry(Protocol):
    """TODO：实现唯一命名、契约校验及授权范围内的工具发现。"""

    def register(self, contract: ToolContract) -> None:
        """注册经过审核的工具契约。"""
        ...

    def get(self, name: str) -> ToolContract:
        """读取已注册契约；未知工具应拒绝。"""
        ...
