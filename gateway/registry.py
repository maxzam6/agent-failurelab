"""Trusted registrations pair each tool's contract with its handler."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from pydantic import BaseModel

from gateway.contracts import ToolContract, ToolResponse


@dataclass(frozen=True)
class RegisteredTool:
    contract: ToolContract
    input_model: type[BaseModel]
    handler: Callable[[BaseModel], Awaitable[ToolResponse]]
    allows_resource: Callable[[BaseModel], bool]
    producer_id: str


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, RegisteredTool] = {}

    def register(self, tool: RegisteredTool) -> None:
        name = tool.contract.name
        if name in self._tools or not name or not tool.producer_id:
            raise ValueError(
                "Tool name and producer must be set; names must be unique."
            )
        self._tools[name] = tool

    def get(self, name: str) -> RegisteredTool | None:
        return self._tools.get(name)

    def catalog(self, permissions: frozenset[str]) -> list[dict[str, object]]:
        return [
            {
                "name": tool.contract.name,
                "description": tool.contract.description,
                "input_schema": tool.input_model.model_json_schema(),
            }
            for tool in self._tools.values()
            if tool.contract.effect == "READ_ONLY"
            and permissions.issuperset(tool.contract.required_permissions)
        ]
