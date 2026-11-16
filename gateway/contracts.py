"""工具接口的类型占位；不执行参数或权限策略。"""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, JsonValue


class ToolContract(BaseModel):
    """工具声明；具体调查工具和策略后续注册。"""

    name: str
    description: str
    input_schema: dict[str, JsonValue]
    effect: Literal["READ_ONLY", "SIDE_EFFECT"]
    required_permissions: list[str]


class OperationBinding(BaseModel):
    """同一业务意图的派发始终复用这些字段。"""

    operation_id: UUID
    idempotency_key: str
    payload_hash: str
    dispatch_deadline: datetime


class ToolRequest(BaseModel):
    """execution_id 标识执行轮次；attempt_id 仅标识 Operation 派发。"""

    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    execution_id: UUID
    tool_name: str
    parameters: dict[str, JsonValue]
    operation: OperationBinding | None = None
    attempt_id: UUID | None = None


class ToolResponse(BaseModel):
    """工具原始观察；传输成功不代表业务提交。"""

    execution_id: UUID
    attempt_id: UUID | None
    observed_at: datetime
    source: str
    payload: JsonValue
