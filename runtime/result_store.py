"""目标逻辑模型与 Result Store 接口；不含数据库实现或 DDL 映射。"""

from datetime import datetime
from typing import Literal, Protocol
from uuid import UUID

from pydantic import BaseModel, JsonValue

ExecutionStatus = Literal[
    "PENDING", "RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN", "BLOCKED"
]
ArtifactType = Literal[
    "TOOL_INVOCATION",
    "OBSERVATION",
    "EVIDENCE",
    "HYPOTHESIS",
    "INFERENCE",
    "DECISION",
    "CONCLUSION",
    "OTHER",
]


class Artifact(BaseModel):
    """来源由 Runtime 验证；Agent 判断不自动成为权威事实。"""

    artifact_id: UUID
    execution_id: UUID
    artifact_type: ArtifactType
    source: str
    producer_id: str
    producer_kind: Literal["AGENT", "TOOL", "RUNTIME", "EXTERNAL_SYSTEM"]
    created_at: datetime
    content: JsonValue
    references: list[UUID]
    supersedes_artifact_id: UUID | None = None


class ResultBlock(BaseModel):
    """一次执行的逻辑结果块；Artifact 可独立结构化存储。"""

    result_block_id: UUID
    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    execution_id: UUID
    execution_status: ExecutionStatus
    input_refs: list[str]
    output_refs: list[str]
    observed_effects: dict[str, JsonValue]
    started_at: datetime
    completed_at: datetime | None
    artifacts: list[Artifact]


class ActionNode(BaseModel):
    """行动定义、历史查询入口及可重建快照；不是 ORM 模型。"""

    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    action_type: str
    goal: str
    description: str
    required_state: dict[str, JsonValue]
    preconditions: list[JsonValue]
    declared_effects: dict[str, JsonValue]
    dependencies: list[UUID]
    current_status_snapshot: ExecutionStatus | None = None
    latest_execution_id: UUID | None = None
    latest_result_block_id: UUID | None = None
    snapshot_updated_at: datetime | None = None
    status_summary: str | None = None


class ResultStore(Protocol):
    """Runtime 接口契约；实现必须从可信上下文验证身份、权限和引用。"""

    async def get_action_node(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionNode:
        """读取定义及快照。TODO：核验作用域与快照来源。"""
        ...

    async def list_result_blocks(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> list[ResultBlock]:
        """读取执行历史。TODO：评审执行排序、分页与最新执行选择。"""
        ...

    async def append_artifact(
        self, *, result_block_id: UUID, artifact: Artifact
    ) -> None:
        """追加产物；校验身份、归属、引用，保留修订历史。"""
        ...

    async def accept_result(
        self, *, result: ResultBlock, expected_latest_execution_id: UUID | None
    ) -> None:
        """验收记录并在同事务条件更新快照。

        TODO：校验执行次序、来源与并发条件；迟到结果保留历史，不能覆盖
        更新的快照。expected ID 仅表达并发前提，不替代执行排序与验收规则。
        物理约束、重建算法及事务实现留待评审。
        """
        ...
