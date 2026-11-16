"""目标逻辑模型与 Result Store 接口；不含数据库实现或 DDL 映射。"""

from datetime import datetime
from typing import Literal, Protocol
from uuid import UUID

from pydantic import BaseModel, Field, JsonValue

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
    task_id: UUID
    action_node_id: UUID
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
    end_reason: Literal["YIELDED", "COMPLETED"] | None = None


class ActionNode(BaseModel):
    """行动定义、历史查询入口及可重建快照；不是 ORM 模型。"""

    task_id: UUID
    plan_version_id: UUID
    action_node_id: UUID
    ledger_id: UUID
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


class LedgerItem(BaseModel):
    """稳定调查项；status 暂用文本，领域枚举随首个调查场景评审。"""

    item_id: UUID
    question: str
    status: str
    finding: str
    artifact_refs: list[UUID]


class ActionLedger(BaseModel):
    """每个 ActionNode 唯一的当前完整工作表；不是执行结果投影。"""

    ledger_id: UUID
    task_id: UUID
    action_node_id: UUID
    revision: int = Field(ge=0, strict=True)
    items: list[LedgerItem]
    updated_at: datetime


class LedgerRevision(BaseModel):
    """Runtime 验证后追加的历史；Diff 编码与应用规则待评审。"""

    ledger_id: UUID
    execution_id: UUID
    base_revision: int = Field(ge=0, strict=True)
    revision: int = Field(gt=0, strict=True)
    diff: dict[str, JsonValue]
    modified_by: str
    artifact_refs: list[UUID]
    created_at: datetime


class LedgerUpdate(BaseModel):
    """Agent 提交的更新提案；修改者身份从 Runtime 可信上下文取得。

    TODO：验证 Diff 与候选完整快照一致、稳定 item_id、引用及修订连续性。
    revision 不匹配必须拒绝，不能语义合并。字段验证不代表 OCC 已实现。
    """

    ledger_id: UUID
    execution_id: UUID
    expected_revision: int = Field(ge=0, strict=True)
    items: list[LedgerItem]
    diff: dict[str, JsonValue]
    artifact_refs: list[UUID]


class LedgerRevisionConflict(Exception):
    """OCC 冲突：Agent 须重读并决定合并，再提交新 expected_revision。"""


class ActionWriterConflict(Exception):
    """该行动已有有效写入执行者；不得自动夺取其写入权。"""


class ActionContext(BaseModel):
    """Runtime 返回的行动与 Ledger 读取视图；Agent 持有的是副本。"""

    action: ActionNode
    ledger: ActionLedger
    result_blocks: list[ResultBlock]
    ledger_revisions: list[LedgerRevision]


class ResultStore(Protocol):
    """Runtime 接口契约；实现必须从可信上下文验证身份、权限和引用。

    行动初始化校验创建权限；执行开始与接管原子取得写入权。
    执行中的写接口须核验该行动的有效写入执行者；OCC 不能替代
    执行者互斥。不同 ActionNode 可并行。当前无数据库或并发实现。"""

    async def get_action_node(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionNode:
        """读取定义及快照。TODO：核验作用域与快照来源。"""
        ...

    async def list_result_blocks(
        self,
        *,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        execution_id: UUID | None = None,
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
        本接口不结束执行或释放写入权；不能用传入 artifacts 覆盖已存历史。
        物理约束、重建算法及事务实现留待评审。
        """
        ...

    async def initialize_action(self, *, action: ActionNode) -> ActionContext:
        """原子建立行动与唯一空 Ledger（revision=0）；重试不得重置账本。

        TODO：校验 Task / PlanVersion 存在、DAG 归属和 ledger_id 唯一绑定；
        拒绝新建请求携带伪造的执行快照。
        """
        ...

    async def start_execution(
        self, *, task_id: UUID, action_node_id: UUID
    ) -> ResultBlock:
        """首次执行或主动让出后的新轮次；创建 execution_id 和 ResultBlock。

        TODO：取得该行动唯一写入权；已有有效执行者时抛 ActionWriterConflict。
        复用原 Ledger；不在此接口接管崩溃执行。
        """
        ...

    async def resume_execution(
        self, *, task_id: UUID, execution_id: UUID
    ) -> ActionContext:
        """崩溃接管复用原 execution_id；先确认原执行者失效并核验 Checkpoint。

        TODO：重读 Ledger / Revision 和已完成记录，禁止重复执行已确认步骤。
        结果不明时核实，不凭 Checkpoint 认定业务成功；接管机制待实现。
        已 YIELDED / COMPLETED 的轮次不可经此接口重新开放。
        """
        ...

    async def finish_execution(
        self,
        *,
        result: ResultBlock,
        reason: Literal["YIELDED", "COMPLETED"],
        expected_latest_execution_id: UUID | None,
    ) -> None:
        """原子结束本轮、验收结果、更新快照并释放写入权；不删除 Ledger。

        YIELDED 是主动让出，后续开启新轮次；与业务 UNKNOWN 等状态独立。
        TODO：复用 accept_result 的验收规则，保留 Artifact 历史。
        reason 为本次结束意图；result.end_reason 已给定但不一致时拒绝。
        重复结束只能确认已保存的同一结束结果，不能改写已结束轮次。
        """
        ...

    async def read_context(
        self, *, task_id: UUID, action_node_id: UUID, since_revision: int | None = None
    ) -> ActionContext:
        """读取最新 Ledger、必要结果及指定版本之后的 Diff；核验访问权限。"""
        ...

    async def update_ledger(self, *, update: LedgerUpdate) -> ActionLedger:
        """同事务核对 expected_revision，保存完整快照并追加 Diff + Revision。

        TODO：冲突抛 LedgerRevisionConflict，不写任何部分结果；由 Agent 重读
        后决定语义合并。成功仅递增一次，身份和时间由 Runtime 记录。
        """
        ...

    async def list_artifacts(
        self, *, task_id: UUID, action_node_id: UUID, execution_id: UUID | None = None
    ) -> list[Artifact]:
        """按任务、行动及可选执行轮次查询产物，保留来源与历史引用。"""
        ...
