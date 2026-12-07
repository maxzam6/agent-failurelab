"""Runtime 领域类型与异步服务协议；持久化标识与 Task 009 八表一致。"""

from datetime import datetime
from typing import Literal, Protocol
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from runtime.repair_claims import ClaimAuditEvent

ActionStatus = Literal[
    "READY", "RUNNING", "PAUSED", "SUCCEEDED", "FAILED", "UNKNOWN", "BLOCKED"
]
ExecutionStatus = Literal["RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"]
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


class Record(BaseModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")


class Artifact(Record):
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


class ResultBlock(Record):
    execution_id: UUID
    action_node_id: UUID
    execution_no: int
    execution_status: ExecutionStatus
    input_refs: list[str]
    output_refs: list[str]
    observed_effects: dict[str, JsonValue]
    started_at: datetime
    completed_at: datetime | None
    end_reason: Literal["YIELDED", "COMPLETED"] | None
    status_summary: str | None


class ActionDefinition(Record):
    action_node_id: UUID
    plan_version_id: UUID
    action_type: str
    goal: str
    description: str
    required_state: dict[str, JsonValue]
    preconditions: list[JsonValue]
    declared_effects: dict[str, JsonValue]


class ActionNode(ActionDefinition):
    current_status_snapshot: ActionStatus
    latest_execution_id: UUID | None
    snapshot_updated_at: datetime | None
    status_summary: str | None


class LedgerItem(Record):
    item_id: UUID
    question: str
    status: str
    finding: str
    artifact_refs: list[UUID]
    priority: Literal["CORE", "FOLLOW_UP"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ActionLedger(Record):
    action_node_id: UUID
    revision: int = Field(ge=0, strict=True)
    items: list[LedgerItem]
    updated_at: datetime


class LedgerRevision(Record):
    action_node_id: UUID
    execution_id: UUID
    update_id: UUID
    base_revision: int = Field(ge=0, strict=True)
    revision: int = Field(gt=0, strict=True)
    diff: dict[str, JsonValue]
    modified_by: str
    artifact_refs: list[UUID]
    created_at: datetime


class LedgerUpdate(Record):
    """完整候选 items；Runtime 按 item_id 计算结构 Diff，不做语义合并。"""

    action_node_id: UUID
    execution_id: UUID
    update_id: UUID
    expected_revision: int = Field(ge=0, strict=True)
    items: list[LedgerItem]
    artifact_refs: list[UUID]


class WriterLease(Record):
    """仅供 Runtime/Gateway 的调用上下文，不放入 Agent State 或 LLM 输入。"""

    action_node_id: UUID
    execution_id: UUID
    writer_token: UUID
    lease_generation: int
    lease_expires_at: datetime


class Completion(Record):
    execution_status: Literal["SUCCEEDED", "FAILED", "UNKNOWN"]
    end_reason: Literal["YIELDED", "COMPLETED"]
    output_refs: list[str] = Field(default_factory=list)
    observed_effects: dict[str, JsonValue] = Field(default_factory=dict)
    status_summary: str = ""


class LedgerRevisionConflict(Exception):
    """版本冲突；调用者必须重读并决定合并。"""


class ActionWriterConflict(Exception):
    """无效、过期或被接管的写入者。"""


class IdempotencyConflict(Exception):
    """同一 update_id 对应不同请求。"""


class InvalidTransition(Exception):
    """非法计划或执行状态迁移。"""


class ReferenceError(Exception):
    """引用不存在或跨任务。"""


class LedgerMissingError(Exception):
    """An existing action has no required Ledger row."""


class WorkerCleanupTimeout(Exception):
    """A cancelled wait ended before its database Worker could be joined."""


class ActionContext(Record):
    action: ActionNode
    ledger: ActionLedger
    result_blocks: list[ResultBlock]
    ledger_revisions: list[LedgerRevision]


class RepairSource(Record):
    """Read-only, task-scoped view of an Investigation execution for Prepare."""

    action: ActionNode
    ledger: ActionLedger
    execution: ResultBlock | None
    artifacts: list[Artifact]
    invalid_artifact_ids: set[UUID]
    claim_receipts: list[ClaimAuditEvent] = Field(default_factory=list)
    claim_adjudications: list[ClaimAuditEvent] = Field(default_factory=list)


class ResultStore(Protocol):
    async def get_task_objective(self, *, task_id: UUID) -> str: ...

    async def initialize_action(self, *, action: ActionDefinition) -> ActionContext: ...
    async def start_execution(
        self, *, task_id: UUID, action_node_id: UUID
    ) -> WriterLease: ...
    async def resume_execution(
        self, *, task_id: UUID, execution_id: UUID
    ) -> WriterLease: ...
    async def renew_lease(self, *, lease: WriterLease) -> WriterLease: ...
    async def update_ledger(
        self, *, update: LedgerUpdate, lease: WriterLease
    ) -> ActionLedger: ...
    async def append_artifact(
        self, *, artifact: Artifact, lease: WriterLease
    ) -> Artifact: ...
    async def finish_execution(
        self, *, lease: WriterLease, completion: Completion
    ) -> ResultBlock: ...
    async def accept_result(
        self, *, lease: WriterLease, completion: Completion
    ) -> ResultBlock: ...
    async def rebuild_snapshot(
        self, *, task_id: UUID, action_node_id: UUID
    ) -> ActionNode: ...
    async def read_context(
        self, *, task_id: UUID, action_node_id: UUID, since_revision: int | None = None
    ) -> ActionContext: ...
    async def get_action_node(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionNode: ...
    async def read_ledger(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionLedger: ...
    async def list_result_blocks(
        self,
        *,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        execution_id: UUID | None = None,
        limit: int | None = None,
    ) -> list[ResultBlock]: ...
    async def list_artifacts(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        execution_id: UUID | None = None,
        artifact_ids: tuple[UUID, ...] | None = None,
        valid_only: bool = False,
    ) -> list[Artifact]: ...
