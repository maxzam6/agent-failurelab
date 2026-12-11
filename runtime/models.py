"""SQLAlchemy 映射；业务事务在 service 中管理。"""

from datetime import datetime
from uuid import UUID

from pydantic import JsonValue
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class ClockStateRow(Base):
    __tablename__ = "clock_state"
    __table_args__ = (
        CheckConstraint("id = 1"),
        CheckConstraint("health IN ('HEALTHY','DEGRADED','UNTRUSTED')"),
        CheckConstraint("epoch >= 0"),
        {"schema": "runtime"},
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    watermark: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    health: Mapped[str] = mapped_column(Text)
    epoch: Mapped[int] = mapped_column(BigInteger)
    pending: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))


class ClockEventRow(Base):
    __tablename__ = "clock_events"
    __table_args__ = ({"schema": "runtime"},)
    id: Mapped[UUID] = mapped_column(primary_key=True)
    sequence: Mapped[int] = mapped_column(
        BigInteger, Identity(always=True), unique=True
    )
    observation: Mapped[dict] = mapped_column(JSONB)


def uid() -> PGUUID:
    return PGUUID(as_uuid=True)


class TaskRow(Base):
    __tablename__ = "tasks"
    __table_args__ = ({"schema": "runtime"},)
    task_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    requested_by: Mapped[str] = mapped_column(Text)
    objective: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )


class PlanRow(Base):
    __tablename__ = "plan_versions"
    __table_args__ = (
        UniqueConstraint("task_id", "version_no"),
        CheckConstraint("version_no > 0"),
        CheckConstraint("status IN ('DRAFT','ACTIVE','SUPERSEDED')"),
        Index(
            "uq_active_plan",
            "task_id",
            unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
        {"schema": "runtime"},
    )
    plan_version_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    task_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.tasks.task_id", ondelete="RESTRICT")
    )
    version_no: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(Text, server_default="DRAFT")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )


class ActionRow(Base):
    __tablename__ = "action_nodes"
    __table_args__ = (
        UniqueConstraint("plan_version_id", "action_node_id"),
        CheckConstraint(
            "current_status_snapshot IN ('READY','RUNNING','PAUSED','SUCCEEDED','FAILED','UNKNOWN','BLOCKED')"
        ),
        CheckConstraint("lease_generation >= 0"),
        CheckConstraint(
            "(active_execution_id IS NULL AND writer_token IS NULL AND lease_expires_at IS NULL) OR (active_execution_id IS NOT NULL AND writer_token IS NOT NULL AND lease_expires_at IS NOT NULL)"
        ),
        ForeignKeyConstraint(
            ["action_node_id", "active_execution_id"],
            [
                "runtime.result_blocks.action_node_id",
                "runtime.result_blocks.execution_id",
            ],
            use_alter=True,
            name="fk_active_execution",
        ),
        ForeignKeyConstraint(
            ["action_node_id", "latest_execution_id"],
            [
                "runtime.result_blocks.action_node_id",
                "runtime.result_blocks.execution_id",
            ],
            use_alter=True,
            name="fk_latest_execution",
        ),
        {"schema": "runtime"},
    )
    action_node_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    plan_version_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.plan_versions.plan_version_id", ondelete="RESTRICT")
    )
    action_type: Mapped[str] = mapped_column(Text)
    goal: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text)
    required_state: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)
    preconditions: Mapped[list[JsonValue]] = mapped_column(JSONB)
    declared_effects: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)
    current_status_snapshot: Mapped[str] = mapped_column(Text, server_default="READY")
    latest_execution_id: Mapped[UUID | None] = mapped_column(uid())
    snapshot_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    status_summary: Mapped[str | None] = mapped_column(Text)
    active_execution_id: Mapped[UUID | None] = mapped_column(uid())
    writer_token: Mapped[UUID | None] = mapped_column(uid())
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_generation: Mapped[int] = mapped_column(Integer, server_default="0")


class DependencyRow(Base):
    __tablename__ = "action_node_dependencies"
    __table_args__ = (
        ForeignKeyConstraint(
            ["plan_version_id", "action_node_id"],
            [
                "runtime.action_nodes.plan_version_id",
                "runtime.action_nodes.action_node_id",
            ],
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["plan_version_id", "depends_on_id"],
            [
                "runtime.action_nodes.plan_version_id",
                "runtime.action_nodes.action_node_id",
            ],
            ondelete="RESTRICT",
        ),
        CheckConstraint("action_node_id <> depends_on_id"),
        Index("ix_dependency_predecessor", "plan_version_id", "depends_on_id"),
        {"schema": "runtime"},
    )
    plan_version_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    action_node_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    depends_on_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)


class LedgerRow(Base):
    __tablename__ = "action_ledgers"
    __table_args__ = (
        CheckConstraint("revision >= 0"),
        CheckConstraint("jsonb_typeof(items) = 'array'"),
        {"schema": "runtime"},
    )
    action_node_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.action_nodes.action_node_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    revision: Mapped[int] = mapped_column(Integer, server_default="0")
    items: Mapped[list[dict[str, JsonValue]]] = mapped_column(
        JSONB, server_default=text("'[]'::jsonb")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )


class ResultRow(Base):
    __tablename__ = "result_blocks"
    __table_args__ = (
        UniqueConstraint("action_node_id", "execution_no"),
        UniqueConstraint("action_node_id", "execution_id"),
        CheckConstraint("execution_no > 0"),
        CheckConstraint(
            "execution_status IN ('RUNNING','SUCCEEDED','FAILED','UNKNOWN')"
        ),
        CheckConstraint(
            "(completed_at IS NULL AND end_reason IS NULL AND execution_status = 'RUNNING') OR (completed_at IS NOT NULL AND end_reason IS NOT NULL AND end_reason IN ('YIELDED','COMPLETED') AND execution_status <> 'RUNNING')"
        ),
        CheckConstraint("completed_at IS NULL OR completed_at >= started_at"),
        Index(
            "uq_unfinished_execution",
            "action_node_id",
            unique=True,
            postgresql_where=text("completed_at IS NULL"),
        ),
        {"schema": "runtime"},
    )
    execution_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    action_node_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.action_nodes.action_node_id", ondelete="RESTRICT")
    )
    execution_no: Mapped[int] = mapped_column(Integer)
    execution_status: Mapped[str] = mapped_column(Text, server_default="RUNNING")
    input_refs: Mapped[list[str]] = mapped_column(
        JSONB, server_default=text("'[]'::jsonb")
    )
    output_refs: Mapped[list[str]] = mapped_column(
        JSONB, server_default=text("'[]'::jsonb")
    )
    observed_effects: Mapped[dict[str, JsonValue]] = mapped_column(
        JSONB, server_default=text("'{}'::jsonb")
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    end_reason: Mapped[str | None] = mapped_column(Text)
    status_summary: Mapped[str | None] = mapped_column(Text)


class RevisionRow(Base):
    __tablename__ = "ledger_revisions"
    __table_args__ = (
        UniqueConstraint("update_id"),
        CheckConstraint("revision = base_revision + 1 AND base_revision >= 0"),
        ForeignKeyConstraint(
            ["action_node_id", "execution_id"],
            [
                "runtime.result_blocks.action_node_id",
                "runtime.result_blocks.execution_id",
            ],
            ondelete="RESTRICT",
        ),
        {"schema": "runtime"},
    )
    action_node_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.action_ledgers.action_node_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    update_id: Mapped[UUID] = mapped_column(uid())
    execution_id: Mapped[UUID] = mapped_column(uid())
    base_revision: Mapped[int] = mapped_column(Integer)
    request_payload: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)
    diff: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)
    items: Mapped[list[dict[str, JsonValue]]] = mapped_column(JSONB)
    modified_by: Mapped[str] = mapped_column(Text)
    artifact_refs: Mapped[list[str]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )


class ArtifactRow(Base):
    __tablename__ = "artifacts"
    __table_args__ = (
        CheckConstraint(
            "artifact_type IN ('TOOL_INVOCATION','OBSERVATION','EVIDENCE','HYPOTHESIS','INFERENCE','DECISION','CONCLUSION','OTHER')"
        ),
        CheckConstraint(
            "producer_kind IN ('AGENT','TOOL','RUNTIME','EXTERNAL_SYSTEM')"
        ),
        CheckConstraint("jsonb_typeof(\"references\") = 'array'"),
        Index(
            "ix_artifacts_execution_time", "execution_id", "created_at", "artifact_id"
        ),
        {"schema": "runtime"},
    )
    artifact_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    execution_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.result_blocks.execution_id", ondelete="RESTRICT")
    )
    artifact_type: Mapped[str] = mapped_column(Text)
    source: Mapped[str] = mapped_column(Text)
    producer_id: Mapped[str] = mapped_column(Text)
    producer_kind: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )
    content: Mapped[JsonValue] = mapped_column(JSONB, nullable=False)
    references: Mapped[list[str]] = mapped_column(JSONB)
    supersedes_artifact_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("runtime.artifacts.artifact_id", ondelete="RESTRICT")
    )


class PermissionStateRow(Base):
    __tablename__ = "permission_states"
    __table_args__ = ({"schema": "runtime"},)
    task_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.tasks.task_id", ondelete="RESTRICT"), primary_key=True
    )
    state: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)


class PermissionEventRow(Base):
    __tablename__ = "permission_events"
    __table_args__ = (
        UniqueConstraint("task_id", "sequence"),
        {"schema": "runtime"},
    )
    event_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    task_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.tasks.task_id", ondelete="RESTRICT")
    )
    sequence: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(Text)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    data: Mapped[dict[str, JsonValue]] = mapped_column(JSONB)


class ExecutionCheckpointRow(Base):
    __tablename__ = "execution_checkpoints"
    __table_args__ = (
        UniqueConstraint("task_id", "action_node_id", "proposal_id"),
        CheckConstraint(
            "stage IN ('PREPARED','HUMAN_APPROVED','GRANTED','PERMIT_VALIDATED',"
            "'DISPATCH_READY','EXECUTION_PENDING','EXECUTING',"
            "'EXECUTION_RECEIPT_RECORDED','VERIFICATION_PENDING','VERIFIED',"
            "'RETRY_PENDING','RECOVERY_PENDING','UNKNOWN_OUTCOME',"
            "'BLOCKED','FAILED','MANUAL_ESCALATION')"
        ),
        CheckConstraint("version >= 0"),
        CheckConstraint("ledger_revision >= 0"),
        CheckConstraint("jsonb_typeof(evidence_refs) = 'array'"),
        CheckConstraint("retry_count >= 0"),
        CheckConstraint("lease_generation >= 0"),
        CheckConstraint(
            "(lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL) "
            "OR (lease_owner IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)"
        ),
        Index("ix_execution_checkpoints_task_stage", "task_id", "stage", "updated_at"),
        {"schema": "runtime"},
    )
    checkpoint_id: Mapped[UUID] = mapped_column(uid(), primary_key=True)
    task_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.tasks.task_id", ondelete="RESTRICT")
    )
    plan_version_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.plan_versions.plan_version_id", ondelete="RESTRICT")
    )
    action_node_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.action_nodes.action_node_id", ondelete="RESTRICT")
    )
    investigation_execution_id: Mapped[UUID] = mapped_column(uid())
    stage: Mapped[str] = mapped_column(Text)
    execution_position: Mapped[str] = mapped_column(Text)
    version: Mapped[int] = mapped_column(Integer, server_default="0")
    proposal_id: Mapped[UUID | None] = mapped_column(uid())
    proposal_version: Mapped[str | None] = mapped_column(Text)
    grant_id: Mapped[UUID | None] = mapped_column(uid())
    permit_id: Mapped[UUID | None] = mapped_column(uid())
    execution_id: Mapped[UUID | None] = mapped_column(uid())
    attempt_id: Mapped[UUID | None] = mapped_column(uid())
    capture_artifact_id: Mapped[UUID | None] = mapped_column(uid())
    capture_digest: Mapped[str | None] = mapped_column(Text)
    operation_fingerprint: Mapped[str] = mapped_column(Text)
    ledger_revision: Mapped[int] = mapped_column(Integer)
    evidence_refs: Mapped[list[str]] = mapped_column(
        JSONB, server_default=text("'[]'::jsonb")
    )
    receipt_id: Mapped[UUID | None] = mapped_column(uid())
    verification_id: Mapped[UUID | None] = mapped_column(uid())
    retry_count: Mapped[int] = mapped_column(Integer, server_default="0")
    last_transition_id: Mapped[UUID | None] = mapped_column(uid())
    last_reason: Mapped[str | None] = mapped_column(Text)
    lease_owner: Mapped[str | None] = mapped_column(Text)
    lease_token: Mapped[UUID | None] = mapped_column(uid())
    lease_generation: Mapped[int] = mapped_column(Integer, server_default="0")
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
