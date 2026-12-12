"""PostgreSQL relations owned by the Exchange Infrastructure Sandbox."""

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData(schema="sandbox")
service_fk = "sandbox.services.service_id"
services = Table(
    "services",
    metadata,
    Column("service_id", String(100), primary_key=True),
    Column("health", String(24), nullable=False),
    Column("health_updated_at", DateTime(timezone=True), nullable=False),
    Column("current_deployment_id", String(100)),
    Column("generation", BigInteger, nullable=False),
    Column("projection_offset", BigInteger),
    Column("projection_updated_at", DateTime(timezone=True)),
    CheckConstraint("generation >= 0", name="services_generation_nonnegative"),
    CheckConstraint("projection_offset >= 0", name="services_projection_nonnegative"),
    ForeignKeyConstraint(
        ["service_id", "current_deployment_id"],
        ["sandbox.deployments.service_id", "sandbox.deployments.deployment_id"],
        name="services_current_deployment_fk",
        use_alter=True,
    ),
)
deployments = Table(
    "deployments",
    metadata,
    Column("deployment_id", String(100), primary_key=True),
    Column("service_id", ForeignKey(service_fk), nullable=False),
    Column("version", String(40), nullable=False),
    Column("status", String(24), nullable=False),
    Column("deployed_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint(
        "service_id", "deployment_id", name="deployments_service_identity"
    ),
    Index("deployments_by_service_time", "service_id", "deployed_at", "deployment_id"),
)
service_dependencies = Table(
    "service_dependencies",
    metadata,
    Column("service_id", ForeignKey(service_fk), primary_key=True),
    Column("depends_on_service_id", ForeignKey(service_fk), primary_key=True),
    Column("relation", String(40), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("service_id <> depends_on_service_id", name="dependencies_no_self"),
    Index("dependencies_by_target", "depends_on_service_id"),
)
alerts = Table(
    "alerts",
    metadata,
    Column("alert_id", String(100), primary_key=True),
    Column("service_id", ForeignKey(service_fk), nullable=False),
    Column("rule", String(80), nullable=False),
    Column("severity", String(24), nullable=False),
    Column("status", String(24), nullable=False),
    Column("triggered_at", DateTime(timezone=True), nullable=False),
    Column("resolved_at", DateTime(timezone=True)),
    Index(
        "alerts_by_service_status_time",
        "service_id",
        "status",
        "triggered_at",
        "alert_id",
    ),
    Index("alerts_by_status_time", "status", "triggered_at", "alert_id"),
)
service_logs = Table(
    "service_logs",
    metadata,
    Column("log_id", String(100), primary_key=True),
    Column("service_id", ForeignKey(service_fk), nullable=False),
    Column("deployment_id", String(100)),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("level", String(20), nullable=False),
    Column("error_code", String(80)),
    Column("message", Text, nullable=False),
    ForeignKeyConstraint(
        ["service_id", "deployment_id"],
        ["sandbox.deployments.service_id", "sandbox.deployments.deployment_id"],
        name="logs_deployment_fk",
    ),
    Index("logs_by_service_time", "service_id", "occurred_at", "log_id"),
)
queue_partitions = Table(
    "queue_partitions",
    metadata,
    Column("topic", String(100), primary_key=True),
    Column("partition", Integer, primary_key=True),
    Column("high_watermark", BigInteger, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("partition >= 0", name="partitions_number_nonnegative"),
    CheckConstraint("high_watermark >= 0", name="partitions_watermark_nonnegative"),
)
consumer_offsets = Table(
    "consumer_offsets",
    metadata,
    Column("consumer_group_id", String(100), primary_key=True),
    Column("topic", String(100), primary_key=True),
    Column("partition", Integer, primary_key=True),
    Column("service_id", ForeignKey(service_fk), nullable=False),
    Column("committed_offset", BigInteger),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    ForeignKeyConstraint(
        ["topic", "partition"],
        ["sandbox.queue_partitions.topic", "sandbox.queue_partitions.partition"],
        name="offsets_partition_fk",
    ),
    CheckConstraint("committed_offset >= 0", name="offsets_position_nonnegative"),
    Index("offsets_by_service", "service_id"),
)

sandbox_fixture = Table(
    "stage1_fixture",
    metadata,
    Column("singleton", Integer, primary_key=True),
    Column("environment_id", String(100), nullable=False),
    Column("scenario", String(32), nullable=False),
    Column("simulated_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("singleton = 1", name="stage1_one_fixture"),
)

operations = Table(
    "operations",
    metadata,
    Column("operation_id", Uuid, primary_key=True),
    Column("idempotency_key", String(100), nullable=False, unique=True),
    Column("payload_hash", String(64), nullable=False),
    Column("request", JSONB, nullable=False),
    Column("deadline", DateTime(timezone=True), nullable=False),
    Column("accepted_at", DateTime(timezone=True), nullable=False),
    Column("state", String(24), nullable=False),
    Column("receipt", JSONB),
    CheckConstraint(
        "(state = 'RESERVED' AND receipt IS NULL) OR "
        "(state IN ('COMMITTED', 'CLOSED_NO_EFFECT') AND receipt IS NOT NULL)",
        name="operation_valid_state",
    ),
)

change_event_counter = Table(
    "change_event_counter",
    metadata,
    Column("singleton", Integer, primary_key=True),
    Column("last_sequence", BigInteger, nullable=False),
    CheckConstraint(
        "singleton = 1 AND last_sequence >= 0", name="change_event_counter_valid"
    ),
)

change_events = Table(
    "change_events",
    metadata,
    Column("sequence", BigInteger, primary_key=True, autoincrement=False),
    Column("event_id", Uuid, nullable=False, unique=True),
    Column("event_type", String(40), nullable=False),
    Column("resource_type", String(40), nullable=False),
    Column("resource_id", String(160), nullable=False),
    Column("operation_id", Uuid, ForeignKey("sandbox.operations.operation_id")),
    Column("attempt_id", Uuid),
    Column("causation_id", Uuid, ForeignKey("sandbox.change_events.event_id")),
    Column("source", String(40), nullable=False),
    Column("before_state", JSONB, nullable=False),
    Column("after_state", JSONB, nullable=False),
    Column("changed_fields", JSONB, nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", Integer, nullable=False),
    Index("change_events_by_resource", "resource_type", "resource_id", "sequence"),
)


diagnostic_canary = Table(
    "diagnostic_canary",
    metadata,
    Column("singleton", Integer, primary_key=True),
    Column("collection_enabled", Boolean, nullable=False),
    Column("generation", BigInteger, nullable=False),
    Column("pause_reason", String(24), server_default="UNKNOWN", nullable=False),
    CheckConstraint(
        "pause_reason IN ('UNKNOWN', 'FAULT_INJECTION', 'COMPENSATION', 'NONE', "
        "'MAINTENANCE_LOCK', 'OPERATOR_PAUSE', 'SAFETY_DISABLED')",
        name="diagnostic_canary_pause_reason",
    ),
    CheckConstraint(
        "singleton = 1 AND generation >= 0", name="diagnostic_canary_valid"
    ),
)

diagnostic_canary_samples = Table(
    "diagnostic_canary_samples",
    metadata,
    Column("sample_id", Uuid, primary_key=True),
    Column("observed_at", DateTime(timezone=True), nullable=False),
)
