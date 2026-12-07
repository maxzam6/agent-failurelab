"""Add the Sandbox's read-only observation relations."""

from alembic import op

revision = "0003_sandbox_observations"
down_revision = "0002_draft_dependency_delete"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE SCHEMA sandbox
    """)
    op.execute("""
        CREATE TABLE sandbox.queue_partitions (
        topic VARCHAR(100) NOT NULL,
        partition INTEGER NOT NULL,
        high_watermark BIGINT NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (topic, partition),
        CONSTRAINT partitions_number_nonnegative CHECK (partition >= 0),
        CONSTRAINT partitions_watermark_nonnegative CHECK (high_watermark >= 0)
        )
    """)
    op.execute("""
        CREATE TABLE sandbox.services (
        service_id VARCHAR(100) NOT NULL,
        health VARCHAR(24) NOT NULL,
        health_updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
        current_deployment_id VARCHAR(100),
        generation BIGINT NOT NULL,
        projection_offset BIGINT,
        projection_updated_at TIMESTAMP WITH TIME ZONE,
        PRIMARY KEY (service_id),
        CONSTRAINT services_generation_nonnegative CHECK (generation >= 0),
        CONSTRAINT services_projection_nonnegative CHECK (projection_offset >= 0)
        )
    """)
    op.execute("""
        CREATE TABLE sandbox.alerts (
        alert_id VARCHAR(100) NOT NULL,
        service_id VARCHAR(100) NOT NULL,
        rule VARCHAR(80) NOT NULL,
        severity VARCHAR(24) NOT NULL,
        status VARCHAR(24) NOT NULL,
        triggered_at TIMESTAMP WITH TIME ZONE NOT NULL,
        resolved_at TIMESTAMP WITH TIME ZONE,
        PRIMARY KEY (alert_id),
        FOREIGN KEY(service_id) REFERENCES sandbox.services (service_id)
        )
    """)
    op.execute("""
        CREATE INDEX alerts_by_service_status_time ON sandbox.alerts (service_id, status, triggered_at, alert_id)
    """)
    op.execute("""
        CREATE INDEX alerts_by_status_time ON sandbox.alerts (status, triggered_at, alert_id)
    """)
    op.execute("""
        CREATE TABLE sandbox.consumer_offsets (
        consumer_group_id VARCHAR(100) NOT NULL,
        topic VARCHAR(100) NOT NULL,
        partition INTEGER NOT NULL,
        service_id VARCHAR(100) NOT NULL,
        committed_offset BIGINT,
        updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (consumer_group_id, topic, partition),
        CONSTRAINT offsets_partition_fk FOREIGN KEY(topic, partition) REFERENCES sandbox.queue_partitions (topic, partition),
        CONSTRAINT offsets_position_nonnegative CHECK (committed_offset >= 0),
        FOREIGN KEY(service_id) REFERENCES sandbox.services (service_id)
        )
    """)
    op.execute("""
        CREATE INDEX offsets_by_service ON sandbox.consumer_offsets (service_id)
    """)
    op.execute("""
        CREATE TABLE sandbox.deployments (
        deployment_id VARCHAR(100) NOT NULL,
        service_id VARCHAR(100) NOT NULL,
        version VARCHAR(40) NOT NULL,
        status VARCHAR(24) NOT NULL,
        deployed_at TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (deployment_id),
        CONSTRAINT deployments_service_identity UNIQUE (service_id, deployment_id),
        FOREIGN KEY(service_id) REFERENCES sandbox.services (service_id)
        )
    """)
    op.execute("""
        CREATE INDEX deployments_by_service_time ON sandbox.deployments (service_id, deployed_at, deployment_id)
    """)
    op.execute("""
        CREATE TABLE sandbox.service_dependencies (
        service_id VARCHAR(100) NOT NULL,
        depends_on_service_id VARCHAR(100) NOT NULL,
        relation VARCHAR(40) NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (service_id, depends_on_service_id),
        CONSTRAINT dependencies_no_self CHECK (service_id <> depends_on_service_id),
        FOREIGN KEY(service_id) REFERENCES sandbox.services (service_id),
        FOREIGN KEY(depends_on_service_id) REFERENCES sandbox.services (service_id)
        )
    """)
    op.execute("""
        CREATE INDEX dependencies_by_target ON sandbox.service_dependencies (depends_on_service_id)
    """)
    op.execute("""
        CREATE TABLE sandbox.service_logs (
        log_id VARCHAR(100) NOT NULL,
        service_id VARCHAR(100) NOT NULL,
        deployment_id VARCHAR(100),
        occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
        level VARCHAR(20) NOT NULL,
        error_code VARCHAR(80),
        message TEXT NOT NULL,
        PRIMARY KEY (log_id),
        CONSTRAINT logs_deployment_fk FOREIGN KEY(service_id, deployment_id) REFERENCES sandbox.deployments (service_id, deployment_id),
        FOREIGN KEY(service_id) REFERENCES sandbox.services (service_id)
        )
    """)
    op.execute("""
        CREATE INDEX logs_by_service_time ON sandbox.service_logs (service_id, occurred_at, log_id)
    """)
    op.execute("""
        ALTER TABLE sandbox.services ADD CONSTRAINT services_current_deployment_fk FOREIGN KEY(service_id, current_deployment_id) REFERENCES sandbox.deployments (service_id, deployment_id)
    """)


def downgrade() -> None:
    raise RuntimeError("Use a reviewed forward migration for the Sandbox schema")
