"""Cluster-wide time watermark and append-only clock observations."""

from alembic import op

revision = "0007_runtime_clock"
down_revision = "0006_runtime_permissions"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE runtime.clock_state (
            id integer PRIMARY KEY CHECK (id = 1),
            watermark timestamptz,
            health text NOT NULL CHECK (health IN ('HEALTHY','DEGRADED','UNTRUSTED')),
            epoch bigint NOT NULL CHECK (epoch >= 0),
            pending jsonb
        )
    """)
    op.execute("INSERT INTO runtime.clock_state VALUES (1, NULL, 'HEALTHY', 0, NULL)")
    op.execute("""
        CREATE TABLE runtime.clock_events (
            id uuid PRIMARY KEY,
            sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE NOT NULL,
            observation jsonb NOT NULL
        )
    """)
    op.execute("""
        CREATE TRIGGER immutable_clock_events BEFORE UPDATE OR DELETE ON runtime.clock_events
        FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change()
    """)


def downgrade():
    raise RuntimeError("Use a reviewed forward migration to preserve clock history")
