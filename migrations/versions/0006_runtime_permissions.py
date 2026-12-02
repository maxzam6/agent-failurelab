"""Persist Stage 2.2 boundaries, challenges, grants and append-only audit records."""

from alembic import op

revision = "0006_runtime_permissions"
down_revision = "0005_sandbox_change_events"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE runtime.permission_states (
            task_id uuid PRIMARY KEY REFERENCES runtime.tasks(task_id) ON DELETE RESTRICT,
            state jsonb NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE runtime.permission_events (
            event_id uuid PRIMARY KEY,
            task_id uuid NOT NULL REFERENCES runtime.tasks(task_id) ON DELETE RESTRICT,
            sequence integer NOT NULL,
            kind text NOT NULL,
            occurred_at timestamptz NOT NULL,
            data jsonb NOT NULL,
            UNIQUE (task_id, sequence)
        )
    """)
    op.execute("""
        CREATE TRIGGER immutable_permission_events BEFORE UPDATE OR DELETE ON runtime.permission_events
        FOR EACH ROW EXECUTE FUNCTION runtime.reject_history_change()
    """)


def downgrade():
    raise RuntimeError(
        "Use a reviewed forward migration to preserve authorization history"
    )
