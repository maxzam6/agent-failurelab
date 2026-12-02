"""Add the Sandbox change stream and its transactional cursor."""

from alembic import op

revision = "0005_sandbox_change_events"
down_revision = "0004_sandbox_operations"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE sandbox.change_event_counter (
            singleton integer PRIMARY KEY,
            last_sequence bigint NOT NULL,
            CONSTRAINT change_event_counter_valid CHECK (singleton = 1 AND last_sequence >= 0)
        )
    """)
    op.execute("INSERT INTO sandbox.change_event_counter VALUES (1, 0)")
    op.execute("""
        CREATE TABLE sandbox.change_events (
            sequence bigint PRIMARY KEY,
            event_id uuid NOT NULL UNIQUE,
            event_type varchar(40) NOT NULL,
            resource_type varchar(40) NOT NULL,
            resource_id varchar(160) NOT NULL,
            operation_id uuid REFERENCES sandbox.operations (operation_id),
            attempt_id uuid,
            causation_id uuid REFERENCES sandbox.change_events (event_id),
            source varchar(40) NOT NULL,
            before_state jsonb NOT NULL,
            after_state jsonb NOT NULL,
            changed_fields jsonb NOT NULL,
            occurred_at timestamptz NOT NULL,
            schema_version integer NOT NULL
        )
    """)
    op.execute("""
        CREATE INDEX change_events_by_resource
        ON sandbox.change_events (resource_type, resource_id, sequence)
    """)
    op.execute("""
        CREATE FUNCTION sandbox.reject_change_event_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            RAISE EXCEPTION 'Sandbox Change Event history is append-only';
        END; $$
    """)
    op.execute("""
        CREATE TRIGGER preserve_change_events BEFORE UPDATE OR DELETE ON sandbox.change_events
        FOR EACH ROW EXECUTE FUNCTION sandbox.reject_change_event_mutation()
    """)


def downgrade() -> None:
    raise RuntimeError("Use a reviewed forward migration to preserve Sandbox events")
