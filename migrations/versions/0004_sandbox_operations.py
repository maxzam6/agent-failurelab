"""Persist isolated Sandbox fixture identity and authoritative operation results."""

from alembic import op

revision = "0004_sandbox_operations"
down_revision = "0003_sandbox_observations"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE sandbox.stage1_fixture (
            singleton integer PRIMARY KEY,
            environment_id varchar(100) NOT NULL,
            scenario varchar(32) NOT NULL,
            simulated_at timestamptz NOT NULL,
            CONSTRAINT stage1_one_fixture CHECK (singleton = 1)
        )
    """)
    op.execute("""
        CREATE TABLE sandbox.operations (
            operation_id uuid PRIMARY KEY,
            idempotency_key varchar(100) NOT NULL UNIQUE,
            payload_hash varchar(64) NOT NULL,
            request jsonb NOT NULL,
            deadline timestamptz NOT NULL,
            accepted_at timestamptz NOT NULL,
            state varchar(24) NOT NULL,
            receipt jsonb,
            CONSTRAINT operation_valid_state CHECK (
                (state = 'RESERVED' AND receipt IS NULL) OR
                (state IN ('COMMITTED', 'CLOSED_NO_EFFECT') AND receipt IS NOT NULL)
            )
        )
    """)
    op.execute("""
        CREATE FUNCTION sandbox.guard_operation() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'Sandbox operation history is immutable';
            END IF;
            IF OLD.state <> 'RESERVED'
                OR NEW.state = 'RESERVED'
                OR (to_jsonb(OLD) - 'state' - 'receipt')
                    <> (to_jsonb(NEW) - 'state' - 'receipt') THEN
                RAISE EXCEPTION 'Invalid Sandbox operation transition';
            END IF;
            RETURN NEW;
        END;
        $$
    """)
    op.execute("""
        CREATE TRIGGER operation_history BEFORE UPDATE OR DELETE ON sandbox.operations
        FOR EACH ROW EXECUTE FUNCTION sandbox.guard_operation()
    """)


def downgrade() -> None:
    raise RuntimeError("Use a reviewed forward migration to preserve Sandbox receipts")
