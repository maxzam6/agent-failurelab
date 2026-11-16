"""Allow dependency deletion only while the owning plan is a draft."""

from alembic import op

revision = "0002_draft_dependency_delete"
down_revision = "0001_runtime"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION runtime.guard_dependency_delete() RETURNS trigger
        LANGUAGE plpgsql AS $$
        DECLARE plan_status text;
        BEGIN
            SELECT status INTO plan_status FROM runtime.plan_versions
            WHERE plan_version_id = OLD.plan_version_id FOR UPDATE;
            IF plan_status IS DISTINCT FROM 'DRAFT' THEN
                RAISE EXCEPTION 'published dependencies immutable' USING ERRCODE = '23514';
            END IF;
            RETURN OLD;
        END;
        $$;
        DROP TRIGGER preserve_dependencies ON runtime.action_node_dependencies;
        CREATE TRIGGER preserve_dependencies BEFORE DELETE ON runtime.action_node_dependencies
        FOR EACH ROW EXECUTE FUNCTION runtime.guard_dependency_delete();
    """)


def downgrade() -> None:
    raise RuntimeError(
        "Use a reviewed forward migration to change the dependency policy"
    )
