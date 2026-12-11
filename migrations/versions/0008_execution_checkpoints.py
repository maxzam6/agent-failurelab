"""Persistent PostgreSQL checkpoints for Repair execution lifecycle and recovery."""

from alembic import op

revision = "0008_execution_checkpoints"
down_revision = "0007_runtime_clock"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE runtime.execution_checkpoints (
            checkpoint_id uuid PRIMARY KEY,
            task_id uuid NOT NULL REFERENCES runtime.tasks(task_id) ON DELETE RESTRICT,
            plan_version_id uuid NOT NULL REFERENCES runtime.plan_versions(plan_version_id) ON DELETE RESTRICT,
            action_node_id uuid NOT NULL REFERENCES runtime.action_nodes(action_node_id) ON DELETE RESTRICT,
            investigation_execution_id uuid NOT NULL,
            stage text NOT NULL CHECK (stage IN (
                'PREPARED',
                'HUMAN_APPROVED',
                'GRANTED',
                'PERMIT_VALIDATED',
                'DISPATCH_READY',
                'EXECUTION_PENDING',
                'EXECUTING',
                'EXECUTION_RECEIPT_RECORDED',
                'VERIFICATION_PENDING',
                'VERIFIED',
                'RETRY_PENDING',
                'RECOVERY_PENDING',
                'UNKNOWN_OUTCOME',
                'BLOCKED',
                'FAILED',
                'MANUAL_ESCALATION'
            )),
            execution_position text NOT NULL,
            version integer NOT NULL DEFAULT 0 CHECK (version >= 0),
            proposal_id uuid,
            proposal_version text,
            grant_id uuid,
            permit_id uuid,
            execution_id uuid,
            attempt_id uuid,
            capture_artifact_id uuid,
            capture_digest text,
            operation_fingerprint text NOT NULL,
            ledger_revision integer NOT NULL CHECK (ledger_revision >= 0),
            evidence_refs jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(evidence_refs) = 'array'),
            receipt_id uuid,
            verification_id uuid,
            retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
            last_transition_id uuid,
            last_reason text,
            lease_owner text,
            lease_token uuid,
            lease_generation integer NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
            lease_expires_at timestamptz,
            created_at timestamptz NOT NULL,
            updated_at timestamptz NOT NULL,
            UNIQUE (task_id, action_node_id, proposal_id),
            CHECK (
                (lease_owner IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL)
                OR (lease_owner IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
            )
        )
    """)
    op.execute("""
        CREATE INDEX ix_execution_checkpoints_task_stage
        ON runtime.execution_checkpoints (task_id, stage, updated_at)
    """)


def downgrade():
    raise RuntimeError(
        "Use a reviewed forward migration to preserve execution checkpoint history"
    )
