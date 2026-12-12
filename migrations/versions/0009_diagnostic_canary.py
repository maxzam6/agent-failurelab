"""Persist the isolated diagnostic canary and its collection switch."""

import sqlalchemy as sa
from alembic import op

revision = "0009_diagnostic_canary"
down_revision = "0008_execution_checkpoints"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "diagnostic_canary",
        sa.Column("singleton", sa.Integer(), primary_key=True),
        sa.Column("collection_enabled", sa.Boolean(), nullable=False),
        sa.Column("generation", sa.BigInteger(), nullable=False),
        sa.CheckConstraint(
            "singleton = 1 AND generation >= 0", name="diagnostic_canary_valid"
        ),
        schema="sandbox",
    )
    op.create_table(
        "diagnostic_canary_samples",
        sa.Column("sample_id", sa.Uuid(), primary_key=True),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        schema="sandbox",
    )


def downgrade():
    raise RuntimeError("Use a forward migration to preserve Sandbox audit history")
