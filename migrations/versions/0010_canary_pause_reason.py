"""Record trusted reason and safety holds for the Sandbox canary."""

import sqlalchemy as sa
from alembic import op

revision = "0010_canary_pause_reason"
down_revision = "0009_diagnostic_canary"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "diagnostic_canary",
        sa.Column(
            "pause_reason", sa.String(24), server_default="UNKNOWN", nullable=False
        ),
        schema="sandbox",
    )
    op.create_check_constraint(
        "diagnostic_canary_pause_reason",
        "diagnostic_canary",
        "pause_reason IN ('UNKNOWN', 'FAULT_INJECTION', 'COMPENSATION', 'NONE', "
        "'MAINTENANCE_LOCK', 'OPERATOR_PAUSE', 'SAFETY_DISABLED')",
        schema="sandbox",
    )


def downgrade():
    raise RuntimeError("Use a forward migration to preserve Sandbox safety state")
