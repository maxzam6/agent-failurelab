"""M1 Runtime 八表；固定 SQL 快照，不从可变 ORM 建表。"""

from pathlib import Path

from alembic import op

revision = "0001_runtime"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(Path(__file__).with_suffix(".sql").read_text(encoding="utf-8"))


def downgrade() -> None:
    raise RuntimeError("历史账本不支持破坏性降级；使用经评审的前向迁移")
