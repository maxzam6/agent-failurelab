"""仅加载正式 versions；迁移事务使用独立连接。"""

from alembic import context
from sqlalchemy import create_engine, text

from runtime.database import DatabaseSettings
from runtime.models import Base
from sandbox.models import metadata as sandbox_metadata

settings = DatabaseSettings.from_env()
if context.is_offline_mode():
    context.configure(
        url=settings.url,
        target_metadata=[Base.metadata, sandbox_metadata],
        literal_binds=True,
        include_schemas=True,
    )
    with context.begin_transaction():
        context.run_migrations()
else:
    engine = create_engine(settings.url)
    with engine.connect() as connection, connection.begin():
        # 序列化同库迁移部署，不在服务事务使用此锁。
        connection.execute(text("SELECT pg_advisory_xact_lock(91009001)"))
        context.configure(
            connection=connection,
            target_metadata=[Base.metadata, sandbox_metadata],
            include_schemas=True,
        )
        with context.begin_transaction():
            context.run_migrations()
    engine.dispose()
