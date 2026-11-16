"""Runtime 数据库配置；无导入时连接，事务由调用者显式开启。"""

import os
from dataclasses import dataclass

from sqlalchemy import Engine, create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker


@dataclass(frozen=True)
class DatabaseSettings:
    url: str
    lease_seconds: int = 30

    @classmethod
    def from_env(cls) -> "DatabaseSettings":
        return cls(
            url=os.environ["DATABASE_URL"],
            lease_seconds=int(os.getenv("RUNTIME_LEASE_SECONDS", "30")),
        )


def create_database(settings: DatabaseSettings) -> tuple[Engine, sessionmaker[Session]]:
    if make_url(settings.url).drivername != "postgresql+psycopg":
        raise ValueError("Runtime requires postgresql+psycopg")
    if settings.lease_seconds <= 0:
        raise ValueError("RUNTIME_LEASE_SECONDS must be positive")
    engine = create_engine(
        settings.url, pool_pre_ping=True, connect_args={"connect_timeout": 5}
    )
    return engine, sessionmaker(engine, expire_on_commit=False)
