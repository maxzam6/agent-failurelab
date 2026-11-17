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
    statement_timeout_ms: int = 3000
    lock_timeout_ms: int = 1000
    connect_timeout_seconds: int = 3
    pool_timeout_seconds: int = 3

    @classmethod
    def from_env(cls) -> "DatabaseSettings":
        return cls(
            url=os.environ["DATABASE_URL"],
            lease_seconds=int(os.getenv("RUNTIME_LEASE_SECONDS", "30")),
            statement_timeout_ms=int(os.getenv("RUNTIME_STATEMENT_TIMEOUT_MS", "3000")),
            lock_timeout_ms=int(os.getenv("RUNTIME_LOCK_TIMEOUT_MS", "1000")),
            connect_timeout_seconds=int(
                os.getenv("RUNTIME_CONNECT_TIMEOUT_SECONDS", "3")
            ),
            pool_timeout_seconds=int(os.getenv("RUNTIME_POOL_TIMEOUT_SECONDS", "3")),
        )


def create_database(settings: DatabaseSettings) -> tuple[Engine, sessionmaker[Session]]:
    if make_url(settings.url).drivername != "postgresql+psycopg":
        raise ValueError("Runtime requires postgresql+psycopg")
    if settings.lease_seconds <= 0:
        raise ValueError("RUNTIME_LEASE_SECONDS must be positive")
    timeouts = (
        settings.statement_timeout_ms,
        settings.lock_timeout_ms,
        settings.connect_timeout_seconds,
        settings.pool_timeout_seconds,
    )
    if any(type(value) is not int or value <= 0 for value in timeouts):
        raise ValueError("Runtime database timeouts must be positive integers")
    if settings.lock_timeout_ms >= settings.statement_timeout_ms:
        raise ValueError("lock timeout must be shorter than statement timeout")
    engine = create_engine(
        settings.url,
        pool_pre_ping=True,
        pool_timeout=settings.pool_timeout_seconds,
        connect_args={
            "connect_timeout": settings.connect_timeout_seconds,
            "options": (
                f"-c statement_timeout={settings.statement_timeout_ms} "
                f"-c lock_timeout={settings.lock_timeout_ms}"
            ),
        },
    )
    return engine, sessionmaker(engine, expire_on_commit=False)
