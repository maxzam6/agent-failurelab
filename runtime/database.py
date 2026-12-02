"""Runtime 数据库配置；无导入时连接，事务由调用者显式开启。"""

import os
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass

from sqlalchemy import Connection, Engine, create_engine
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
    return _create_database(settings)


def create_clock_database(
    settings: DatabaseSettings,
) -> tuple[Engine, sessionmaker[Session]]:
    return _create_database(settings, pool_size=1, max_overflow=0)


def _create_database(
    settings: DatabaseSettings, **pool_limits: int
) -> tuple[Engine, sessionmaker[Session]]:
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
        **pool_limits,
    )
    return engine, sessionmaker(engine, expire_on_commit=False)


@contextmanager
def open_runtime_databases(
    settings: DatabaseSettings,
) -> Generator[tuple[Engine, sessionmaker[Session], sessionmaker[Session]]]:
    """Own both pools for one application entry point."""
    with ExitStack() as stack:
        engine, sessions = create_database(settings)
        stack.callback(engine.dispose)
        clock_engine, clock_sessions = create_clock_database(settings)
        stack.callback(clock_engine.dispose)
        yield engine, sessions, clock_sessions


def same_database(first: sessionmaker[Session], second: sessionmaker[Session]) -> bool:
    """Compare configured PostgreSQL targets without opening connections."""
    if first is second:
        return True
    targets = []
    for factory in (first, second):
        bind = factory.kw.get("bind")
        if isinstance(bind, Connection):
            bind = bind.engine
        if not isinstance(bind, Engine) or bind.url.get_backend_name() != "postgresql":
            return False
        url = bind.url
        targets.append(
            (url.host, url.port or 5432, url.database or url.username, url.query)
        )
    return targets[0] == targets[1]
