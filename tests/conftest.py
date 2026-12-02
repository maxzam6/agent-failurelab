"""Isolated real PostgreSQL fixture shared by Runtime and Agent integration tests."""

import os
import subprocess
import sys
from collections.abc import Iterator
from uuid import uuid4

import pytest
from psycopg import sql
from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

from runtime.database import DatabaseSettings, create_database


@pytest.fixture(scope="module")
def database() -> Iterator[tuple[Engine, sessionmaker[Session]]]:
    url = os.getenv("RUNTIME_TEST_DATABASE_URL")
    if not url:
        pytest.skip(
            "Set RUNTIME_TEST_DATABASE_URL to a dedicated local PostgreSQL test server"
        )
    engine, _ = create_database(DatabaseSettings(url))
    if not (engine.url.database or "").endswith("_test") or engine.url.host not in {
        "127.0.0.1",
        "localhost",
    }:
        raise ValueError("Tests require an explicitly named local *_test database")
    name = "af_test_" + uuid4().hex
    # 不复用开发数据库：创建本次测试专属空库。
    raw = engine.raw_connection()
    try:
        connection = raw.driver_connection
        assert connection is not None
        connection.autocommit = True
        connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    finally:
        raw.close()
    test_url = engine.url.set(database=name).render_as_string(hide_password=False)
    env = dict(os.environ, DATABASE_URL=test_url)

    for _ in range(2):
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
    subprocess.run(
        [sys.executable, "-m", "alembic", "check"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    test_engine, sessions = create_database(DatabaseSettings(test_url))
    try:
        yield test_engine, sessions
    finally:
        test_engine.dispose()
        engine.dispose()
    # 保留测试库便于审查；不删除任何已有数据或 Docker volume。


@pytest.fixture
def clock_database(database):
    """Fresh watermark per injected timeline; clone the already migrated test template."""
    engine, _ = database
    engine.dispose()
    url = os.environ["RUNTIME_TEST_DATABASE_URL"]
    admin, _ = create_database(DatabaseSettings(url))
    # Keep clones compatible with the isolated Sandbox app name guard.
    name = "af_test_" + uuid4().hex
    try:
        with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            template = engine.url.database
            assert template and template.startswith("af_test_")
            conn.exec_driver_sql(
                sql.SQL("CREATE DATABASE {} TEMPLATE {}")
                .format(sql.Identifier(name), sql.Identifier(template))
                .as_string()
            )
        isolated, sessions = create_database(
            DatabaseSettings(
                admin.url.set(database=name).render_as_string(hide_password=False)
            )
        )
        try:
            yield isolated, sessions
        finally:
            isolated.dispose()
    finally:
        admin.dispose()
