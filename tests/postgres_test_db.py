"""Lifecycle helpers for PostgreSQL databases owned by this test run."""

import os
import subprocess
import sys
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from uuid import uuid4

from psycopg import sql
from sqlalchemy import Engine, func, select, text
from sqlalchemy.orm import Session, sessionmaker

from runtime.database import DatabaseSettings, create_database
from runtime.models import ClockEventRow, ClockStateRow


def assert_initial_clock(sessions: sessionmaker[Session]) -> None:
    with sessions() as session:
        state = session.execute(
            select(
                ClockStateRow.id,
                ClockStateRow.watermark,
                ClockStateRow.health,
                ClockStateRow.epoch,
                ClockStateRow.pending,
            )
        ).all()
        event_count = session.scalar(select(func.count()).select_from(ClockEventRow))
    assert state == [(1, None, "HEALTHY", 0, None)], "Clock State is not pristine"
    assert event_count == 0, "Clock journal is not empty"


def _drop_database(admin: Engine, name: str) -> None:
    with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.exec_driver_sql(
            sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)).as_string()
        )


@contextmanager
def _owned_database(admin: Engine, prefix: str, *, template: str) -> Generator[str]:
    name = prefix + uuid4().hex
    with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.exec_driver_sql(
            sql.SQL("CREATE DATABASE {} TEMPLATE {}")
            .format(sql.Identifier(name), sql.Identifier(template))
            .as_string()
        )
    try:
        yield name
    finally:
        # Do not force disconnects. A leaked test connection should fail teardown.
        _drop_database(admin, name)


def _migrate(url: str) -> None:
    env = dict(os.environ, DATABASE_URL=url)
    for command in (("upgrade", "head"), ("upgrade", "head"), ("check",)):
        subprocess.run(
            [sys.executable, "-m", "alembic", *command],
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )


@dataclass(frozen=True)
class PostgresTemplate:
    admin: Engine
    name: str

    @classmethod
    @contextmanager
    def create(cls, admin: Engine) -> Generator["PostgresTemplate"]:
        with _owned_database(admin, "af_template_", template="template0") as name:
            url = admin.url.set(database=name).render_as_string(hide_password=False)
            _migrate(url)
            engine, sessions = create_database(DatabaseSettings(url))
            try:
                assert_initial_clock(sessions)
            finally:
                engine.dispose()

            with admin.connect().execution_options(
                isolation_level="AUTOCOMMIT"
            ) as conn:
                conn.exec_driver_sql(
                    sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false")
                    .format(sql.Identifier(name))
                    .as_string()
                )
                assert (
                    conn.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity WHERE datname = :name"
                        ),
                        {"name": name},
                    )
                    == 0
                )
            yield cls(admin, name)

    @contextmanager
    def clone(self) -> Generator[tuple[Engine, sessionmaker[Session]]]:
        with _owned_database(self.admin, "af_test_", template=self.name) as name:
            url = self.admin.url.set(database=name).render_as_string(
                hide_password=False
            )
            engine, sessions = create_database(DatabaseSettings(url))
            try:
                assert_initial_clock(sessions)
                yield engine, sessions
            finally:
                engine.dispose()
