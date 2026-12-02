"""Isolated PostgreSQL fixtures for Runtime, Agent, and Sandbox tests."""

import os
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime

import pytest
from clock_timeline import Timeline
from postgres_test_db import PostgresTemplate
from sqlalchemy import Engine, make_url
from sqlalchemy.orm import Session, sessionmaker

from agent import context_service, graph, orchestrator
from runtime.database import DatabaseSettings, create_database
from sandbox import observations, seed
from sandbox.database import _sessions

Database = tuple[Engine, sessionmaker[Session]]


@pytest.fixture(scope="session")
def postgres_admin() -> Generator[Engine]:
    configured_url = os.getenv("RUNTIME_TEST_DATABASE_URL")
    if not configured_url:
        pytest.skip(
            "Set RUNTIME_TEST_DATABASE_URL to a dedicated local PostgreSQL test server"
        )
    url = make_url(configured_url)
    if (
        not (url.database or "").endswith("_test")
        or url.host
        not in {
            "127.0.0.1",
            "localhost",
        }
        or url.query.keys() & {"host", "hostaddr", "port", "dbname", "service"}
    ):
        raise ValueError("Tests require an explicitly named local *_test database")
    admin, _ = create_database(DatabaseSettings(configured_url))
    try:
        yield admin
    finally:
        admin.dispose()


@pytest.fixture(scope="session")
def postgres_template(postgres_admin: Engine) -> Generator[PostgresTemplate]:
    with PostgresTemplate.create(postgres_admin) as template:
        yield template


@pytest.fixture
def test_time(monkeypatch: pytest.MonkeyPatch) -> Timeline:
    timeline = Timeline(automatic=True)

    class FixtureDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            now = timeline.now()
            return now.replace(tzinfo=None) if tz is None else now.astimezone(tz)

    for module in (context_service, graph, orchestrator, seed):
        monkeypatch.setattr(module, "datetime", FixtureDatetime)

    original_observation = observations._observation

    def timed_observation(*args, **kwargs):
        # Leave Sandbox cursor decoding and its datetime type checks intact.
        return original_observation(*args, **kwargs) | {
            "observed_at": timeline.now().isoformat()
        }

    monkeypatch.setattr(observations, "_observation", timed_observation)
    return timeline


@contextmanager
def _timed_clone(
    postgres_template: PostgresTemplate, test_time: Timeline
) -> Generator[Database]:
    with postgres_template.clone() as isolated:
        engine, sessions = isolated
        name = engine.url.database
        assert name is not None
        stop_sql_clock = test_time.route_sql_clock(name)
        try:
            sessions.configure(
                info={"test_runtime_clock": test_time.instance(sessions)}
            )
            yield isolated
        finally:
            stop_sql_clock()


@pytest.fixture
def database(
    postgres_template: PostgresTemplate, test_time: Timeline
) -> Generator[Database]:
    with _timed_clone(postgres_template, test_time) as isolated:
        yield isolated


@pytest.fixture
def clock_database(
    postgres_template: PostgresTemplate, test_time: Timeline
) -> Generator[Database]:
    with _timed_clone(postgres_template, test_time) as isolated:
        yield isolated


@pytest.fixture
def sandbox_database(clock_database: Database) -> Generator[Database]:
    engine, _ = clock_database
    readers = _sessions(engine.url.render_as_string(hide_password=False))
    try:
        yield clock_database
    finally:
        # The Sandbox test app owns its writer pool. Close the shared reader pool
        # before the cloned database is dropped.
        reader_engine = readers.kw["bind"]
        assert isinstance(reader_engine, Engine)
        reader_engine.dispose()
        _sessions.cache_clear()
