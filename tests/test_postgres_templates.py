"""Regression tests for pristine, disposable PostgreSQL fixture databases."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import postgres_test_db
import pytest
from clock_timeline import Timeline
from postgres_test_db import PostgresTemplate, assert_initial_clock
from sqlalchemy import Engine, make_url, text
from sqlalchemy.exc import OperationalError

from runtime.database import DatabaseSettings, create_database


def database_status(admin, name):
    with admin.connect() as conn:
        row = conn.execute(
            text("""
                SELECT datallowconn, (
                    SELECT count(*) FROM pg_stat_activity WHERE datname = :name
                ) AS connections
                FROM pg_database WHERE datname = :name
            """),
            {"name": name},
        ).one_or_none()
    return tuple(row) if row is not None else None


def test_template_has_pristine_clock_and_refuses_connections(postgres_template):
    admin, name = postgres_template.admin, postgres_template.name
    assert database_status(admin, name) == (False, 0)
    url = admin.url.set(database=name).render_as_string(hide_password=False)
    engine, _ = create_database(DatabaseSettings(url))
    try:
        with pytest.raises(OperationalError), engine.connect():
            pytest.fail("The template accepted a test connection")
    finally:
        engine.dispose()
    with postgres_template.clone() as (_, sessions):
        assert_initial_clock(sessions)


def test_template_does_not_copy_clock_mutations_from_another_clone(postgres_template):
    with postgres_template.clone() as (first, sessions):
        utc = datetime(2090, 1, 1, tzinfo=UTC)
        timeline = Timeline(utc)
        clock = timeline.instance(sessions)
        healthy = clock.utc_sample()
        assert healthy.health == "HEALTHY" and healthy.utc == utc
        timeline.step(-2)
        fault = clock.utc_sample()
        assert (fault.reason, fault.epoch, fault.previous_watermark) == (
            "UTC_ROLLBACK",
            1,
            utc,
        )
        with postgres_template.clone() as (second, fresh_sessions):
            assert first.url.database != second.url.database
            assert_initial_clock(fresh_sessions)


def test_template_sequential_clones_start_pristine(postgres_template):
    names = set()
    for year in range(2090, 2093):
        with postgres_template.clone() as (engine, sessions):
            name = engine.url.database
            assert name not in names
            names.add(name)
            assert_initial_clock(sessions)
            clock = Timeline(datetime(year, 1, 1, tzinfo=UTC)).instance(sessions)
            assert clock.utc_sample().health == "HEALTHY"
        assert database_status(postgres_template.admin, name) is None


def test_template_and_clone_lifecycle(postgres_admin: Engine):
    with PostgresTemplate.create(postgres_admin) as template:
        assert database_status(postgres_admin, template.name) == (False, 0)
        with template.clone() as (engine, sessions):
            name = engine.url.database
            with sessions.begin() as session:
                assert session.scalar(text("SELECT current_database()")) == name
            engine.dispose()
            assert database_status(postgres_admin, name) == (True, 0)
        assert database_status(postgres_admin, name) is None
        assert database_status(postgres_admin, template.name) == (False, 0)
    assert database_status(postgres_admin, template.name) is None


def test_template_is_removed_after_migration_failure(postgres_admin, monkeypatch):
    names = []

    def fail(url):
        names.append(make_url(url).database)
        raise RuntimeError("Injected migration failure")

    monkeypatch.setattr(postgres_test_db, "_migrate", fail)
    with (
        pytest.raises(RuntimeError, match="Injected migration failure"),
        PostgresTemplate.create(postgres_admin),
    ):
        pytest.fail("A failed migration must not expose a template")
    assert len(names) == 1
    assert database_status(postgres_admin, names[0]) is None


def test_template_concurrent_clones_have_independent_clocks(postgres_template):
    def sample_clone(year):
        with postgres_template.clone() as (engine, sessions):
            assert_initial_clock(sessions)
            sample = (
                Timeline(datetime(year, 1, 1, tzinfo=UTC))
                .instance(sessions)
                .utc_sample()
            )
            assert sample.health == "HEALTHY" and sample.previous_watermark is None
            return engine.url.database, sample.utc

    with ThreadPoolExecutor(3) as executor:
        clones = list(executor.map(sample_clone, range(2090, 2093)))
    assert len({name for name, _ in clones}) == 3
    assert len({utc for _, utc in clones}) == 3
