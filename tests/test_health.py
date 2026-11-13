import os
from collections.abc import AsyncIterator, Iterator
from unittest.mock import Mock

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from sandbox import database
from sandbox.main import app

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client


@pytest.fixture
def database_session(monkeypatch: pytest.MonkeyPatch) -> Mock:
    session = Mock(spec=Session)

    def override_get_db() -> Iterator[Session]:
        yield session

    monkeypatch.setitem(app.dependency_overrides, database.get_db, override_get_db)
    return session


async def test_liveness(client: httpx.AsyncClient, database_session: Mock) -> None:
    response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "alive"}
    database_session.execute.assert_not_called()


async def test_readiness(client: httpx.AsyncClient, database_session: Mock) -> None:
    response = await client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}
    database_session.execute.assert_called_once()
    assert str(database_session.execute.call_args.args[0]) == "SELECT 1"


async def test_readiness_when_database_is_unavailable(
    client: httpx.AsyncClient, database_session: Mock
) -> None:
    database_session.execute.side_effect = OperationalError(
        "SELECT 1", None, ConnectionError("database offline")
    )

    response = await client.get("/health/ready")
    live_response = await client.get("/health/live")

    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}
    assert live_response.status_code == 200


async def test_readiness_with_postgresql(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_database_url = os.getenv("TEST_DATABASE_URL")
    if not test_database_url:
        pytest.skip("Set TEST_DATABASE_URL to the local PostgreSQL test database")

    test_engine = create_engine(test_database_url, connect_args={"connect_timeout": 3})
    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=test_engine))
    try:
        response = await client.get("/health/ready")

        assert response.status_code == 200
        assert response.json() == {"status": "ready"}
    finally:
        test_engine.dispose()
