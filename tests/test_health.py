from collections.abc import AsyncIterator, Iterator
from unittest.mock import Mock

import httpx
import pytest
from sqlalchemy import Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from sandbox import database
from sandbox.main import app
from sandbox.scenario import CONSUMER
from sandbox.seed import seed_regression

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
    probe = str(database_session.execute.call_args.args[0])
    assert "sandbox.services" in probe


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
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    sandbox_database: tuple[Engine, sessionmaker[Session]],
) -> None:
    engine, sessions = sandbox_database
    with sessions.begin() as session:
        seed_regression(session)
    monkeypatch.setenv("SANDBOX_READ_TOKEN", "test-token")
    monkeypatch.setenv(
        "SANDBOX_DATABASE_URL", engine.url.render_as_string(hide_password=False)
    )
    response = await client.get("/health/ready")
    observation = await client.get(
        f"/v1/services/{CONSUMER}/health",
        headers={"Authorization": "Bearer test-token"},
    )
    assert response.status_code == 200 and response.json() == {"status": "ready"}
    assert (
        observation.status_code == 200 and observation.json()["service_id"] == CONSUMER
    )


async def test_readiness_does_not_fall_back_to_connectable_runtime_database(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    database: tuple[Engine, sessionmaker[Session]],
) -> None:
    engine, _ = database
    monkeypatch.setenv("DATABASE_URL", engine.url.render_as_string(hide_password=False))
    monkeypatch.delenv("SANDBOX_DATABASE_URL", raising=False)
    monkeypatch.setenv("SANDBOX_READ_TOKEN", "test-token")
    response = await client.get("/health/ready")
    observation = await client.get(
        f"/v1/services/{CONSUMER}/health",
        headers={"Authorization": "Bearer test-token"},
    )
    assert response.status_code == observation.status_code == 503
    assert (
        response.json()
        == observation.json()
        == {"detail": "Sandbox data source is not configured"}
    )


async def test_readiness_requires_sandbox_relation_access(
    client: httpx.AsyncClient, database_session: Mock
) -> None:
    database_session.execute.side_effect = OperationalError(
        None, None, RuntimeError("permission denied for schema")
    )
    response = await client.get("/health/ready")
    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}
