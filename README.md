# Agent FailureLab

Agent FailureLab studies how LLM agents can recover when a tool operation may have succeeded but its response was lost. The M0 bootstrap provides a FastAPI sandbox on the host and PostgreSQL 17 in Docker Compose. The `agent`, `gateway`, `fault_injector`, and `evaluation` packages reserve space for later milestones.

## Local development

Install Python 3.11 or newer, [uv](https://docs.astral.sh/uv/getting-started/installation/), and Docker with Compose. Start Docker, then run these commands from the project root. Use `cp .env.example .env` on macOS or Linux in place of `Copy-Item`.

```powershell
Copy-Item .env.example .env
uv sync --locked
docker compose up -d --wait db
uv run --env-file .env uvicorn sandbox.main:app --reload
```

Compose binds PostgreSQL to `127.0.0.1:5432` and stores its data in a named volume. To stop PostgreSQL and keep the volume, run `docker compose stop db`. Keep `.env` local and use the sample credentials only for development.

| Endpoint | Success | Database unavailable |
| --- | --- | --- |
| `GET /health/live` | `200` with `{"status":"alive"}` | `200` |
| `GET /health/ready` | `200` with `{"status":"ready"}` | `503` with `{"detail":"Database unavailable"}` |

The API listens on `http://127.0.0.1:8000`. It reads `DATABASE_URL` in `postgresql+psycopg://` format and uses SQLAlchemy 2.0 sessions with pool pre-ping. The readiness endpoint executes `SELECT 1` through a request-scoped session, which closes after the request. Liveness works without a database connection.

## Checks

```powershell
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run pytest
```

The default tests use mocked database sessions. To include the PostgreSQL integration test, start the Compose database and set `TEST_DATABASE_URL` to its development URL. The test only executes `SELECT 1`.

```powershell
$env:TEST_DATABASE_URL = 'postgresql+psycopg://agentlab:dev_only_password@127.0.0.1:5432/agent_failurelab'
uv run pytest
Remove-Item Env:TEST_DATABASE_URL
```
