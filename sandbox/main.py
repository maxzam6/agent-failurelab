from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.orm import Session

from sandbox.broker_read import router as broker_router
from sandbox.database import check_database_connection, get_db
from sandbox.events import router as event_router
from sandbox.observations import router as observation_router

app = FastAPI(title="Agent FailureLab Sandbox")
app.include_router(observation_router)
app.include_router(event_router)
app.include_router(broker_router)


class HealthResponse(BaseModel):
    status: Literal["alive", "ready"]


@app.get("/health/live")
def liveness() -> HealthResponse:
    return HealthResponse(status="alive")


@app.get("/health/ready", responses={503: {"description": "Database unavailable"}})
def readiness(session: Annotated[Session, Depends(get_db)]) -> HealthResponse:
    if not check_database_connection(session):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable",
        )
    return HealthResponse(status="ready")
