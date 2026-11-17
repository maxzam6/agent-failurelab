"""Shared read-only database dependency for all Sandbox endpoints."""

import os
from collections.abc import Iterator
from functools import lru_cache

from fastapi import HTTPException
from sqlalchemy import create_engine, make_url, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from sandbox.models import services


@lru_cache(maxsize=1)
def _sessions(url: str) -> sessionmaker[Session]:
    parsed = make_url(url)
    if parsed.drivername != "postgresql+psycopg":
        raise HTTPException(503, "Sandbox data source must use PostgreSQL with psycopg")
    engine = create_engine(
        parsed,
        pool_pre_ping=True,
        pool_timeout=3,
        connect_args={
            "connect_timeout": 3,
            "options": "-c statement_timeout=2500 -c default_transaction_read_only=on",
        },
    )
    return sessionmaker(engine)


def get_db() -> Iterator[Session]:
    url = os.getenv("SANDBOX_DATABASE_URL")
    if not url:
        raise HTTPException(503, "Sandbox data source is not configured")
    try:
        with _sessions(url)() as session:
            yield session
    except SQLAlchemyError:
        raise HTTPException(503, "Database unavailable") from None


def check_database_connection(session: Session) -> bool:
    try:
        # Check relation existence and reader permissions without requiring seeded rows.
        session.execute(select(services.c.service_id).limit(0))
    except SQLAlchemyError:
        return False
    return True
