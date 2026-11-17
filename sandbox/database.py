import os
from collections.abc import Iterator

from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

database_url = os.getenv("SANDBOX_DATABASE_URL") or os.getenv("DATABASE_URL")
engine = (
    create_engine(database_url, pool_pre_ping=True, connect_args={"connect_timeout": 3})
    if database_url
    else None
)
SessionLocal = sessionmaker(bind=engine)


def get_db() -> Iterator[Session]:
    with SessionLocal() as session:
        yield session


def check_database_connection(session: Session) -> bool:
    try:
        session.execute(text("SELECT 1"))
    except SQLAlchemyError:
        return False
    return True
