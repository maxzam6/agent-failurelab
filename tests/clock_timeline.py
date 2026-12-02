"""Controllable wall and monotonic inputs for the integration harness."""

import re
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import cast

from sqlalchemy import Engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from runtime.clock import RuntimeClock

TEST_UTC = datetime(2035, 1, 1, tzinfo=UTC)
_SQL_CLOCK = re.compile(r"\b(?:pg_catalog\.)?clock_timestamp\s*\(\s*\)", re.IGNORECASE)


class Timeline:
    def __init__(self, utc: datetime = TEST_UTC, *, automatic: bool = False):
        self.utc = utc
        self.tick = 0
        self.fault = ""
        self.automatic = automatic
        self.paused = False
        self._lock = Lock()

    def now(self) -> datetime:
        with self._lock:
            if self.automatic:
                self.tick += 1_000
                if not self.paused:
                    self.utc += timedelta(microseconds=1)
            return self.utc

    def monotonic(self) -> int:
        with self._lock:
            return self.tick

    def read(self, session: Session) -> datetime:
        if self.fault == "invalid":
            return self.now().replace(tzinfo=None)
        if self.fault == "unavailable":
            raise ConnectionError("simulated UTC outage")
        if self.fault == "sql":
            session.execute(text("select 1/0"))
        return self.now()

    def step(self, utc: float = 1.0, mono: float = 1.0) -> None:
        if mono < 0:
            raise ValueError("Monotonic time can only move forward")
        with self._lock:
            if not self.paused:
                self.utc += timedelta(seconds=utc)
            self.tick += round(mono * 1e9)

    def pause(self) -> None:
        with self._lock:
            self.paused = True

    def resume(self) -> None:
        with self._lock:
            self.paused = False

    def instance(self, sessions: sessionmaker[Session]) -> RuntimeClock:
        # Samples retain UTC, both monotonic bounds, and instance ID in Clock's journal.
        return RuntimeClock(sessions, wall=self.read, monotonic=self.monotonic)

    def route_sql_clock(self, database: str):
        """Supply Sandbox's SQL wall reads on this test database only."""

        def replace_clock(
            connection, cursor, statement, parameters, context, executemany
        ):
            if connection.engine.url.database == database and _SQL_CLOCK.search(
                statement
            ):
                instant = self.now().isoformat()
                statement = _SQL_CLOCK.sub(f"TIMESTAMPTZ '{instant}'", statement)
            return statement, parameters

        event.listen(Engine, "before_cursor_execute", replace_clock, retval=True)
        return lambda: event.remove(Engine, "before_cursor_execute", replace_clock)


def clock_for(sessions: sessionmaker[Session]) -> RuntimeClock:
    return cast(RuntimeClock, sessions.kw["info"]["test_runtime_clock"])
