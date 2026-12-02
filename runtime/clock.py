"""Database UTC for durable decisions; process-local nanoseconds for elapsed time."""

import logging
import os
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from threading import Lock
from time import monotonic_ns
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from runtime.models import ClockEventRow, ClockStateRow

Health = Literal["HEALTHY", "DEGRADED", "UNTRUSTED"]
LOG = logging.getLogger(__name__)
DRIFT_SECONDS = 1.0
RECOVERY_SECONDS = 2.0
RECOVERY_SAMPLES = 3


def monotonic_now() -> int:
    return monotonic_ns()


def elapsed(start: int, end: int) -> float:
    """Elapsed seconds between readings in the same process."""
    return (end - start) / 1_000_000_000


def postgres_utc(session: Session) -> datetime:
    return session.scalars(select(func.clock_timestamp())).one()


@dataclass(frozen=True)
class Sample:
    id: UUID
    instance: UUID
    source: str
    utc: datetime | None
    mono_start: int
    mono_end: int
    previous_watermark: datetime | None
    previous_health: str
    health: Health
    reason: str
    delta_seconds: float | None
    epoch: int
    stable_count: int = 0
    stable_seconds: float = 0
    error_type: str | None = None

    def record(self) -> dict:
        data = asdict(self)
        for key in ("id", "instance"):
            data[key] = str(data[key])
        for key in ("utc", "previous_watermark"):
            value = data[key]
            data[key] = value.isoformat() if value else None
        return data


class ClockUnsafe(RuntimeError):
    def __init__(self, sample: Sample):
        self.sample = sample
        super().__init__(f"CLOCK_{sample.health}: {sample.reason} ({sample.id})")


class RuntimeClock:
    """One instance per runtime clock source. Never persist or reuse a monotonic baseline on restart."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        *,
        wall: Callable[[Session], datetime] = postgres_utc,
        monotonic: Callable[[], int] = monotonic_now,
    ):
        self.sessions = sessions
        self.wall = wall
        self.monotonic = monotonic
        self.source = (
            "postgresql.clock_timestamp" if wall is postgres_utc else "injected"
        )
        self.instance = uuid4()
        self.pid = os.getpid()
        self._lock = Lock()
        self._last: Sample | None = None
        self._pending: Sample | None = None

    def utc_now(self) -> datetime:
        sample = self.utc_sample()
        if sample.utc is None or sample.health != "HEALTHY":
            raise ClockUnsafe(sample)
        return sample.utc

    def utc_sample(self) -> Sample:
        # A fork must construct a new clock and connection pool before use.
        if self.pid != os.getpid():
            raise RuntimeError("Create a new RuntimeClock in the child process")
        with self._lock:
            fault = None
            sample = None
            try:
                with self.sessions.begin() as session:
                    row = session.get_one(ClockStateRow, 1, with_for_update=True)
                    try:
                        with session.begin_nested():
                            self._drain_faults(session, row)
                            sample = self._observe(session, row)
                            if sample.health == "HEALTHY":
                                row.watermark = sample.utc
                            row.health, row.epoch = sample.health, sample.epoch
                            session.add(
                                ClockEventRow(id=sample.id, observation=sample.record())
                            )
                            session.flush()
                    except Exception as exc:  # noqa: BLE001 - fail closed for injected and database faults
                        fault = self._failure(exc, sample)
                        self._quarantine(row, fault)
                self._pending = fault
                self._last = None if fault else sample
                if fault:
                    return fault
                assert sample
                return sample
            except Exception as exc:  # noqa: BLE001 - fail closed for injected and database faults
                # Connectivity, row lock, failure writing quarantine, or ambiguous COMMIT.
                fault = fault or self._failure(exc, sample)
                self._persist_quarantine(fault)
                return fault

    def _persist_quarantine(self, fault: Sample) -> None:
        self._last = None
        self._pending = self._pending or fault
        try:
            with self.sessions.begin() as session:
                row = session.get_one(ClockStateRow, 1, with_for_update=True)
                self._quarantine(row, self._pending)
        except Exception as error:  # noqa: BLE001 - keep fail-closed state during an outage
            LOG.error(
                "clock quarantine unavailable %s (%s)", fault.id, type(error).__name__
            )

    def _failure(self, error: Exception, observed: Sample | None) -> Sample:
        tick = self.monotonic()
        fault = Sample(
            uuid4(),
            self.instance,
            self.source,
            observed.utc if observed else None,
            observed.mono_start if observed else tick,
            observed.mono_end if observed else tick,
            observed.previous_watermark if observed else None,
            "UNKNOWN",
            "UNTRUSTED",
            "CLOCK_PERSISTENCE_FAILURE",
            None,
            -1,
            error_type=type(error).__name__,
        )
        LOG.error("clock fault %s", fault.record())
        return fault

    @staticmethod
    def _quarantine(row: ClockStateRow, fault: Sample) -> None:
        if not row.pending:
            row.epoch += 1
            row.pending = replace(
                fault,
                previous_health=row.health,
                previous_watermark=row.watermark,
                epoch=row.epoch,
            ).record()
        row.health = "UNTRUSTED"

    def _drain_faults(self, session: Session, row: ClockStateRow) -> None:
        if row.pending:
            event = row.pending
            session.add(ClockEventRow(id=UUID(event["id"]), observation=event))
            row.pending = None
            session.flush()
        if self._pending and not session.get(ClockEventRow, self._pending.id):
            self._quarantine(row, self._pending)
            assert row.pending
            session.add(ClockEventRow(id=self._pending.id, observation=row.pending))
            row.pending = None
            session.flush()

    def _observe(self, session: Session, row: ClockStateRow) -> Sample:
        # The SQL lock precedes BOTH clocks. The bracket bounds scheduling and SQL latency.
        start = self.monotonic()
        error_type = None
        try:
            with session.begin_nested():
                utc = self.wall(session)
                if not isinstance(utc, datetime) or utc.utcoffset() is None:
                    raise ValueError("invalid database UTC")
                utc = utc.astimezone(UTC)
        except Exception as exc:  # noqa: BLE001 - fail closed for injected and database faults
            LOG.warning("clock source unavailable (%s)", type(exc).__name__)
            utc = None
            error_type = type(exc).__name__
        end = self.monotonic()
        last = self._last
        delta = None
        health: Health = "HEALTHY"
        reason = "SAMPLED"
        count = 0
        stable = 0.0
        epoch = row.epoch
        if utc is None:
            health, reason = "UNTRUSTED", "UTC_UNAVAILABLE"
        elif row.watermark and utc < row.watermark:
            delta = (utc - row.watermark).total_seconds()
            health, reason = "UNTRUSTED", "UTC_ROLLBACK"
        elif end < start or last and start < last.mono_end:
            health, reason = "UNTRUSTED", "MONOTONIC_DISCONTINUITY"
        elif last and last.utc:
            change = (utc - last.utc).total_seconds()
            if change > elapsed(last.mono_start, end) + DRIFT_SECONDS:
                delta = change - elapsed(last.mono_start, end)
                health, reason = "UNTRUSTED", "UTC_FORWARD_JUMP"
            elif change < elapsed(last.mono_end, start) - DRIFT_SECONDS or change < 0:
                delta = change - elapsed(last.mono_end, start)
                health, reason = "UNTRUSTED", "UTC_DISCONTINUITY"
        if health == "UNTRUSTED":
            epoch += 1
        elif row.health != "HEALTHY":
            health, reason, count = "DEGRADED", "STABILIZING", 1
            if (
                last
                and last.health == "DEGRADED"
                and last.epoch == epoch
                and last.utc
                and utc
            ):
                count = last.stable_count
                stable = last.stable_seconds
                if utc > last.utc and start > last.mono_end:
                    count += 1
                    stable += min(
                        elapsed(last.mono_end, start), (utc - last.utc).total_seconds()
                    )
            if count >= RECOVERY_SAMPLES and stable >= RECOVERY_SECONDS:
                health, reason = "HEALTHY", "STABLE_WINDOW"
        return Sample(
            uuid4(),
            self.instance,
            self.source,
            utc,
            start,
            end,
            row.watermark,
            row.health,
            health,
            reason,
            delta,
            epoch,
            count,
            stable,
            error_type,
        )

    def guard(self, session: Session, sample: Sample) -> bool:
        """Hold the shared health lock until the protected authority transaction commits."""
        try:
            with session.begin_nested():
                row = session.get_one(ClockStateRow, 1, with_for_update={"read": True})
        except Exception as error:  # noqa: BLE001 - unconfirmed permission check
            fault = self._failure(error, sample)
            with self._lock:
                self._persist_quarantine(fault)
            raise ClockUnsafe(fault) from None
        return sample.health == row.health == "HEALTHY" and sample.epoch == row.epoch
