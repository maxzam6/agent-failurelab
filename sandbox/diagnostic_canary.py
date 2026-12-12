"""State and read-only observation for the isolated diagnostic canary."""

from uuid import UUID, uuid4

from sqlalchemy import func, insert, select
from sqlalchemy.orm import Session

from sandbox.models import diagnostic_canary as canary
from sandbox.models import diagnostic_canary_samples as samples

CANARY_STATE = (
    "DIAGNOSTIC_CANARY",
    "sandbox-diagnostic-canary",
    "CANARY_COLLECTION_CHANGED",
)
RESTORE_CANARY_COLLECTION = "RESTORE_CANARY_COLLECTION"
PAUSE_CANARY_COLLECTION = "PAUSE_CANARY_COLLECTION"


def seed_disabled_canary(session: Session) -> None:
    session.execute(
        insert(canary).values(
            singleton=1,
            collection_enabled=False,
            generation=0,
            pause_reason="FAULT_INJECTION",
        )
    )


def read_canary(session: Session, *, lock: bool = False):
    statement = select(
        canary.c.collection_enabled, canary.c.generation, canary.c.pause_reason
    ).where(canary.c.singleton == 1)
    return session.execute(
        statement.with_for_update() if lock else statement
    ).one_or_none()


def canary_eligible(state, *, operation: str, generation: object) -> bool:
    if state is None or type(generation) is not int or state.generation != generation:
        return False
    return canary_state_allows_operation(
        state.collection_enabled, state.pause_reason, operation
    )


def canary_state_allows_operation(
    enabled: object, reason: object, operation: str
) -> bool:
    if operation == RESTORE_CANARY_COLLECTION:
        return enabled is False and reason in ("FAULT_INJECTION", "COMPENSATION")
    if operation == PAUSE_CANARY_COLLECTION:
        return enabled is True and reason == "NONE"
    return False


def collect_sample(session: Session, *, sample_id: UUID | None = None) -> bool:
    state = read_canary(session, lock=True)
    if state is None or not state.collection_enabled or state.pause_reason != "NONE":
        return False
    session.execute(
        insert(samples).values(
            sample_id=sample_id or uuid4(), observed_at=func.clock_timestamp()
        )
    )
    return True
