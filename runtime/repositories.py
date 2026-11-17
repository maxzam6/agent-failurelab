"""小型 Repository：只查询、锁行与登记，不 commit。"""

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from runtime.models import (
    ActionRow,
    ArtifactRow,
    LedgerRow,
    PlanRow,
    ResultRow,
    RevisionRow,
    TaskRow,
)


class TaskRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, task_id: UUID, *, lock: bool = False) -> TaskRow:
        query = select(TaskRow).where(TaskRow.task_id == task_id)
        if lock:
            query = query.with_for_update()
        return self.session.scalars(query).one()


class PlanRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, plan_id: UUID, *, lock: bool = False) -> PlanRow:
        query = select(PlanRow).where(PlanRow.plan_version_id == plan_id)
        if lock:
            query = query.with_for_update()
        return self.session.scalars(query).one()


class ActionNodeRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, action_id: UUID, *, lock: bool = False) -> ActionRow:
        query = select(ActionRow).where(ActionRow.action_node_id == action_id)
        if lock:
            query = query.with_for_update()
        return self.session.scalars(query).one()


class LedgerRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, action_id: UUID) -> LedgerRow:
        return self.session.scalars(
            select(LedgerRow).where(LedgerRow.action_node_id == action_id)
        ).one()

    def previous(self, update_id: UUID) -> RevisionRow | None:
        return self.session.scalar(
            select(RevisionRow).where(RevisionRow.update_id == update_id)
        )


class ResultRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, execution_id: UUID) -> ResultRow:
        return self.session.scalars(
            select(ResultRow).where(ResultRow.execution_id == execution_id)
        ).one()

    def for_action(
        self,
        action_id: UUID,
        execution_id: UUID | None = None,
        *,
        limit: int | None = None,
    ) -> Sequence[ResultRow]:
        query = select(ResultRow).where(ResultRow.action_node_id == action_id)
        if execution_id is not None:
            query = query.where(ResultRow.execution_id == execution_id)
        if limit is None:
            return self.session.scalars(query.order_by(ResultRow.execution_no)).all()
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        rows = self.session.scalars(
            query.order_by(ResultRow.execution_no.desc()).limit(limit)
        ).all()
        return rows[::-1]


class ArtifactRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    def for_action(
        self,
        action_id: UUID,
        execution_id: UUID | None = None,
        *,
        artifact_ids: tuple[UUID, ...] | None = None,
    ) -> Sequence[ArtifactRow]:
        query = (
            select(ArtifactRow)
            .join(ResultRow)
            .where(ResultRow.action_node_id == action_id)
        )
        if execution_id is not None:
            query = query.where(ResultRow.execution_id == execution_id)
        if artifact_ids is not None:
            query = query.where(ArtifactRow.artifact_id.in_(artifact_ids))
        return self.session.scalars(
            query.order_by(ArtifactRow.created_at, ArtifactRow.artifact_id)
        ).all()
