"""事务型 Runtime；每次调用独立 Session，在工作线程执行同步 psycopg。

actor_id 是应用认证后注入的可信身份，不能从模型输出或请求体取值。
任何网络或模型调用都必须发生在本服务事务外。
"""

import asyncio
import math
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Literal, TypeVar
from uuid import UUID, uuid4, uuid5

from pydantic import JsonValue
from sqlalchemy import func, select, text
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Session, sessionmaker

from runtime.authority import (
    AuthorityDecision,
    OperationAuthority,
    Principal,
    untrusted_decision,
)
from runtime.clock import RuntimeClock
from runtime.database import same_database
from runtime.models import (
    ActionRow,
    ArtifactRow,
    DependencyRow,
    LedgerRow,
    PermissionEventRow,
    PermissionStateRow,
    PlanRow,
    ResultRow,
    RevisionRow,
    TaskRow,
)
from runtime.permission_models import Snapshot
from runtime.preflight_review import RECAPTURE
from runtime.read_receipt import (
    RECEIPT_EVENT,
    ReadReceiptResponse,
    create_receipt,
    source_digest,
)
from runtime.redaction import configured_secrets
from runtime.repair_claims import (
    CLAIM_ADJUDICATION_EVENT,
    CLAIM_RECEIPT_PURPOSE,
    ClaimAdjudication,
    ClaimAuditEvent,
)
from runtime.repositories import (
    ActionNodeRepository,
    ArtifactRepository,
    LedgerRepository,
    PlanRepository,
    ResultRepository,
    TaskRepository,
)
from runtime.result_store import (
    ActionContext,
    ActionDefinition,
    ActionLedger,
    ActionNode,
    ActionWriterConflict,
    Artifact,
    Completion,
    IdempotencyConflict,
    InvalidTransition,
    LedgerMissingError,
    LedgerRevision,
    LedgerRevisionConflict,
    LedgerUpdate,
    ReferenceError,
    RepairSource,
    ResultBlock,
    WorkerCleanupTimeout,
    WriterLease,
)

T = TypeVar("T")


class PostgresRuntime:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        *,
        actor_id: str,
        lease_seconds: int = 30,
        producer_kind: Literal["AGENT", "TOOL", "RUNTIME", "EXTERNAL_SYSTEM"] = "AGENT",
        worker_cleanup_timeout_seconds: float = 5,
        producer_id: str | None = None,
        authority: OperationAuthority | None = None,
        clock: RuntimeClock | None = None,
    ) -> None:
        if not actor_id or lease_seconds <= 0:
            raise ValueError("actor_id and positive lease_seconds required")
        if (
            not math.isfinite(worker_cleanup_timeout_seconds)
            or worker_cleanup_timeout_seconds <= 0
        ):
            raise ValueError("worker cleanup timeout must be positive and finite")
        self._worker_cleanup_timeout = worker_cleanup_timeout_seconds
        self._workers: set[asyncio.Task[object]] = set()
        if clock is not None and not same_database(sessions, clock.sessions):
            raise ValueError("Runtime clock must use the same PostgreSQL database")
        self.sessions = sessions
        self.clock = clock or RuntimeClock(sessions)
        self.actor_id = actor_id
        self.lease_seconds = lease_seconds
        self.producer_kind = producer_kind
        self.producer_id = producer_id if producer_id is not None else actor_id
        if not self.producer_id:
            raise ValueError("producer_id must not be empty")
        if authority is not None and authority.principal.actor_id != actor_id:
            raise ValueError("Authority principal must match Runtime actor_id")
        self._authority = authority

    def assess_operation(self, proposal: object) -> AuthorityDecision:
        """Return a policy decision using caller identity bound at Runtime construction."""
        return (
            self._authority.assess(proposal)
            if self._authority
            else untrusted_decision()
        )

    async def _run(self, operation: Callable[[Session], T]) -> T:
        def transaction() -> T:
            with self.sessions.begin() as session:
                return operation(session)

        worker = asyncio.create_task(asyncio.to_thread(transaction))
        self._workers.add(worker)
        worker.add_done_callback(self._worker_finished)
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError as cancelled:
            # Worker completion means the transaction context has already exited.
            # A second cancellation must not detach the join or extend the deadline.
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._worker_cleanup_timeout
            while not worker.done():
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise WorkerCleanupTimeout(
                        "database_worker_cleanup_unconfirmed"
                    ) from None
                try:
                    await asyncio.wait({worker}, timeout=remaining)
                except asyncio.CancelledError:
                    continue
            # Keep external cancellation semantics. If a timeout converts this
            # cancellation, its caller can still classify the Worker's error.
            if not worker.cancelled() and (failure := worker.exception()) is not None:
                raise cancelled from failure
            raise

    def _worker_finished(self, worker: asyncio.Task[object]) -> None:
        self._workers.discard(worker)
        # Retrieve exceptions even when a timed-out caller could not join.
        if not worker.cancelled():
            worker.exception()

    def _task(self, session: Session, task_id: UUID, *, lock: bool = False) -> TaskRow:
        task = TaskRepository(session).get(task_id, lock=lock)
        if task.requested_by != self.actor_id:
            raise PermissionError("task belongs to another actor")
        return task

    def _action(
        self,
        session: Session,
        action_id: UUID,
        task_id: UUID | None = None,
        *,
        lock: bool = True,
    ) -> ActionRow:
        action = ActionNodeRepository(session).get(action_id, lock=lock)
        plan = PlanRepository(session).get(action.plan_version_id)
        if task_id is not None and plan.task_id != task_id:
            raise ReferenceError("action/task mismatch")
        self._task(session, plan.task_id)
        return action

    def _writer(self, session: Session, lease: WriterLease) -> ActionRow:
        action = self._action(session, lease.action_node_id)
        if (
            action.active_execution_id != lease.execution_id
            or action.writer_token != lease.writer_token
            or action.lease_generation != lease.lease_generation
            or action.lease_expires_at is None
            or action.lease_expires_at <= self.clock.utc_now()
        ):
            raise ActionWriterConflict("expired or superseded writer")
        return action

    @staticmethod
    def _lease(action: ActionRow) -> WriterLease:
        assert action.active_execution_id is not None
        assert action.writer_token is not None
        assert action.lease_expires_at is not None
        return WriterLease(
            action_node_id=action.action_node_id,
            execution_id=action.active_execution_id,
            writer_token=action.writer_token,
            lease_generation=action.lease_generation,
            lease_expires_at=action.lease_expires_at,
        )

    def _grant(
        self, session: Session, action: ActionRow, execution_id: UUID
    ) -> WriterLease:
        action.active_execution_id = execution_id
        action.writer_token = uuid4()
        action.lease_generation += 1
        action.lease_expires_at = self.clock.utc_now() + timedelta(
            seconds=self.lease_seconds
        )
        session.flush()
        return self._lease(action)

    def _refs(self, session: Session, action: ActionRow, refs: list[UUID]) -> None:
        if not refs:
            return
        task_id = PlanRepository(session).get(action.plan_version_id).task_id
        found = session.scalars(
            select(ArtifactRow.artifact_id)
            .join(ResultRow, ArtifactRow.execution_id == ResultRow.execution_id)
            .join(ActionRow, ResultRow.action_node_id == ActionRow.action_node_id)
            .join(PlanRow, ActionRow.plan_version_id == PlanRow.plan_version_id)
            .where(ArtifactRow.artifact_id.in_(refs), PlanRow.task_id == task_id)
        ).all()
        if set(found) != set(refs):
            raise ReferenceError("artifact reference missing or outside task")

    def _context(
        self, session: Session, action: ActionRow, since_revision: int | None = None
    ) -> ActionContext:
        ledger = LedgerRepository(session).get(action.action_node_id)
        if since_revision is not None and not 0 <= since_revision <= ledger.revision:
            raise ValueError("invalid since_revision")
        query = select(RevisionRow).where(
            RevisionRow.action_node_id == action.action_node_id
        )
        if since_revision is not None:
            query = query.where(RevisionRow.revision > since_revision)
        revisions = session.scalars(query.order_by(RevisionRow.revision)).all()
        return ActionContext(
            action=ActionNode.model_validate(action),
            ledger=ActionLedger.model_validate(ledger),
            result_blocks=[
                ResultBlock.model_validate(r)
                for r in ResultRepository(session).for_action(action.action_node_id)
            ],
            ledger_revisions=[LedgerRevision.model_validate(r) for r in revisions],
        )

    async def get_task_objective(self, *, task_id: UUID) -> str:
        return await self._run(lambda session: self._task(session, task_id).objective)

    async def create_task(self, *, objective: str) -> UUID:
        def work(session: Session) -> UUID:
            task_id = uuid4()
            session.add(
                TaskRow(
                    task_id=task_id,
                    objective=objective,
                    requested_by=self.actor_id,
                    created_at=self.clock.utc_now(),
                )
            )
            return task_id

        return await self._run(work)

    async def create_plan(self, *, task_id: UUID) -> UUID:
        def work(session: Session) -> UUID:
            self._task(session, task_id, lock=True)
            version = (
                session.scalar(
                    select(func.max(PlanRow.version_no)).where(
                        PlanRow.task_id == task_id
                    )
                )
                or 0
            )
            plan_id = uuid4()
            session.add(
                PlanRow(
                    plan_version_id=plan_id,
                    task_id=task_id,
                    version_no=version + 1,
                    status="DRAFT",
                    created_at=self.clock.utc_now(),
                )
            )
            return plan_id

        return await self._run(work)

    async def initialize_action(self, *, action: ActionDefinition) -> ActionContext:
        def work(session: Session) -> ActionContext:
            plan = PlanRepository(session).get(action.plan_version_id, lock=True)
            self._task(session, plan.task_id)
            if plan.status != "DRAFT":
                raise InvalidTransition("action creation requires draft")
            row = ActionRow(**action.model_dump())
            session.add(row)
            session.flush()
            session.add(
                LedgerRow(
                    action_node_id=row.action_node_id, updated_at=self.clock.utc_now()
                )
            )
            session.flush()
            return self._context(session, row)

        return await self._run(work)

    async def add_dependency(
        self, *, plan_version_id: UUID, action_node_id: UUID, depends_on_id: UUID
    ) -> None:
        def work(session: Session) -> None:
            plan = PlanRepository(session).get(plan_version_id, lock=True)
            self._task(session, plan.task_id)
            if plan.status != "DRAFT":
                raise InvalidTransition("published dependencies immutable")
            session.add(
                DependencyRow(
                    plan_version_id=plan_version_id,
                    action_node_id=action_node_id,
                    depends_on_id=depends_on_id,
                )
            )
            session.flush()

        await self._run(work)

    async def remove_dependency(
        self, *, plan_version_id: UUID, action_node_id: UUID, depends_on_id: UUID
    ) -> bool:
        """Delete a draft edge. Return False if the edge is already absent."""

        def work(session: Session) -> bool:
            plan = PlanRepository(session).get(plan_version_id, lock=True)
            self._task(session, plan.task_id)
            if plan.status != "DRAFT":
                raise InvalidTransition("published dependencies immutable")
            edge = session.get(
                DependencyRow, (plan_version_id, action_node_id, depends_on_id)
            )
            if edge is None:
                return False
            session.delete(edge)
            return True

        return await self._run(work)

    async def publish_plan(self, *, plan_version_id: UUID) -> None:
        def work(session: Session) -> None:
            target = PlanRepository(session).get(plan_version_id)
            self._task(session, target.task_id, lock=True)
            target = session.scalars(
                select(PlanRow)
                .where(PlanRow.plan_version_id == plan_version_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            ).one()
            if target.status != "DRAFT":
                raise InvalidTransition("only draft can be published")
            nodes = set(
                session.scalars(
                    select(ActionRow.action_node_id).where(
                        ActionRow.plan_version_id == plan_version_id
                    )
                )
            )
            edges = session.scalars(
                select(DependencyRow).where(
                    DependencyRow.plan_version_id == plan_version_id
                )
            ).all()
            pending = {node: set() for node in nodes}
            for edge in edges:
                pending[edge.action_node_id].add(edge.depends_on_id)
            while pending:
                ready = {node for node, deps in pending.items() if not deps}
                if not ready:
                    raise InvalidTransition("plan contains a cycle")
                pending = {
                    node: deps - ready
                    for node, deps in pending.items()
                    if node not in ready
                }
            active = session.scalar(
                select(PlanRow).where(
                    PlanRow.task_id == target.task_id, PlanRow.status == "ACTIVE"
                )
            )
            if active is not None:
                active.status = "SUPERSEDED"
                session.flush()
            target.status = "ACTIVE"
            session.flush()

        await self._run(work)

    async def start_execution(
        self, *, task_id: UUID, action_node_id: UUID
    ) -> WriterLease:
        def work(session: Session) -> WriterLease:
            plan_id = session.scalars(
                select(ActionRow.plan_version_id).where(
                    ActionRow.action_node_id == action_node_id
                )
            ).one()
            # Shared across starts, exclusive against publishing a replacement.
            status = session.scalars(
                select(PlanRow.status)
                .where(PlanRow.plan_version_id == plan_id, PlanRow.task_id == task_id)
                .with_for_update(read=True)
            ).one_or_none()
            if status is None:
                raise ReferenceError("action/task mismatch")
            self._task(session, task_id)
            if status != "ACTIVE":
                raise InvalidTransition("execution requires active plan")
            action = self._action(session, action_node_id, task_id)
            if action.active_execution_id is not None:
                raise ActionWriterConflict(
                    "existing execution must finish or be resumed"
                )
            number = (
                session.scalar(
                    select(func.max(ResultRow.execution_no)).where(
                        ResultRow.action_node_id == action_node_id
                    )
                )
                or 0
            )
            execution_id = uuid4()
            session.add(
                ResultRow(
                    execution_id=execution_id,
                    action_node_id=action_node_id,
                    execution_no=number + 1,
                    started_at=self.clock.utc_now(),
                )
            )
            session.flush()
            action.current_status_snapshot = "RUNNING"
            action.latest_execution_id = execution_id
            action.snapshot_updated_at = self.clock.utc_now()
            action.status_summary = ""
            return self._grant(session, action, execution_id)

        return await self._run(work)

    async def resume_execution(
        self, *, task_id: UUID, execution_id: UUID
    ) -> WriterLease:
        def work(session: Session) -> WriterLease:
            result = ResultRepository(session).get(execution_id)
            action = self._action(session, result.action_node_id, task_id)
            session.refresh(result)
            if (
                result.completed_at is not None
                or action.active_execution_id != execution_id
            ):
                raise InvalidTransition("cannot resume closed execution")
            if (
                action.lease_expires_at is not None
                and action.lease_expires_at > self.clock.utc_now()
            ):
                raise ActionWriterConflict("writer still owns lease")
            return self._grant(session, action, execution_id)

        return await self._run(work)

    async def renew_lease(self, *, lease: WriterLease) -> WriterLease:
        def work(session: Session) -> WriterLease:
            action = self._writer(session, lease)
            action.lease_expires_at = self.clock.utc_now() + timedelta(
                seconds=self.lease_seconds
            )
            session.flush()
            return self._lease(action)

        return await self._run(work)

    async def update_ledger(
        self, *, update: LedgerUpdate, lease: WriterLease
    ) -> ActionLedger:
        def work(session: Session) -> ActionLedger:
            # 串行化同 update_id，即使被错误复用到另一行动也不会竞争唯一键后泄漏结果。
            session.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": update.update_id.int % (2**63 - 1)},
            )
            action = self._action(session, update.action_node_id)
            if (
                lease.action_node_id != update.action_node_id
                or lease.execution_id != update.execution_id
            ):
                raise ReferenceError("update/writer mismatch")
            payload = update.model_dump(mode="json")
            repo = LedgerRepository(session)
            previous = repo.previous(update.update_id)
            if previous is not None:
                if (
                    previous.request_payload != payload
                    or previous.modified_by != self.actor_id
                ):
                    raise IdempotencyConflict(
                        "update_id already bound to a different request"
                    )
                # 已提交请求的只读确认允许租约过期；不会取得写入权。
                return ActionLedger(
                    action_node_id=previous.action_node_id,
                    revision=previous.revision,
                    items=previous.items,
                    updated_at=previous.created_at,
                )
            self._writer(session, lease)
            ledger = repo.get(action.action_node_id)
            if ledger.revision != update.expected_revision:
                raise LedgerRevisionConflict("expected_revision does not match")
            ids = [item.item_id for item in update.items]
            if len(ids) != len(set(ids)):
                raise ValueError("duplicate LedgerItem id")
            refs = update.artifact_refs + [
                ref for item in update.items for ref in item.artifact_refs
            ]
            self._refs(session, action, refs)
            items = [item.model_dump(mode="json") for item in update.items]
            before = {str(item["item_id"]): item for item in ledger.items}
            after = {str(item["item_id"]): item for item in items}
            diff = {
                "added": [v for k, v in after.items() if k not in before],
                "removed": [v for k, v in before.items() if k not in after],
                "changed": [
                    {"before": before[k], "after": v}
                    for k, v in after.items()
                    if k in before and before[k] != v
                ],
                "order": [str(item.item_id) for item in update.items],
            }
            now = self.clock.utc_now()
            revision = RevisionRow(
                action_node_id=action.action_node_id,
                revision=ledger.revision + 1,
                base_revision=ledger.revision,
                update_id=update.update_id,
                execution_id=update.execution_id,
                request_payload=payload,
                diff=diff,
                items=items,
                modified_by=self.actor_id,
                artifact_refs=[str(ref) for ref in refs],
                created_at=now,
            )
            ledger.revision += 1
            ledger.items = items
            ledger.updated_at = now
            session.add(revision)
            session.flush()
            # 在最终写入边界再次核验数据库时钟；失败会回滚快照及 Revision。
            self._writer(session, lease)
            return ActionLedger.model_validate(ledger)

        return await self._run(work)

    async def append_artifact(
        self, *, artifact: Artifact, lease: WriterLease
    ) -> Artifact:
        def work(session: Session) -> Artifact:
            action = self._writer(session, lease)
            if (
                artifact.execution_id != lease.execution_id
                or artifact.producer_id != self.producer_id
                or artifact.producer_kind != self.producer_kind
            ):
                raise ReferenceError("artifact execution/producer mismatch")
            refs = artifact.references + (
                [artifact.supersedes_artifact_id]
                if artifact.supersedes_artifact_id
                else []
            )
            self._refs(session, action, refs)
            values = artifact.model_dump()
            values["references"] = [str(ref) for ref in artifact.references]
            # created_at 是入库时间；来源事件时间应在 content 中保留。
            values["created_at"] = self.clock.utc_now()
            row = ArtifactRow(**values)
            session.add(row)
            session.flush()
            self._writer(session, lease)
            return Artifact.model_validate(row)

        return await self._run(work)

    async def finish_execution(
        self, *, lease: WriterLease, completion: Completion
    ) -> ResultBlock:
        def work(session: Session) -> ResultBlock:
            action = self._writer(session, lease)
            result = ResultRepository(session).get(lease.execution_id)
            if result.completed_at is not None:
                raise InvalidTransition("execution already closed")
            result.execution_status = completion.execution_status
            result.end_reason = completion.end_reason
            result.output_refs = completion.output_refs
            result.observed_effects = completion.observed_effects
            result.status_summary = completion.status_summary
            # Database wall time can move backwards during a run.
            result.completed_at = max(result.started_at, self.clock.utc_now())
            session.flush()
            self._writer(session, lease)
            action.latest_execution_id = result.execution_id
            action.current_status_snapshot = (
                "PAUSED" if result.end_reason == "YIELDED" else result.execution_status
            )
            action.status_summary = result.status_summary
            action.snapshot_updated_at = self.clock.utc_now()
            action.active_execution_id = None
            action.writer_token = None
            action.lease_expires_at = None
            session.flush()
            return ResultBlock.model_validate(result)

        return await self._run(work)

    async def accept_result(
        self, *, lease: WriterLease, completion: Completion
    ) -> ResultBlock:
        """Persist the supplied completion, update the snapshot and release the lease.

        This is the finish_execution transaction. It does not verify evidence
        sufficiency, the Agent's reasoning, or the external business outcome.
        """
        return await self.finish_execution(lease=lease, completion=completion)

    async def rebuild_snapshot(
        self, *, task_id: UUID, action_node_id: UUID
    ) -> ActionNode:
        def work(session: Session) -> ActionNode:
            action = self._action(session, action_node_id, task_id)
            rows = ResultRepository(session).for_action(action_node_id)
            latest = rows[-1] if rows else None
            action.latest_execution_id = latest.execution_id if latest else None
            action.current_status_snapshot = (
                (
                    "PAUSED"
                    if latest.end_reason == "YIELDED"
                    else latest.execution_status
                )
                if latest
                else "READY"
            )
            action.status_summary = latest.status_summary if latest else None
            action.snapshot_updated_at = self.clock.utc_now()
            session.flush()
            return ActionNode.model_validate(action)

        return await self._run(work)

    async def read_context(
        self, *, task_id: UUID, action_node_id: UUID, since_revision: int | None = None
    ) -> ActionContext:
        return await self._run(
            lambda session: self._context(
                session, self._action(session, action_node_id, task_id), since_revision
            )
        )

    async def get_action_node(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionNode:
        def work(session: Session) -> ActionNode:
            # Check the trusted task before inspecting an action reference.
            try:
                self._task(session, task_id)
            except NoResultFound:
                raise PermissionError("task unavailable") from None
            action = session.scalars(
                select(ActionRow)
                .join(PlanRow)
                .where(
                    ActionRow.action_node_id == action_node_id,
                    PlanRow.plan_version_id == plan_version_id,
                    PlanRow.task_id == task_id,
                )
            ).one()
            return ActionNode.model_validate(action)

        return await self._run(work)

    async def review_plan(self, *, task_id: UUID, plan_version_id: UUID) -> dict:
        def work(session: Session) -> dict:
            self._task(session, task_id)
            scoped = select(PlanRow.plan_version_id).where(
                PlanRow.task_id == task_id, PlanRow.plan_version_id == plan_version_id
            )
            nodes = session.scalars(
                select(ActionRow)
                .where(ActionRow.plan_version_id.in_(scoped))
                .order_by(ActionRow.action_node_id)
            )
            edges = session.scalars(
                select(DependencyRow)
                .where(DependencyRow.plan_version_id.in_(scoped))
                .order_by(DependencyRow.action_node_id, DependencyRow.depends_on_id)
            )
            return {
                "nodes": [
                    {
                        "id": str(n.action_node_id),
                        "goal": n.goal[:180],
                        "status": n.current_status_snapshot,
                        "result": (n.status_summary or "")[:200],
                    }
                    for n in nodes
                ],
                "dependencies": [
                    [str(e.action_node_id), str(e.depends_on_id)] for e in edges
                ],
            }

        return await self._run(work)

    async def read_ledger(
        self, *, task_id: UUID, plan_version_id: UUID, action_node_id: UUID
    ) -> ActionLedger:
        def work(session: Session) -> ActionLedger:
            action = self._action(session, action_node_id, task_id, lock=False)
            if action.plan_version_id != plan_version_id:
                raise ReferenceError("plan mismatch")
            try:
                row = LedgerRepository(session).get(action_node_id)
            except NoResultFound:
                raise LedgerMissingError("ledger_missing") from None
            return ActionLedger.model_validate(row)

        return await self._run(work)

    async def read_repair_source(
        self, *, task_id: UUID, action_node_id: UUID, execution_id: UUID
    ) -> RepairSource:
        def work(session: Session) -> RepairSource:
            session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
            return self._repair_source(session, task_id, action_node_id, execution_id)

        return await self._run(work)

    @staticmethod
    def _invalid_artifact_ids(
        session: Session,
        task_id: UUID,
        action_node_id: UUID,
        artifacts: Sequence[ArtifactRow],
    ) -> set[UUID]:
        invalid = {
            ref
            for ref in session.scalars(
                select(ArtifactRow.supersedes_artifact_id)
                .join(ResultRow)
                .where(
                    ResultRow.action_node_id == action_node_id,
                    ArtifactRow.supersedes_artifact_id.in_(
                        [artifact.artifact_id for artifact in artifacts]
                    ),
                )
            )
            if ref is not None
        }
        captures = {
            artifact.artifact_id: ref
            for artifact in artifacts
            if isinstance(artifact.content, dict)
            and isinstance(capture := artifact.content.get("preflight_capture"), dict)
            and isinstance(ref := capture.get("capture_ref"), str)
        }
        if captures:
            capture_ref = PermissionEventRow.data["capture_ref"].astext
            invalidated = set(
                session.scalars(
                    select(capture_ref).where(
                        PermissionEventRow.task_id == task_id,
                        PermissionEventRow.kind == "PREFLIGHT_EVENT_REVIEW",
                        PermissionEventRow.data["review"]["reason"].astext == RECAPTURE,
                        capture_ref.in_(set(captures.values())),
                    )
                )
            )
            invalid.update(
                ref for ref, capture in captures.items() if capture in invalidated
            )
        permission = session.get(PermissionStateRow, task_id)
        if permission is not None and (record := permission.state.get("snapshot")):
            snapshot = Snapshot.model_validate(record)
            invalid.update(snapshot.revoked_evidence)
            if snapshot.capture_artifact_id and permission.state.get(
                "invalidated_snapshot_id"
            ) == str(snapshot.snapshot_id):
                invalid.add(snapshot.capture_artifact_id)
        return invalid

    def _repair_source(
        self, session: Session, task_id: UUID, action_node_id: UUID, execution_id: UUID
    ) -> RepairSource:
        action = self._action(session, action_node_id, task_id, lock=False)
        ledger = LedgerRepository(session).get(action_node_id)
        executions = ResultRepository(session).for_action(action_node_id, execution_id)
        artifacts = ArtifactRepository(session).for_action(action_node_id, execution_id)
        invalid = self._invalid_artifact_ids(
            session, task_id, action_node_id, artifacts
        )
        audit = session.scalars(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == task_id,
                PermissionEventRow.data["repair_execution_id"].astext
                == str(execution_id),
                PermissionEventRow.data["action_node_id"].astext == str(action_node_id),
                PermissionEventRow.kind.in_((RECEIPT_EVENT, CLAIM_ADJUDICATION_EVENT)),
            )
            .order_by(PermissionEventRow.sequence)
        ).all()
        return RepairSource(
            action=ActionNode.model_validate(action),
            ledger=ActionLedger.model_validate(ledger),
            execution=ResultBlock.model_validate(executions[0]) if executions else None,
            artifacts=[Artifact.model_validate(artifact) for artifact in artifacts],
            invalid_artifact_ids=invalid,
            claim_receipts=[
                ClaimAuditEvent.model_validate(row, from_attributes=True)
                for row in audit
                if row.kind == RECEIPT_EVENT
            ],
            claim_adjudications=[
                ClaimAuditEvent.model_validate(row, from_attributes=True)
                for row in audit
                if row.kind == CLAIM_ADJUDICATION_EVENT
            ],
        )

    @staticmethod
    def _append_claim_event(
        session, task_id, action_node_id, execution_id, kind, event_id, at, data
    ):
        # Caller holds the Task lock used by PermissionRuntime's event sequence.
        sequence = (
            session.scalar(
                select(func.max(PermissionEventRow.sequence)).where(
                    PermissionEventRow.task_id == task_id
                )
            )
            or 0
        )
        session.add(
            PermissionEventRow(
                event_id=event_id,
                task_id=task_id,
                kind=kind,
                sequence=sequence + 1,
                occurred_at=at,
                data={
                    "repair_execution_id": str(execution_id),
                    "action_node_id": str(action_node_id),
                    **data,
                },
            )
        )
        permission_state = session.get(PermissionStateRow, task_id)
        if permission_state is not None:
            permission_state.state = {
                **permission_state.state,
                "sequence": sequence + 1,
            }

    async def read_claim_evidence(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        execution_id: UUID,
        artifact_id: UUID,
        principal: Principal,
        tool_call_id: str,
    ) -> ReadReceiptResponse:
        """Authenticated application read scoped to a current Investigation execution."""
        if (
            principal.actor_id != self.actor_id
            or principal.role != "INVESTIGATION_AGENT"
        ):
            raise PermissionError("Investigation principal required")

        def work(session: Session) -> ReadReceiptResponse:
            self._task(session, task_id, lock=True)
            action = self._action(session, action_node_id, task_id, lock=False)
            if action.latest_execution_id != execution_id or action.action_type not in {
                "DIAGNOSE",
                "INVESTIGATE",
            }:
                raise ReferenceError("Investigation execution unavailable")
            rows = ArtifactRepository(session).for_action(
                action_node_id, execution_id, artifact_ids=(artifact_id,)
            )
            if not rows or rows[0].artifact_type not in {"OBSERVATION", "EVIDENCE"}:
                raise ReferenceError("Investigation evidence unavailable")
            row = rows[0]
            receipt_id = uuid4()
            now = self.clock.utc_now()
            receipt, response = create_receipt(
                receipt_id=receipt_id,
                task_id=task_id,
                request_id=action_node_id,
                challenge_id=execution_id,
                principal=principal,
                artifact_id=artifact_id,
                tool_call_id=tool_call_id,
                created_at=now,
                source=row.source,
                content=row.content,
                kind="TEXT_EXCERPT",
                secrets=configured_secrets(),
            )
            self._append_claim_event(
                session,
                task_id,
                action_node_id,
                execution_id,
                RECEIPT_EVENT,
                receipt_id,
                now,
                {
                    "purpose": CLAIM_RECEIPT_PURPOSE,
                    "actor": principal.model_dump(mode="json"),
                    "receipt": receipt.model_dump(mode="json"),
                },
            )
            return response

        return await self._run(work)

    async def _record_claim_adjudication(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        adjudication: ClaimAdjudication,
        expected_source: RepairSource,
    ) -> UUID:
        execution_id = adjudication.investigation_execution_id
        data = adjudication.model_dump(mode="json")
        event_id = uuid5(execution_id, source_digest(data))

        def work(session: Session) -> UUID:
            self._task(session, task_id, lock=True)
            action = self._action(session, action_node_id, task_id, lock=True)
            ledger = LedgerRepository(session).get(action_node_id)
            if (
                action.latest_execution_id != execution_id
                or ledger.revision != adjudication.ledger_revision
            ):
                raise LedgerRevisionConflict(
                    "Investigation changed before adjudication publication"
                )
            current = self._repair_source(
                session, task_id, action_node_id, execution_id
            )
            if current.model_copy(
                update={"claim_adjudications": []}
            ) != expected_source.model_copy(update={"claim_adjudications": []}):
                raise LedgerRevisionConflict(
                    "Claim evidence changed before adjudication publication"
                )
            if session.get(PermissionEventRow, event_id) is None:
                self._append_claim_event(
                    session,
                    task_id,
                    action_node_id,
                    execution_id,
                    CLAIM_ADJUDICATION_EVENT,
                    event_id,
                    self.clock.utc_now(),
                    {"adjudication": data},
                )
            return event_id

        return await self._run(work)

    async def _record_prepared_repair(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        execution_id: UUID,
        proposal: dict[str, JsonValue],
        expected_source: RepairSource,
        timeout_seconds: float,
    ) -> UUID:
        """Store the host's Prepare-only proposal in the append-only audit."""
        kind = "REPAIR_PROPOSAL_PREPARED"
        event_id = uuid5(execution_id, f"{kind}:{source_digest(proposal)}")

        def work(session: Session) -> UUID:
            timeout = f"{max(1, int(timeout_seconds * 1000))}ms"
            session.execute(
                text(
                    "SELECT set_config('lock_timeout', :timeout, true), "
                    "set_config('statement_timeout', :timeout, true)"
                ),
                {"timeout": timeout},
            )
            self._task(session, task_id, lock=True)
            self._action(session, action_node_id, task_id, lock=True)
            if (
                self._repair_source(session, task_id, action_node_id, execution_id)
                != expected_source
            ):
                raise LedgerRevisionConflict(
                    "Investigation changed before proposal publication"
                )
            if session.get(PermissionEventRow, event_id) is None:
                self._append_claim_event(
                    session,
                    task_id,
                    action_node_id,
                    execution_id,
                    kind,
                    event_id,
                    self.clock.utc_now(),
                    {"proposal": proposal},
                )
            return event_id

        return await self._run(work)

    async def list_result_blocks(
        self,
        *,
        task_id: UUID,
        plan_version_id: UUID,
        action_node_id: UUID,
        execution_id: UUID | None = None,
        limit: int | None = None,
    ) -> list[ResultBlock]:
        def work(session: Session) -> list[ResultBlock]:
            action = self._action(session, action_node_id, task_id, lock=False)
            if action.plan_version_id != plan_version_id:
                raise ReferenceError("plan mismatch")
            return [
                ResultBlock.model_validate(row)
                for row in ResultRepository(session).for_action(
                    action_node_id, execution_id, limit=limit
                )
            ]

        return await self._run(work)

    async def list_artifacts(
        self,
        *,
        task_id: UUID,
        action_node_id: UUID,
        execution_id: UUID | None = None,
        artifact_ids: tuple[UUID, ...] | None = None,
        valid_only: bool = False,
    ) -> list[Artifact]:
        def work(session: Session) -> list[Artifact]:
            self._action(session, action_node_id, task_id, lock=False)
            artifacts = ArtifactRepository(session).for_action(
                action_node_id, execution_id, artifact_ids=artifact_ids
            )
            invalid = (
                self._invalid_artifact_ids(session, task_id, action_node_id, artifacts)
                if valid_only and artifacts
                else set()
            )
            return [
                Artifact.model_validate(row)
                for row in artifacts
                if row.artifact_id not in invalid
            ]

        return await self._run(work)
