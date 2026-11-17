"""真实 PostgreSQL 集成测试；每次会话新建专用数据库，不清空已有库。"""

import asyncio
import os
import subprocess
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from sqlalchemy import Connection, Engine, event, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Mapper, Session, sessionmaker
from sqlalchemy.pool import QueuePool

from agent.context_models import (
    ContextDataIntegrityError,
    ContextPermissionError,
    ContextReferenceError,
    ContextRequest,
    ContextScope,
    ContextStatus,
    FreshnessRequirement,
    FreshnessStatus,
    NeedType,
)
from agent.context_service import ContextService
from runtime.database import DatabaseSettings, create_database
from runtime.models import (
    Base,
    DependencyRow,
    LedgerRow,
    PlanRow,
    ResultRow,
    RevisionRow,
)
from runtime.result_store import (
    ActionDefinition,
    ActionLedger,
    ActionWriterConflict,
    Artifact,
    Completion,
    IdempotencyConflict,
    InvalidTransition,
    LedgerItem,
    LedgerRevisionConflict,
    LedgerUpdate,
    ReferenceError,
    ResultBlock,
    ResultStore,
    WriterLease,
)
from runtime.service import PostgresRuntime

Database = tuple[Engine, sessionmaker[Session]]

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="module")
def database() -> Iterator[tuple[Engine, sessionmaker[Session]]]:
    url = os.getenv("RUNTIME_TEST_DATABASE_URL")
    if not url:
        pytest.skip(
            "Set RUNTIME_TEST_DATABASE_URL to a dedicated local PostgreSQL test server"
        )
    engine, _ = create_database(DatabaseSettings(url))
    if not (engine.url.database or "").endswith("_test") or engine.url.host not in {
        "127.0.0.1",
        "localhost",
    }:
        raise ValueError("Tests require an explicitly named local *_test database")
    name = "af_test_" + uuid4().hex
    # 不复用开发数据库：创建本次测试专属空库。
    raw = engine.raw_connection()
    try:
        connection = raw.driver_connection
        assert connection is not None
        connection.autocommit = True
        connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    finally:
        raw.close()
    test_url = engine.url.set(database=name).render_as_string(hide_password=False)
    env = dict(os.environ, DATABASE_URL=test_url)
    import sys

    for _ in range(2):
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
    subprocess.run(
        [sys.executable, "-m", "alembic", "check"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    test_engine, sessions = create_database(DatabaseSettings(test_url))
    try:
        yield test_engine, sessions
    finally:
        test_engine.dispose()
        engine.dispose()
    # 保留测试库便于审查；不删除任何已有数据或 Docker volume。


@pytest.fixture
def runtime(database: tuple[Engine, sessionmaker[Session]]) -> PostgresRuntime:
    return PostgresRuntime(database[1], actor_id="integration-test", lease_seconds=30)


async def setup_action(
    runtime: PostgresRuntime, *, publish: bool = True
) -> tuple[UUID, UUID, UUID]:
    task = await runtime.create_task(objective="调查取消超时")
    plan = await runtime.create_plan(task_id=task)
    action = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=action,
            plan_version_id=plan,
            action_type="INVESTIGATE",
            goal="确认事实",
            description="只读调查",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    if publish:
        await runtime.publish_plan(plan_version_id=plan)
    return task, plan, action


def update_for(lease: WriterLease, revision: int = 0) -> LedgerUpdate:
    return LedgerUpdate(
        action_node_id=lease.action_node_id,
        execution_id=lease.execution_id,
        update_id=uuid4(),
        expected_revision=revision,
        items=[],
        artifact_refs=[],
    )


async def test_schema_and_migration(
    database: Database, runtime: PostgresRuntime
) -> None:
    engine, _ = database
    with engine.connect() as conn:
        assert conn.scalar(text("SHOW server_version_num")) is not None
        tables = conn.scalars(
            text("SELECT tablename FROM pg_tables WHERE schemaname='runtime'")
        ).all()
        assert set(tables) == {table.name for table in Base.metadata.tables.values()}
        assert len(tables) == 8
        assert (
            conn.scalar(text("SELECT version_num FROM alembic_version"))
            == "0002_draft_dependency_delete"
        )
    contract: ResultStore = runtime
    assert contract is runtime


async def test_ledger_initialization_and_update(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    assert (
        await runtime.read_context(task_id=task, action_node_id=action)
    ).ledger.revision == 0
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    updated = await runtime.update_ledger(update=update_for(lease), lease=lease)
    assert updated.revision == 1
    context = await runtime.read_context(task_id=task, action_node_id=action)
    assert len(context.ledger_revisions) == 1


async def test_concurrent_occ_and_atomic_conflict(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    outcomes = await asyncio.gather(
        *(
            runtime.update_ledger(update=update_for(lease), lease=lease)
            for _ in range(2)
        ),
        return_exceptions=True,
    )
    assert sum(isinstance(result, LedgerRevisionConflict) for result in outcomes) == 1
    context = await runtime.read_context(task_id=task, action_node_id=action)
    assert context.ledger.revision == 1
    assert len(context.ledger_revisions) == 1


async def test_update_id_retry_returns_original_success(
    runtime: PostgresRuntime,
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    request = update_for(lease)
    first = await runtime.update_ledger(update=request, lease=lease)
    await runtime.update_ledger(update=update_for(lease, 1), lease=lease)
    assert await runtime.update_ledger(update=request, lease=lease) == first
    with pytest.raises(IdempotencyConflict):
        await runtime.update_ledger(
            update=request.model_copy(update={"expected_revision": 2}), lease=lease
        )
    assert (
        await runtime.read_context(task_id=task, action_node_id=action)
    ).ledger.revision == 2


async def test_parallel_identical_update(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    request = update_for(lease)
    a, b = await asyncio.gather(
        runtime.update_ledger(update=request, lease=lease),
        runtime.update_ledger(update=request, lease=lease),
    )
    assert a == b and a.revision == 1


async def test_commit_response_loss(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    request = update_for(lease)

    async def deliver() -> None:
        await runtime.update_ledger(update=request, lease=lease)
        # 注入点在真实数据库 commit 后、向调用方返回之前。
        raise ConnectionError("response lost after commit")

    with pytest.raises(ConnectionError):
        await deliver()
    assert (await runtime.update_ledger(update=request, lease=lease)).revision == 1
    assert (
        len(
            (
                await runtime.read_context(task_id=task, action_node_id=action)
            ).ledger_revisions
        )
        == 1
    )


async def test_transaction_connection_interrupted(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)

    def interrupt(
        mapper: Mapper[RevisionRow], connection: Connection, target: RevisionRow
    ) -> None:
        assert (
            connection.scalar(
                text(
                    "SELECT revision FROM runtime.action_ledgers WHERE action_node_id=:id"
                ),
                {"id": target.action_node_id},
            )
            == 1
        )
        connection.exec_driver_sql("SELECT pg_terminate_backend(pg_backend_pid())")

    event.listen(RevisionRow, "before_insert", interrupt)
    try:
        with pytest.raises(DBAPIError):
            await runtime.update_ledger(update=update_for(lease), lease=lease)
    finally:
        event.remove(RevisionRow, "before_insert", interrupt)
    context = await runtime.read_context(task_id=task, action_node_id=action)
    assert context.ledger.revision == 0 and context.ledger_revisions == []


async def test_single_writer_and_other_actions_parallel(
    runtime: PostgresRuntime,
) -> None:
    task, _, action = await setup_action(runtime)
    results = await asyncio.gather(
        *(
            runtime.start_execution(task_id=task, action_node_id=action)
            for _ in range(2)
        ),
        return_exceptions=True,
    )
    assert sum(isinstance(result, ActionWriterConflict) for result in results) == 1
    t2, _, a2 = await setup_action(runtime)
    assert (
        await runtime.start_execution(task_id=t2, action_node_id=a2)
    ).action_node_id == a2


def expire(database: Database, action: UUID) -> None:
    with database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.action_nodes SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE action_node_id=:id"
            ),
            {"id": action},
        )


async def test_takeover_and_fencing(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    old = await runtime.start_execution(task_id=task, action_node_id=action)
    with pytest.raises(ActionWriterConflict):
        await runtime.resume_execution(task_id=task, execution_id=old.execution_id)
    expire(database, action)
    with pytest.raises(ActionWriterConflict):
        await runtime.update_ledger(update=update_for(old), lease=old)
    new = await runtime.resume_execution(task_id=task, execution_id=old.execution_id)
    assert new.execution_id == old.execution_id
    assert new.lease_generation == old.lease_generation + 1
    assert new.writer_token != old.writer_token
    with pytest.raises(ActionWriterConflict):
        await runtime.update_ledger(update=update_for(old), lease=old)
    with pytest.raises(ActionWriterConflict):
        await runtime.finish_execution(
            lease=old,
            completion=Completion(execution_status="SUCCEEDED", end_reason="COMPLETED"),
        )
    assert (
        await runtime.update_ledger(update=update_for(new), lease=new)
    ).revision == 1


async def test_yield_new_round_and_late_result(runtime: PostgresRuntime) -> None:
    task, plan, action = await setup_action(runtime)
    first = await runtime.start_execution(task_id=task, action_node_id=action)
    await runtime.finish_execution(
        lease=first,
        completion=Completion(execution_status="UNKNOWN", end_reason="YIELDED"),
    )
    second = await runtime.start_execution(task_id=task, action_node_id=action)
    assert second.execution_id != first.execution_id
    await runtime.finish_execution(
        lease=second,
        completion=Completion(execution_status="SUCCEEDED", end_reason="COMPLETED"),
    )
    with pytest.raises(ActionWriterConflict):
        await runtime.accept_result(
            lease=first,
            completion=Completion(execution_status="FAILED", end_reason="COMPLETED"),
        )
    result = await runtime.get_action_node(
        task_id=task, plan_version_id=plan, action_node_id=action
    )
    assert (
        result.latest_execution_id == second.execution_id
        and result.current_status_snapshot == "SUCCEEDED"
    )
    history = await runtime.list_result_blocks(
        task_id=task, plan_version_id=plan, action_node_id=action
    )
    assert [row.execution_no for row in history] == [1, 2]


async def test_snapshot_rebuild(database: Database, runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    await runtime.finish_execution(
        lease=lease,
        completion=Completion(
            execution_status="SUCCEEDED",
            end_reason="COMPLETED",
            status_summary="confirmed",
        ),
    )
    with database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.action_nodes SET current_status_snapshot='UNKNOWN', latest_execution_id=NULL WHERE action_node_id=:id"
            ),
            {"id": action},
        )
    rebuilt = await runtime.rebuild_snapshot(task_id=task, action_node_id=action)
    assert rebuilt.current_status_snapshot == "SUCCEEDED"
    assert (
        rebuilt.latest_execution_id == lease.execution_id
        and rebuilt.status_summary == "confirmed"
    )


async def test_artifact_append_references_and_immutable_history(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    first = Artifact(
        artifact_id=uuid4(),
        execution_id=lease.execution_id,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="integration-test",
        producer_kind="AGENT",
        created_at=datetime.now(UTC),
        content={},
        references=[],
    )
    stored = await runtime.append_artifact(artifact=first, lease=lease)
    corrected = first.model_copy(
        update={
            "artifact_id": uuid4(),
            "references": [stored.artifact_id],
            "supersedes_artifact_id": stored.artifact_id,
        }
    )
    await runtime.append_artifact(artifact=corrected, lease=lease)
    assert len(await runtime.list_artifacts(task_id=task, action_node_id=action)) == 2
    with pytest.raises(IntegrityError), database[0].begin() as conn:
        conn.execute(
            text("UPDATE runtime.artifacts SET content='{}' WHERE artifact_id=:id"),
            {"id": stored.artifact_id},
        )
    with pytest.raises(ReferenceError):
        await runtime.append_artifact(
            artifact=first.model_copy(
                update={"artifact_id": uuid4(), "references": [uuid4()]}
            ),
            lease=lease,
        )


async def test_dag_constraints_and_cycle(runtime: PostgresRuntime) -> None:
    _task, plan, action = await setup_action(runtime, publish=False)
    _, _other_plan, other = await setup_action(runtime, publish=False)
    with pytest.raises(IntegrityError):
        await runtime.add_dependency(
            plan_version_id=plan, action_node_id=action, depends_on_id=other
        )
    with pytest.raises(IntegrityError):
        await runtime.add_dependency(
            plan_version_id=plan, action_node_id=action, depends_on_id=action
        )
    second = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=second,
            plan_version_id=plan,
            action_type="READ",
            goal="g",
            description="d",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await runtime.add_dependency(
        plan_version_id=plan, action_node_id=action, depends_on_id=second
    )
    await runtime.add_dependency(
        plan_version_id=plan, action_node_id=second, depends_on_id=action
    )
    with pytest.raises(InvalidTransition):
        await runtime.publish_plan(plan_version_id=plan)


async def test_plan_publish_concurrency_and_immutability(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, plan, action = await setup_action(runtime)
    p2, p3 = await asyncio.gather(
        runtime.create_plan(task_id=task), runtime.create_plan(task_id=task)
    )
    await asyncio.gather(
        runtime.publish_plan(plan_version_id=p2),
        runtime.publish_plan(plan_version_id=p3),
    )
    with database[1]() as session:
        assert (
            len(
                session.scalars(
                    select(PlanRow).where(
                        PlanRow.task_id == task, PlanRow.status == "ACTIVE"
                    )
                ).all()
            )
            == 1
        )
    with pytest.raises(IntegrityError), database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.action_nodes SET goal='changed' WHERE action_node_id=:id"
            ),
            {"id": action},
        )
    with pytest.raises(InvalidTransition):
        await runtime.add_dependency(
            plan_version_id=plan, action_node_id=action, depends_on_id=action
        )


async def test_fk_unique_and_closed_results(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    with pytest.raises(IntegrityError), database[1].begin() as session:
        session.add(
            ResultRow(execution_id=uuid4(), action_node_id=action, execution_no=1)
        )
    with pytest.raises(IntegrityError), database[1].begin() as session:
        session.add(LedgerRow(action_node_id=uuid4()))
    await runtime.finish_execution(
        lease=lease,
        completion=Completion(execution_status="SUCCEEDED", end_reason="COMPLETED"),
    )
    with pytest.raises(IntegrityError), database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.result_blocks SET execution_status='FAILED' WHERE execution_id=:id"
            ),
            {"id": lease.execution_id},
        )


async def test_cross_task_access_rejected(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    stranger = PostgresRuntime(database[1], actor_id="someone-else")
    with pytest.raises(PermissionError):
        await stranger.read_context(task_id=task, action_node_id=action)


async def test_database_active_unique_and_cycle_guard(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, _ = await setup_action(runtime)
    draft = await runtime.create_plan(task_id=task)
    with pytest.raises(IntegrityError), database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.plan_versions SET status='ACTIVE' WHERE plan_version_id=:id"
            ),
            {"id": draft},
        )
    _, plan, first = await setup_action(runtime, publish=False)
    second = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=second,
            plan_version_id=plan,
            action_type="READ",
            goal="g",
            description="d",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await runtime.add_dependency(
        plan_version_id=plan, action_node_id=first, depends_on_id=second
    )
    await runtime.add_dependency(
        plan_version_id=plan, action_node_id=second, depends_on_id=first
    )
    with pytest.raises(IntegrityError), database[0].begin() as conn:
        conn.execute(
            text(
                "UPDATE runtime.plan_versions SET status='ACTIVE' WHERE plan_version_id=:id"
            ),
            {"id": plan},
        )


async def test_diff_and_ledger_reference_validation(runtime: PostgresRuntime) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    item = LedgerItem(
        item_id=uuid4(),
        question="状态？",
        status="OPEN",
        finding="待查询",
        artifact_refs=[],
    )
    request = update_for(lease).model_copy(update={"items": [item]})
    await runtime.update_ledger(update=request, lease=lease)
    revised = item.model_copy(update={"finding": "仍未知"})
    await runtime.update_ledger(
        update=update_for(lease, 1).model_copy(update={"items": [revised]}), lease=lease
    )
    context = await runtime.read_context(
        task_id=task, action_node_id=action, since_revision=1
    )
    assert len(context.ledger_revisions) == 1
    assert context.ledger_revisions[0].diff["changed"] == [
        {
            "before": item.model_dump(mode="json"),
            "after": revised.model_dump(mode="json"),
        }
    ]
    with pytest.raises(ReferenceError):
        await runtime.update_ledger(
            update=update_for(lease, 2).model_copy(update={"artifact_refs": [uuid4()]}),
            lease=lease,
        )
    assert (
        await runtime.read_context(task_id=task, action_node_id=action)
    ).ledger.revision == 2


async def test_cross_action_update_id_conflict(runtime: PostgresRuntime) -> None:
    t1, _, a1 = await setup_action(runtime)
    t2, _, a2 = await setup_action(runtime)
    l1, l2 = await asyncio.gather(
        runtime.start_execution(task_id=t1, action_node_id=a1),
        runtime.start_execution(task_id=t2, action_node_id=a2),
    )
    r1 = update_for(l1)
    await runtime.update_ledger(update=r1, lease=l1)
    with pytest.raises(IdempotencyConflict):
        await runtime.update_ledger(
            update=update_for(l2).model_copy(update={"update_id": r1.update_id}),
            lease=l2,
        )
    assert (
        await runtime.read_context(task_id=t2, action_node_id=a2)
    ).ledger.revision == 0


async def test_expired_lease_cannot_renew_or_append(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    renewed = await runtime.renew_lease(lease=lease)
    assert renewed.writer_token == lease.writer_token
    assert renewed.lease_expires_at >= lease.lease_expires_at
    expire(database, action)
    with pytest.raises(ActionWriterConflict):
        await runtime.renew_lease(lease=lease)
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=lease.execution_id,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="integration-test",
        producer_kind="AGENT",
        created_at=datetime.now(UTC),
        content={},
        references=[],
    )
    with pytest.raises(ActionWriterConflict):
        await runtime.append_artifact(artifact=artifact, lease=lease)


async def test_artifact_cross_task_and_producer_claim(runtime: PostgresRuntime) -> None:
    t1, _, a1 = await setup_action(runtime)
    t2, _, a2 = await setup_action(runtime)
    l1 = await runtime.start_execution(task_id=t1, action_node_id=a1)
    l2 = await runtime.start_execution(task_id=t2, action_node_id=a2)
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=l1.execution_id,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="integration-test",
        producer_kind="AGENT",
        created_at=datetime.now(UTC),
        content={},
        references=[],
    )
    await runtime.append_artifact(artifact=artifact, lease=l1)
    with pytest.raises(ReferenceError):
        await runtime.append_artifact(
            artifact=artifact.model_copy(
                update={
                    "artifact_id": uuid4(),
                    "execution_id": l2.execution_id,
                    "references": [artifact.artifact_id],
                }
            ),
            lease=l2,
        )
    with pytest.raises(ReferenceError):
        await runtime.append_artifact(
            artifact=artifact.model_copy(
                update={"artifact_id": uuid4(), "producer_kind": "EXTERNAL_SYSTEM"}
            ),
            lease=l1,
        )


async def test_different_actions_do_not_share_writer_lock(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, plan, first = await setup_action(runtime, publish=False)
    second = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=second,
            plan_version_id=plan,
            action_type="READ",
            goal="g",
            description="d",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    await runtime.publish_plan(plan_version_id=plan)
    # 保持第一个行动行锁；第二个行动必须能独立开始。
    with database[0].begin() as connection:
        connection.execute(
            text(
                "SELECT action_node_id FROM runtime.action_nodes WHERE action_node_id=:id FOR UPDATE"
            ),
            {"id": first},
        )
        lease = await asyncio.wait_for(
            runtime.start_execution(task_id=task, action_node_id=second), timeout=5
        )
        assert lease.action_node_id == second


async def test_revision_and_artifact_delete_are_rejected(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    await runtime.update_ledger(update=update_for(lease), lease=lease)
    with pytest.raises(IntegrityError), database[0].begin() as connection:
        connection.execute(
            text("DELETE FROM runtime.ledger_revisions WHERE action_node_id=:id"),
            {"id": action},
        )
    with pytest.raises(IntegrityError), database[0].begin() as connection:
        connection.execute(
            text(
                "UPDATE runtime.ledger_revisions SET modified_by='other' WHERE action_node_id=:id"
            ),
            {"id": action},
        )
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=lease.execution_id,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="integration-test",
        producer_kind="AGENT",
        created_at=datetime.now(UTC),
        content={},
        references=[],
    )
    await runtime.append_artifact(artifact=artifact, lease=lease)
    with pytest.raises(IntegrityError), database[0].begin() as connection:
        connection.execute(
            text("DELETE FROM runtime.artifacts WHERE artifact_id=:id"),
            {"id": artifact.artifact_id},
        )


async def test_start_waits_for_plan_replacement(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, plan, action = await setup_action(runtime)
    replacement = await runtime.create_plan(task_id=task)
    # Hold the same row updates as publication, before commit. A plain read here
    # would still see ACTIVE and incorrectly start the superseded plan.
    with database[0].begin() as connection:
        connection.execute(
            text(
                "UPDATE runtime.plan_versions SET status='SUPERSEDED' WHERE plan_version_id=:id"
            ),
            {"id": plan},
        )
        connection.execute(
            text(
                "UPDATE runtime.plan_versions SET status='ACTIVE' WHERE plan_version_id=:id"
            ),
            {"id": replacement},
        )
        pending = asyncio.create_task(
            runtime.start_execution(task_id=task, action_node_id=action)
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(pending), timeout=0.3)
    with pytest.raises(InvalidTransition, match="active plan"):
        await asyncio.wait_for(pending, timeout=5)


async def test_database_rejects_completed_execution_without_end_reason(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    with pytest.raises(IntegrityError), database[0].begin() as connection:
        connection.execute(
            text(
                "UPDATE runtime.result_blocks SET execution_status='SUCCEEDED', "
                "completed_at=clock_timestamp() WHERE execution_id=:id"
            ),
            {"id": lease.execution_id},
        )
    await runtime.finish_execution(
        lease=lease,
        completion=Completion(execution_status="SUCCEEDED", end_reason="COMPLETED"),
    )


async def test_completion_handles_database_clock_rollback(
    runtime: PostgresRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    task, plan, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    (started,) = await runtime.list_result_blocks(
        task_id=task,
        plan_version_id=plan,
        action_node_id=action,
    )
    monkeypatch.setattr(
        runtime, "_now", lambda session: started.started_at - timedelta(seconds=2)
    )
    result = await runtime.finish_execution(
        lease=lease,
        completion=Completion(execution_status="SUCCEEDED", end_reason="COMPLETED"),
    )
    assert result.completed_at == result.started_at


async def add_test_edge(
    runtime: PostgresRuntime, plan: UUID, action: UUID
) -> dict[str, UUID]:
    predecessor = uuid4()
    await runtime.initialize_action(
        action=ActionDefinition(
            action_node_id=predecessor,
            plan_version_id=plan,
            action_type="READ",
            goal="g",
            description="d",
            required_state={},
            preconditions=[],
            declared_effects={},
        )
    )
    edge = {
        "plan_version_id": plan,
        "action_node_id": action,
        "depends_on_id": predecessor,
    }
    await runtime.add_dependency(**edge)
    return edge


async def test_draft_dependency_can_be_removed_and_readded(
    database: Database, runtime: PostgresRuntime
) -> None:
    _, plan, action = await setup_action(runtime, publish=False)
    _, other_plan, other_action = await setup_action(runtime, publish=False)
    edge = await add_test_edge(runtime, plan, action)
    other_edge = await add_test_edge(runtime, other_plan, other_action)
    stranger = PostgresRuntime(database[1], actor_id="another-owner")
    with pytest.raises(PermissionError):
        await stranger.remove_dependency(**edge)
    assert await runtime.remove_dependency(**edge)
    assert not await runtime.remove_dependency(**edge)
    await runtime.add_dependency(**edge)
    with database[1]() as session:
        assert session.get(DependencyRow, edge) is not None
        assert session.get(DependencyRow, other_edge) is not None


@pytest.mark.parametrize("superseded", [False, True], ids=["active", "superseded"])
async def test_published_dependencies_cannot_be_removed(
    database: Database, runtime: PostgresRuntime, superseded: bool
) -> None:
    task, plan, action = await setup_action(runtime, publish=False)
    edge = await add_test_edge(runtime, plan, action)
    await runtime.publish_plan(plan_version_id=plan)
    if superseded:
        await runtime.publish_plan(
            plan_version_id=await runtime.create_plan(task_id=task)
        )

    with pytest.raises(InvalidTransition, match="published dependencies immutable"):
        await runtime.remove_dependency(**edge)
    with (
        pytest.raises(IntegrityError, match="published dependencies immutable"),
        database[0].begin() as conn,
    ):
        conn.execute(
            text(
                "DELETE FROM runtime.action_node_dependencies WHERE plan_version_id=:plan_version_id "
                "AND action_node_id=:action_node_id AND depends_on_id=:depends_on_id"
            ),
            edge,
        )
    with database[1]() as session:
        assert session.get(DependencyRow, edge) is not None


async def test_direct_dependency_delete_waits_for_publication(
    database: Database, runtime: PostgresRuntime
) -> None:
    _, plan, action = await setup_action(runtime, publish=False)
    edge = await add_test_edge(runtime, plan, action)
    with database[0].begin() as publisher:
        publisher.execute(
            text(
                "UPDATE runtime.plan_versions SET status='ACTIVE' WHERE plan_version_id=:id"
            ),
            {"id": plan},
        )
        with pytest.raises(DBAPIError) as failure, database[0].begin() as editor:
            editor.execute(text("SET LOCAL lock_timeout = '200ms'"))
            editor.execute(
                text(
                    "DELETE FROM runtime.action_node_dependencies WHERE plan_version_id=:plan_version_id "
                    "AND action_node_id=:action_node_id AND depends_on_id=:depends_on_id"
                ),
                edge,
            )
        assert getattr(failure.value.orig, "sqlstate", None) == "55P03"
    with database[1]() as session:
        assert session.get(DependencyRow, edge) is not None


async def test_lost_start_response_recovers_existing_execution(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    # Retain the dropped response only in the test harness to exercise stale writes.
    lost = await runtime.start_execution(task_id=task, action_node_id=action)
    context = await runtime.read_context(task_id=task, action_node_id=action)
    (result,) = context.result_blocks
    assert result.execution_id == lost.execution_id
    assert "writer_token" not in context.model_dump_json()
    assert str(lost.writer_token) not in context.model_dump_json()
    with pytest.raises(ActionWriterConflict):
        await runtime.start_execution(task_id=task, action_node_id=action)
    with pytest.raises(ActionWriterConflict):
        await runtime.resume_execution(task_id=task, execution_id=result.execution_id)

    expire(database, action)
    recovered = await runtime.resume_execution(
        task_id=task, execution_id=result.execution_id
    )
    assert recovered.execution_id == result.execution_id
    assert recovered.lease_generation == lost.lease_generation + 1
    assert recovered.writer_token != lost.writer_token
    with pytest.raises(ActionWriterConflict):
        await runtime.update_ledger(update=update_for(lost), lease=lost)
    assert (
        await runtime.update_ledger(update=update_for(recovered), lease=recovered)
    ).revision == 1
    assert (
        await runtime.read_context(task_id=task, action_node_id=action)
    ).result_blocks == [result]


async def test_lost_takeover_response_requires_lease_expiry(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, action = await setup_action(runtime)
    original = await runtime.start_execution(task_id=task, action_node_id=action)
    expire(database, action)
    lost = await runtime.resume_execution(
        task_id=task, execution_id=original.execution_id
    )
    with pytest.raises(ActionWriterConflict):
        await runtime.resume_execution(task_id=task, execution_id=original.execution_id)

    expire(database, action)
    recovered = await runtime.resume_execution(
        task_id=task, execution_id=original.execution_id
    )
    assert (
        recovered.lease_generation
        == lost.lease_generation + 1
        == original.lease_generation + 2
    )
    assert len({original.writer_token, lost.writer_token, recovered.writer_token}) == 3
    for stale in (original, lost):
        with pytest.raises(ActionWriterConflict):
            await runtime.update_ledger(update=update_for(stale), lease=stale)
    assert (
        await runtime.update_ledger(update=update_for(recovered), lease=recovered)
    ).revision == 1
    context = await runtime.read_context(task_id=task, action_node_id=action)
    assert [result.execution_id for result in context.result_blocks] == [
        original.execution_id
    ]


async def test_context_bundle_reads_postgres_with_scoped_artifacts(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, plan, action = await setup_action(runtime)
    lease = await runtime.start_execution(task_id=task, action_node_id=action)
    await runtime.update_ledger(update=update_for(lease), lease=lease)
    other_task, _, other_action = await setup_action(runtime)
    other_lease = await runtime.start_execution(
        task_id=other_task, action_node_id=other_action
    )
    local = Artifact(
        artifact_id=uuid4(),
        execution_id=lease.execution_id,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="integration-test",
        producer_kind="AGENT",
        created_at=datetime.now(UTC),
        content={"state": "unknown"},
        references=[],
    )
    foreign = local.model_copy(
        update={"artifact_id": uuid4(), "execution_id": other_lease.execution_id}
    )
    await runtime.append_artifact(artifact=local, lease=lease)
    await runtime.append_artifact(artifact=foreign, lease=other_lease)
    scope = ContextScope(
        task_id=task,
        plan_version_id=plan,
        action_node_id=action,
        execution_id=lease.execution_id,
    )
    needs = [
        ContextRequest(need_type=NeedType.ACTION_STATUS, purpose="read action"),
        ContextRequest(
            need_type=NeedType.CURRENT_LEDGER,
            purpose="read ledger",
            freshness_requirement=FreshnessRequirement.CURRENT,
        ),
        ContextRequest(need_type=NeedType.EXECUTION_HISTORY, purpose="read execution"),
        ContextRequest(
            need_type=NeedType.ARTIFACTS,
            purpose="read evidence",
            freshness_requirement=FreshnessRequirement.RECENT,
            artifact_refs=(local.artifact_id, foreign.artifact_id),
        ),
    ]
    bundle = await ContextService(runtime).build_context(scope, needs)
    status, ledger, history, artifacts = bundle.items
    assert status.status is ContextStatus.FOUND
    assert ledger.revision == 1
    assert ledger.freshness_assessment.status is FreshnessStatus.SATISFIED
    assert artifacts.freshness_assessment.status is FreshnessStatus.UNVERIFIED
    assert history.source_refs == (lease.execution_id,)
    assert artifacts.status is ContextStatus.INCOMPLETE
    assert artifacts.source_refs == (local.artifact_id,)
    assert isinstance(artifacts.content, tuple) and len(artifacts.content) == 1
    assert str(foreign.artifact_id) not in artifacts.model_dump_json()
    for invalid_scope in (
        scope.model_copy(update={"execution_id": other_lease.execution_id}),
        scope.model_copy(update={"plan_version_id": uuid4()}),
        scope.model_copy(update={"action_node_id": other_action}),
    ):
        with pytest.raises(ContextReferenceError):
            await ContextService(runtime).build_context(invalid_scope, needs[0])
    stranger = PostgresRuntime(database[1], actor_id="another-owner")
    with pytest.raises(ContextPermissionError):
        await ContextService(stranger).build_context(scope, needs[0])
    with pytest.raises(ContextPermissionError):
        await ContextService(stranger).build_context(
            scope.model_copy(update={"task_id": uuid4()}), needs[0]
        )


@pytest.mark.parametrize("count", [49, 50, 63])
async def test_context_history_limit_reaches_postgres(
    database: Database, runtime: PostgresRuntime, count: int
) -> None:
    task, plan, node = await setup_action(runtime)
    now = datetime.now(UTC)
    with database[1].begin() as session:
        session.add_all(
            ResultRow(
                execution_id=uuid4(),
                action_node_id=node,
                execution_no=number,
                execution_status="SUCCEEDED",
                started_at=now,
                completed_at=now,
                end_reason="COMPLETED",
            )
            for number in range(1, count + 1)
        )
    engine, _ = database
    statements: list[str] = []
    row_counts: list[int] = []

    def capture(_conn, cursor, statement, _params, _execution, _many) -> None:
        if "FROM runtime.result_blocks" in statement:
            statements.append(statement)
            row_counts.append(cursor.rowcount)

    event.listen(engine, "after_cursor_execute", capture)
    try:
        bundle = await ContextService(runtime).build_context(
            ContextScope(
                task_id=task,
                plan_version_id=plan,
                action_node_id=node,
                execution_id=None,
            ),
            ContextRequest(
                need_type=NeedType.EXECUTION_HISTORY, purpose="Read history"
            ),
        )
    finally:
        event.remove(engine, "after_cursor_execute", capture)
    (item,) = bundle.items
    assert len(statements) == 1 and "LIMIT" in statements[0]
    assert row_counts == [min(count, 51)]
    assert item.status is (
        ContextStatus.INCOMPLETE if count > 50 else ContextStatus.FOUND
    )
    assert isinstance(item.content, tuple)
    assert all(isinstance(row, ResultBlock) for row in item.content)
    assert [
        row.execution_no for row in item.content if isinstance(row, ResultBlock)
    ] == list(range(max(1, count - 49), count + 1))


async def test_context_empty_and_missing_ledger_are_distinguished(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, plan, node = await setup_action(runtime)
    scope = ContextScope(
        task_id=task, plan_version_id=plan, action_node_id=node, execution_id=None
    )
    request = ContextRequest(
        need_type=NeedType.CURRENT_LEDGER, purpose="Inspect initial state"
    )
    service = ContextService(runtime)
    (item,) = (await service.build_context(scope, request)).items
    assert item.status is ContextStatus.FOUND
    assert item.revision == 0
    assert isinstance(item.content, ActionLedger) and item.content.items == []
    # Deliberately violate the invariant in this isolated database.
    with database[0].begin() as conn:
        conn.execute(
            text("DELETE FROM runtime.action_ledgers WHERE action_node_id=:id"),
            {"id": node},
        )
    with pytest.raises(ContextDataIntegrityError, match="ledger_missing"):
        await service.build_context(scope, request)


async def test_runtime_statement_timeout_releases_connection(
    database: Database, runtime: PostgresRuntime
) -> None:
    engine, _ = database
    with engine.connect() as conn:
        assert conn.scalar(text("SHOW server_version_num")).startswith("17")
        assert conn.scalar(text("SHOW statement_timeout")) == "3s"
        assert conn.scalar(text("SHOW lock_timeout")) == "1s"

    with pytest.raises(DBAPIError) as caught:
        await asyncio.wait_for(
            runtime._run(lambda session: session.execute(text("SELECT pg_sleep(20)"))),
            timeout=6,
        )
    assert getattr(caught.value.orig, "sqlstate", None) == "57014"
    assert await runtime._run(lambda session: session.scalar(select(1))) == 1


async def test_context_deadline_joins_postgres_statement_timeout(
    database: Database, runtime: PostgresRuntime
) -> None:
    engine, _ = database
    assert isinstance(engine.pool, QueuePool)
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    deadline = asyncio.Timeout(None)

    def work(session: Session) -> None:
        # Use a short server deadline for this test transaction only.
        session.execute(text("SET LOCAL statement_timeout = '500ms'"))
        loop.call_soon_threadsafe(started.set)
        session.execute(text("SELECT pg_sleep(20)"))

    async def read() -> None:
        async with deadline:
            await runtime._run(work)

    attempt = asyncio.create_task(read())
    await asyncio.wait_for(started.wait(), 2)
    deadline.reschedule(loop.time())
    with pytest.raises(TimeoutError) as caught:
        await asyncio.wait_for(attempt, 3)
    cancellation = caught.value.__cause__
    assert isinstance(cancellation, asyncio.CancelledError)
    failure = cancellation.__cause__
    assert isinstance(failure, DBAPIError)
    assert getattr(failure.orig, "sqlstate", None) == "57014"
    assert engine.pool.checkedout() == 0


async def test_runtime_lock_timeout_returns_waiting_connection(
    database: Database, runtime: PostgresRuntime
) -> None:
    task, _, _ = await setup_action(runtime)
    engine, _ = database
    assert isinstance(engine.pool, QueuePool)
    statement = text("SELECT task_id FROM runtime.tasks WHERE task_id=:id FOR UPDATE")
    params = {"id": task}

    with engine.begin() as blocker:
        blocker.execute(statement, params)
        with pytest.raises(DBAPIError) as caught:
            await asyncio.wait_for(
                runtime._run(lambda session: session.scalar(statement, params)),
                timeout=4,
            )
        assert getattr(caught.value.orig, "sqlstate", None) == "55P03"
        assert engine.pool.checkedout() == 1  # Only the test's blocking connection.
    assert await runtime._run(lambda session: session.scalar(statement, params)) == task
    assert engine.pool.checkedout() == 0
