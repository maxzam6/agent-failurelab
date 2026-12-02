"""Exercise actual to_thread ownership with deterministic Worker gates."""

import asyncio
from collections.abc import Generator
from contextlib import contextmanager
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from clock_timeline import Timeline
from sqlalchemy.orm import Session, sessionmaker

from agent import context_service
from agent.context_models import (
    ContextPermissionError,
    ContextRequest,
    ContextScope,
    ContextStatus,
    ContextUnavailableError,
    NeedType,
)
from agent.context_service import ContextRetryPolicy, ContextService
from runtime.result_store import ActionNode, ResultStore
from runtime.service import PostgresRuntime

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.parametrize(
    "outcome", ["cancel", "retry", "cleanup_unconfirmed", "late_permission"]
)
async def test_worker_cleanup_controls_cancellation_and_retry(
    monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    joining = asyncio.Event()
    joining_again = asyncio.Event()
    cleaned = asyncio.Event()
    release = Event()
    transaction_exits = Event()
    deadlines: list[asyncio.Timeout] = []
    calls = 0

    def timeout(delay: float) -> asyncio.Timeout:
        timer = asyncio.timeout(delay)
        deadlines.append(timer)
        return timer

    monkeypatch.setattr(
        context_service,
        "asyncio",
        SimpleNamespace(timeout=timeout, CancelledError=asyncio.CancelledError),
    )
    original_wait = asyncio.wait

    async def wait_for_workers(workers, *, timeout: float):
        if joining.is_set():
            joining_again.set()
        joining.set()
        return await original_wait(workers, timeout=timeout)

    monkeypatch.setattr(asyncio, "wait", wait_for_workers)

    @contextmanager
    def begin() -> Generator[Session]:
        try:
            yield Mock(spec=Session)
        finally:
            transaction_exits.set()
            loop.call_soon_threadsafe(cleaned.set)

    sessions = Mock(spec=sessionmaker)
    sessions.begin.side_effect = begin
    runtime = PostgresRuntime(
        sessions,
        actor_id="test",
        clock=Timeline().instance(sessions),
        worker_cleanup_timeout_seconds=0.2 if outcome == "cleanup_unconfirmed" else 2,
    )
    scope = ContextScope(
        task_id=uuid4(),
        plan_version_id=uuid4(),
        action_node_id=uuid4(),
        execution_id=None,
    )
    action = ActionNode(
        action_node_id=scope.action_node_id,
        plan_version_id=scope.plan_version_id,
        action_type="OBSERVE",
        goal="goal",
        description="description",
        required_state={},
        preconditions=[],
        declared_effects={},
        current_status_snapshot="READY",
        latest_execution_id=None,
        snapshot_updated_at=None,
        status_summary=None,
    )

    def operation(_session: Session) -> ActionNode:
        nonlocal calls
        calls += 1
        if calls == 1:
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5), "Worker was not released"
            if outcome == "late_permission":
                raise PermissionError("private diagnostics")
        else:
            assert transaction_exits.is_set(), "Retry started before transaction exit"
        return action

    async def use_runtime(**_kwargs: UUID) -> ActionNode:
        return await runtime._run(operation)

    store = AsyncMock(spec=ResultStore)
    store.get_action_node.side_effect = use_runtime
    sleep = AsyncMock()
    service = ContextService(
        store, retry=ContextRetryPolicy(max_retries=1), sleep=sleep
    )
    build = asyncio.create_task(
        service.build_context(
            scope,
            ContextRequest(need_type=NeedType.ACTION_STATUS, purpose="Read action"),
        )
    )
    try:
        await asyncio.wait_for(started.wait(), 2)
        if outcome == "cancel":
            build.cancel()
        else:
            # Trigger the application's real timeout only after the Worker is running.
            deadlines[0].reschedule(loop.time())
        await asyncio.wait_for(joining.wait(), 2)
        if outcome == "cancel":
            build.cancel()
            await asyncio.wait_for(joining_again.wait(), 2)
        assert not build.done()
        assert not transaction_exits.is_set()
        assert calls == 1
        sleep.assert_not_awaited()
        if outcome == "cleanup_unconfirmed":
            with pytest.raises(ContextUnavailableError) as caught:
                await asyncio.wait_for(asyncio.shield(build), 2)
            assert caught.value.reason == "database_worker_cleanup_unconfirmed"
            assert caught.value.attempts == 1
            assert not transaction_exits.is_set()
            assert calls == 1
            sleep.assert_not_awaited()
        else:
            release.set()
            if outcome == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(build, 2)
                assert calls == 1
            elif outcome == "late_permission":
                with pytest.raises(ContextPermissionError, match="scope_denied"):
                    await asyncio.wait_for(build, 2)
                assert calls == 1
                sleep.assert_not_awaited()
            else:
                bundle = await asyncio.wait_for(build, 2)
                assert bundle.items[0].status is ContextStatus.FOUND
                assert calls == 2
                sleep.assert_awaited_once()
            assert transaction_exits.is_set()
    finally:
        release.set()
        await asyncio.wait_for(cleaned.wait(), 2)
