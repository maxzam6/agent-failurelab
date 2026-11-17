"""In-process, read-only Context API. Retries belong to this boundary."""

import asyncio
import math
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError, NoResultFound, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as DatabasePoolTimeout

from agent.context_models import (
    MAX_NEEDS,
    MAX_REFS,
    ActionStatusView,
    ContextBundle,
    ContextContent,
    ContextDataIntegrityError,
    ContextItem,
    ContextPermissionError,
    ContextReferenceError,
    ContextRequest,
    ContextRequestValidationError,
    ContextScope,
    ContextStatus,
    ContextUnavailableError,
    NeedType,
    ValidationFeedback,
    ValidationIssue,
    validate_request,
)
from agent.freshness import DynamicFreshnessPolicy
from runtime.result_store import LedgerMissingError, ResultStore, WorkerCleanupTimeout
from runtime.result_store import ReferenceError as RuntimeReferenceError

_TRANSIENT_SQLSTATES = {
    "08000",
    "08001",
    "08003",
    "08006",
    "40001",
    "40P01",
    "57P01",
    "57P02",
    "57P03",
    "55P03",  # PostgreSQL lock timeout
    "57014",  # PostgreSQL query cancellation, including statement timeout
}


def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionError, TimeoutError, DatabasePoolTimeout)):
        return True
    if not isinstance(exc, DBAPIError):
        return False
    sqlstate = getattr(exc.orig, "sqlstate", None)
    if sqlstate is not None:
        return sqlstate in _TRANSIENT_SQLSTATES
    return exc.connection_invalidated


@dataclass(frozen=True)
class ContextRetryPolicy:
    max_retries: int = 2
    base_delay_seconds: float = 0.05
    max_delay_seconds: float = 0.5
    attempt_timeout_seconds: float = 10

    def __post_init__(self) -> None:
        times = (
            self.base_delay_seconds,
            self.max_delay_seconds,
            self.attempt_timeout_seconds,
        )
        if (
            type(self.max_retries) is not int
            or not 0 <= self.max_retries <= 2
            or not all(math.isfinite(value) for value in times)
            or not 0 <= self.base_delay_seconds <= self.max_delay_seconds
            or self.attempt_timeout_seconds <= 0
        ):
            raise ValueError("invalid context read retry policy")


class ContextService:
    def __init__(
        self,
        store: ResultStore,
        *,
        retry: ContextRetryPolicy | None = None,
        freshness_policy: DynamicFreshnessPolicy | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._store = store
        self._retry = retry if retry is not None else ContextRetryPolicy()
        self._freshness_policy = (
            freshness_policy
            if freshness_policy is not None
            else DynamicFreshnessPolicy()
        )
        self._sleep = sleep
        self._clock = clock

    async def build_context(
        self,
        scope: ContextScope,
        request: ContextRequest | list[ContextRequest] | tuple[ContextRequest, ...],
        *,
        freshness_policy: DynamicFreshnessPolicy | None = None,
    ) -> ContextBundle:
        if not isinstance(scope, ContextScope):
            raise ContextReferenceError("invalid_scope")
        try:
            scope = ContextScope.model_validate(scope)
        except ValidationError:
            raise ContextReferenceError("invalid_scope") from None
        raw = request if isinstance(request, (list, tuple)) else (request,)
        if not 1 <= len(raw) <= MAX_NEEDS:
            raise ContextRequestValidationError(
                ValidationFeedback(
                    generation=1,
                    remaining_corrections=2,
                    issues=(
                        ValidationIssue(
                            field="request",
                            rule="need_count",
                            message=f"Supply 1–{MAX_NEEDS} needs.",
                        ),
                    ),
                )
            )
        needs = tuple(validate_request(value) for value in raw)
        if scope.execution_id is not None and any(
            need.execution_id is not None and need.execution_id != scope.execution_id
            for need in needs
        ):
            raise ContextReferenceError("execution_outside_scope")

        policy = (
            freshness_policy if freshness_policy is not None else self._freshness_policy
        )
        for attempt in range(1, self._retry.max_retries + 2):
            try:
                async with asyncio.timeout(self._retry.attempt_timeout_seconds):
                    return await self._read(scope, needs, policy)
            except (
                LedgerMissingError,
                WorkerCleanupTimeout,
                PermissionError,
                RuntimeReferenceError,
                NoResultFound,
                SQLAlchemyError,
                ConnectionError,
                TimeoutError,
            ) as exc:
                failure: BaseException = exc
                # asyncio.timeout chains the cancellation that initiated cleanup.
                # A definite failure reported during cleanup takes precedence.
                cancellation = exc.__cause__
                if (
                    isinstance(exc, TimeoutError)
                    and isinstance(cancellation, asyncio.CancelledError)
                    and cancellation.__cause__ is not None
                ):
                    failure = cancellation.__cause__
                if isinstance(failure, LedgerMissingError):
                    raise ContextDataIntegrityError("ledger_missing") from None
                if isinstance(failure, WorkerCleanupTimeout):
                    raise ContextUnavailableError(
                        reason="database_worker_cleanup_unconfirmed", attempts=attempt
                    ) from None
                if isinstance(failure, PermissionError):
                    raise ContextPermissionError("scope_denied") from None
                if isinstance(failure, (RuntimeReferenceError, NoResultFound)):
                    raise ContextReferenceError(
                        "scope_or_reference_unavailable"
                    ) from None
                if not _is_transient(failure):
                    raise ContextUnavailableError(
                        reason="read_failed", attempts=attempt
                    ) from None
                if attempt > self._retry.max_retries:
                    raise ContextUnavailableError(
                        reason="transient_retries_exhausted", attempts=attempt
                    ) from None
            delay = min(
                self._retry.max_delay_seconds,
                self._retry.base_delay_seconds * 2 ** (attempt - 1),
            )
            await self._sleep(random.uniform(delay / 2, delay))
        raise AssertionError("retry loop must return or raise")

    async def _read(
        self,
        scope: ContextScope,
        needs: tuple[ContextRequest, ...],
        policy: DynamicFreshnessPolicy,
    ) -> ContextBundle:
        task, plan, node = scope.task_id, scope.plan_version_id, scope.action_node_id
        action = await self._store.get_action_node(
            task_id=task, plan_version_id=plan, action_node_id=node
        )
        action_seen = self._clock()
        if action.action_node_id != node or action.plan_version_id != plan:
            raise ContextReferenceError("scope_or_reference_unavailable")

        if scope.execution_id is not None:
            rows = await self._store.list_result_blocks(
                task_id=task,
                plan_version_id=plan,
                action_node_id=node,
                execution_id=scope.execution_id,
            )
            if (
                len(rows) != 1
                or rows[0].action_node_id != node
                or rows[0].execution_id != scope.execution_id
            ):
                raise ContextReferenceError("scope_or_reference_unavailable")

        # Each retry starts with a fresh list and fresh Runtime reads.
        items = []
        for need in needs:
            status = ContextStatus.FOUND
            revision = None
            source_refs = (node,)
            value: ContextContent
            if need.need_type == NeedType.ACTION_STATUS:
                value = ActionStatusView(
                    status=action.current_status_snapshot,
                    status_summary=action.status_summary,
                    latest_execution_id=action.latest_execution_id,
                    snapshot_updated_at=action.snapshot_updated_at,
                )
            elif need.need_type == NeedType.CURRENT_LEDGER:
                ledger = await self._store.read_ledger(
                    task_id=task, plan_version_id=plan, action_node_id=node
                )
                if ledger.action_node_id != node:
                    raise ContextReferenceError("scope_or_reference_unavailable")
                revision = ledger.revision
                value = ledger
                if (
                    need.min_ledger_revision is not None
                    and revision < need.min_ledger_revision
                ):
                    status = ContextStatus.INCOMPLETE
            elif need.need_type == NeedType.EXECUTION_HISTORY:
                execution = scope.execution_id or need.execution_id
                history = await self._store.list_result_blocks(
                    task_id=task,
                    plan_version_id=plan,
                    action_node_id=node,
                    execution_id=execution,
                    limit=MAX_REFS + 1,
                )
                if any(
                    row.action_node_id != node
                    or (execution is not None and row.execution_id != execution)
                    for row in history
                ):
                    raise ContextReferenceError("scope_or_reference_unavailable")
                value = tuple(history[-MAX_REFS:])
                source_refs = tuple(row.execution_id for row in value)
                if len(history) > MAX_REFS:
                    status = ContextStatus.INCOMPLETE
            else:
                execution = scope.execution_id or need.execution_id
                artifacts = await self._store.list_artifacts(
                    task_id=task,
                    action_node_id=node,
                    execution_id=execution,
                    artifact_ids=need.artifact_refs,
                )
                wanted = set(need.artifact_refs)
                if any(
                    row.artifact_id not in wanted
                    or (execution is not None and row.execution_id != execution)
                    for row in artifacts
                ):
                    raise ContextReferenceError("scope_or_reference_unavailable")
                by_id = {row.artifact_id: row for row in artifacts}
                value = tuple(by_id[ref] for ref in need.artifact_refs if ref in by_id)
                source_refs = tuple(row.artifact_id for row in value)
                if value and len(value) < len(wanted):
                    status = ContextStatus.INCOMPLETE
            if isinstance(value, tuple) and not value:
                status = ContextStatus.NOT_FOUND
                value = None
            observed_at = (
                action_seen
                if need.need_type == NeedType.ACTION_STATUS
                else self._clock()
            )
            items.append(
                ContextItem(
                    need_type=need.need_type,
                    status=status,
                    content=value,
                    source_refs=source_refs,
                    observed_at=observed_at,
                    revision=revision,
                    freshness_requirement=need.freshness_requirement,
                    freshness_assessment=policy.assess(
                        need,
                        status=status,
                        content=value,
                        observed_at=observed_at,
                    ),
                )
            )
        return ContextBundle(
            scope=scope, generated_at=self._clock(), items=tuple(items)
        )
