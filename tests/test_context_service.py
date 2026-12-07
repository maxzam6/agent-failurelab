import asyncio
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from psycopg.errors import InsufficientPrivilege
from sqlalchemy.exc import NoResultFound, OperationalError, ProgrammingError

from agent.context_models import (
    ActionStatusView,
    ContextDataIntegrityError,
    ContextPermissionError,
    ContextReferenceError,
    ContextRequest,
    ContextRequestValidationError,
    ContextScope,
    ContextStatus,
    ContextUnavailableError,
    FreshnessRequirement,
    FreshnessStatus,
    NeedType,
    validate_request,
)
from agent.context_service import ContextRetryPolicy, ContextService
from agent.freshness import DynamicFreshnessPolicy
from agent.state import AgentState, merge_messages, replace_refs
from runtime.result_store import (
    ActionLedger,
    ActionNode,
    Artifact,
    LedgerMissingError,
    ResultBlock,
    ResultStore,
)

NOW = datetime(2026, 11, 17, tzinfo=UTC)
pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def scope() -> ContextScope:
    return ContextScope(
        task_id=uuid4(),
        plan_version_id=uuid4(),
        action_node_id=uuid4(),
        execution_id=None,
    )


@pytest.fixture
def store(scope: ContextScope) -> AsyncMock:
    fake = AsyncMock(spec=ResultStore)
    fake.get_action_node.return_value = ActionNode(
        action_node_id=scope.action_node_id,
        plan_version_id=scope.plan_version_id,
        action_type="OBSERVE",
        goal="Check evidence",
        description="Check status",
        required_state={},
        preconditions=[],
        declared_effects={},
        current_status_snapshot="RUNNING",
        latest_execution_id=None,
        snapshot_updated_at=NOW,
        status_summary="working",
    )
    fake.read_ledger.return_value = ActionLedger(
        action_node_id=scope.action_node_id,
        revision=7,
        items=[],
        updated_at=NOW,
    )
    fake.list_result_blocks.return_value = []
    fake.list_artifacts.return_value = []
    return fake


def need(kind: NeedType) -> ContextRequest:
    return ContextRequest(need_type=kind, purpose="verify current evidence")


def block(scope: ContextScope, execution_id: UUID) -> ResultBlock:
    return ResultBlock(
        execution_id=execution_id,
        action_node_id=scope.action_node_id,
        execution_no=1,
        execution_status="RUNNING",
        input_refs=[],
        output_refs=[],
        observed_effects={},
        started_at=NOW,
        completed_at=None,
        end_reason=None,
        status_summary=None,
    )


def test_parse_valid_request() -> None:
    ref = uuid4()
    parsed = validate_request(
        {"need_type": "ARTIFACTS", "purpose": "Inspect", "artifact_refs": [str(ref)]}
    )
    assert parsed.artifact_refs == (ref,)
    assert parsed.need_type is NeedType.ARTIFACTS


@pytest.mark.parametrize(
    "invalid",
    [
        {"task_id": "postgresql://secret"},
        {"need_type": "RAW_SQL"},
        {"purpose": 45},
        {"artifact_refs": ["not-a-uuid"], "need_type": "ARTIFACTS"},
        {"artifact_refs": [], "need_type": "ARTIFACTS"},
        {"artifact_refs": [str(uuid4())] * 51, "need_type": "ARTIFACTS"},
        {"min_ledger_revision": True, "need_type": "CURRENT_LEDGER"},
        {"execution_id": str(uuid4())},
    ],
)
def test_schema_feedback_is_sanitized_and_bounded(invalid: dict[str, object]) -> None:
    with pytest.raises(ContextRequestValidationError) as caught:
        validate_request(
            {"need_type": "ACTION_STATUS", "purpose": "Check", **invalid}, generation=3
        )
    feedback = caught.value.feedback
    assert feedback.code == "REQUEST_INVALID"
    assert feedback.issues
    assert feedback.remaining_corrections == 0
    assert "postgresql" not in feedback.model_dump_json()
    with pytest.raises(ValueError, match="budget"):
        validate_request(invalid, generation=4)


async def test_scope_and_invalid_request_rejected_before_reads(
    scope: ContextScope, store: AsyncMock
) -> None:
    service = ContextService(store)
    invalid = need(NeedType.ACTION_STATUS).model_copy(update={"purpose": None})
    with pytest.raises(ContextRequestValidationError) as caught:
        await service.build_context(scope, invalid)
    assert caught.value.feedback.remaining_corrections == 2
    with pytest.raises(ContextReferenceError):
        await service.build_context(
            scope.model_copy(update={"task_id": "forged"}), need(NeedType.ACTION_STATUS)
        )
    assert store.mock_calls == []


def test_state_only_references_and_bounded_reducers(scope: ContextScope) -> None:
    state = AgentState(scope.task_id, scope.plan_version_id)
    assert {f.name for f in fields(state)} == {
        "task_id",
        "plan_version_id",
        "active_action_node_id",
        "execution_id",
        "observed_ledger_revision",
        "result_refs",
        "artifact_refs",
        "messages",
        "current_focus",
        "context_index",
    }
    ids = tuple(uuid4() for _ in range(60))
    assert replace_refs((uuid4(),), ids) == ids[:50]
    messages: list[BaseMessage] = [
        HumanMessage(content=str(i), id=str(i)) for i in range(40)
    ]
    trimmed = merge_messages([], messages)
    assert len(trimmed) == 32
    assert (
        merge_messages(trimmed, [HumanMessage(content="corrected", id="39")])[
            -1
        ].content
        == "corrected"
    )


async def test_multiple_reads_preserve_provenance_and_freshness(
    scope: ContextScope, store: AsyncMock
) -> None:
    timestamps = iter(NOW + timedelta(seconds=i) for i in range(3))
    bundle = await ContextService(store, clock=lambda: next(timestamps)).build_context(
        scope,
        [
            need(NeedType.ACTION_STATUS),
            ContextRequest(
                need_type=NeedType.CURRENT_LEDGER,
                purpose="Check latest",
                min_ledger_revision=8,
            ),
        ],
    )
    action, ledger = bundle.items
    assert (
        isinstance(action.content, ActionStatusView)
        and action.content.status == "RUNNING"
    )
    assert isinstance(ledger.content, ActionLedger) and ledger.revision == 7
    assert (
        action.status is ContextStatus.FOUND
        and ledger.status is ContextStatus.INCOMPLETE
    )
    assert action.source_refs == ledger.source_refs == (scope.action_node_id,)
    assert ledger.freshness_assessment.status is FreshnessStatus.STALE
    assert action.observed_at < ledger.observed_at < bundle.generated_at
    assert bundle.scope == scope


async def test_restored_state_rechecks_current_ledger(
    scope: ContextScope, store: AsyncMock
) -> None:
    state = AgentState(
        scope.task_id,
        scope.plan_version_id,
        scope.action_node_id,
        observed_ledger_revision=2,
    )
    restored = ContextScope(
        task_id=state.task_id,
        plan_version_id=state.plan_version_id,
        action_node_id=scope.action_node_id,
        execution_id=state.execution_id,
    )
    bundle = await ContextService(store).build_context(
        restored, need(NeedType.CURRENT_LEDGER)
    )
    assert bundle.items[0].revision == 7
    store.read_ledger.assert_awaited_once_with(
        task_id=scope.task_id,
        plan_version_id=scope.plan_version_id,
        action_node_id=scope.action_node_id,
    )
    assert state.observed_ledger_revision == 2


async def test_execution_history_and_artifact_queries_are_scoped(
    scope: ContextScope, store: AsyncMock
) -> None:
    execution = uuid4()
    scope = scope.model_copy(update={"execution_id": execution})
    result = block(scope, execution)
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=execution,
        artifact_type="OBSERVATION",
        source="test",
        producer_id="tool",
        producer_kind="TOOL",
        created_at=NOW,
        content={"state": "unknown"},
        references=[],
    )
    store.list_result_blocks.return_value = [result]
    store.list_artifacts.return_value = [artifact]
    missing = uuid4()
    bundle = await ContextService(store).build_context(
        scope,
        [
            need(NeedType.EXECUTION_HISTORY),
            ContextRequest(
                need_type=NeedType.ARTIFACTS,
                purpose="read evidence",
                artifact_refs=(artifact.artifact_id, missing),
            ),
        ],
    )
    history, artifacts = bundle.items
    assert history.content == (result,)
    assert (
        artifacts.content == (artifact,)
        and artifacts.status is ContextStatus.INCOMPLETE
    )
    assert artifacts.source_refs == (artifact.artifact_id,)
    assert all(
        call.kwargs["execution_id"] == execution
        for call in store.list_result_blocks.await_args_list
    )
    store.list_artifacts.assert_awaited_once_with(
        task_id=scope.task_id,
        action_node_id=scope.action_node_id,
        execution_id=execution,
        artifact_ids=(
            artifact.artifact_id,
            missing,
        ),
    )


async def test_outside_execution_reference_rejected(
    scope: ContextScope, store: AsyncMock
) -> None:
    scope = scope.model_copy(update={"execution_id": uuid4()})
    with pytest.raises(ContextReferenceError, match="execution_outside_scope"):
        await ContextService(store).build_context(
            scope,
            ContextRequest(
                need_type=NeedType.EXECUTION_HISTORY,
                purpose="history",
                execution_id=uuid4(),
            ),
        )
    assert store.mock_calls == []


async def test_invalid_runtime_scope_and_rows_rejected(
    scope: ContextScope, store: AsyncMock
) -> None:
    service = ContextService(store)
    store.list_result_blocks.return_value = [
        block(scope, uuid4()).model_copy(update={"action_node_id": uuid4()}),
    ]
    with pytest.raises(ContextReferenceError):
        await service.build_context(scope, need(NeedType.EXECUTION_HISTORY))
    with pytest.raises(ContextReferenceError):
        await service.build_context(
            scope.model_copy(update={"execution_id": uuid4()}),
            need(NeedType.ACTION_STATUS),
        )


async def test_scoped_absence_is_not_retried(
    scope: ContextScope, store: AsyncMock
) -> None:
    sleep = AsyncMock()
    bundle = await ContextService(store, sleep=sleep).build_context(
        scope, need(NeedType.EXECUTION_HISTORY)
    )
    assert bundle.items[0].status is ContextStatus.NOT_FOUND
    assert bundle.items[0].content is None and not bundle.items[0].source_refs
    store.list_result_blocks.assert_awaited_once()
    sleep.assert_not_awaited()


@pytest.mark.parametrize(
    "error, expected",
    [
        (PermissionError("secret"), ContextPermissionError),
        (NoResultFound("secret"), ContextReferenceError),
        (
            ProgrammingError("secret SQL", {}, RuntimeError("secret")),
            ContextUnavailableError,
        ),
    ],
)
async def test_deterministic_failure_no_retries(
    scope: ContextScope,
    store: AsyncMock,
    error: Exception,
    expected: type[Exception],
) -> None:
    store.get_action_node.side_effect = error
    sleep = AsyncMock()
    with pytest.raises(expected) as caught:
        await ContextService(store, sleep=sleep).build_context(
            scope, need(NeedType.ACTION_STATUS)
        )
    assert "secret" not in str(caught.value)
    store.get_action_node.assert_awaited_once()
    sleep.assert_not_awaited()


async def test_retries_complete_plan_and_discards_partial_reads(
    scope: ContextScope, store: AsyncMock
) -> None:
    old_action = store.get_action_node.return_value
    store.get_action_node.side_effect = [
        old_action.model_copy(update={"status_summary": "first attempt"}),
        old_action.model_copy(update={"status_summary": "second attempt"}),
    ]
    store.read_ledger.side_effect = [
        OperationalError(
            "secret", {}, OSError("disconnected"), connection_invalidated=True
        ),
        store.read_ledger.return_value,
    ]
    sleep = AsyncMock()
    bundle = await ContextService(store, sleep=sleep).build_context(
        scope,
        [
            need(NeedType.ACTION_STATUS),
            need(NeedType.CURRENT_LEDGER),
        ],
    )
    assert isinstance(bundle.items[0].content, ActionStatusView)
    assert bundle.items[0].content.status_summary == "second attempt"
    assert bundle.items[1].revision == 7
    assert store.get_action_node.await_count == store.read_ledger.await_count == 2
    sleep.assert_awaited_once()


async def test_exhaustion_and_backoff_are_bounded(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.get_action_node.side_effect = ConnectionError("SECRET")
    sleep = AsyncMock()
    with pytest.raises(ContextUnavailableError) as caught:
        await ContextService(store, sleep=sleep).build_context(
            scope, need(NeedType.ACTION_STATUS)
        )
    assert caught.value.code == "CONTEXT_UNAVAILABLE"
    assert caught.value.attempts == store.get_action_node.await_count == 3
    first, second = sleep.await_args_list
    assert 0.025 <= first.args[0] <= 0.05
    assert 0.05 <= second.args[0] <= 0.1
    assert "SECRET" not in str(caught.value)
    with pytest.raises(ValueError):
        ContextRetryPolicy(max_retries=3)


async def test_read_timeout_is_bounded(scope: ContextScope, store: AsyncMock) -> None:
    never_ready = asyncio.Event()

    async def stalled_read(**_kwargs: UUID) -> None:
        await never_ready.wait()

    store.get_action_node.side_effect = stalled_read
    service = ContextService(
        store, retry=ContextRetryPolicy(max_retries=0, attempt_timeout_seconds=0.01)
    )
    with pytest.raises(ContextUnavailableError) as caught:
        await service.build_context(scope, need(NeedType.ACTION_STATUS))
    assert caught.value.attempts == 1
    store.get_action_node.assert_awaited_once()


async def test_history_returns_a_bounded_window(
    scope: ContextScope, store: AsyncMock
) -> None:
    rows = [
        block(scope, uuid4()).model_copy(update={"execution_no": i + 1})
        for i in range(51)
    ]
    store.list_result_blocks.return_value = rows
    bundle = await ContextService(store).build_context(
        scope, need(NeedType.EXECUTION_HISTORY)
    )
    (item,) = bundle.items
    assert item.status is ContextStatus.INCOMPLETE
    assert item.source_refs == tuple(row.execution_id for row in rows[-50:])


def test_message_window_drops_tool_response_if_its_call_was_trimmed() -> None:
    messages: list[BaseMessage] = [
        AIMessage(content="", tool_calls=[{"id": "old", "name": "lookup", "args": {}}]),
        ToolMessage(content="old observation", tool_call_id="old"),
        *[HumanMessage(content=str(i)) for i in range(29)],
        AIMessage(content="", tool_calls=[{"id": "new", "name": "lookup", "args": {}}]),
        ToolMessage(content="current observation", tool_call_id="new"),
    ]
    window = merge_messages([], messages)
    assert window == messages[2:]


async def test_explicit_database_permission_failure_does_not_retry_an_invalidated_connection(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.get_action_node.side_effect = OperationalError(
        "privileged SQL",
        {},
        InsufficientPrivilege("secret"),
        connection_invalidated=True,
    )
    sleep = AsyncMock()
    with pytest.raises(ContextUnavailableError) as caught:
        await ContextService(store, sleep=sleep).build_context(
            scope, need(NeedType.ACTION_STATUS)
        )
    assert caught.value.attempts == 1
    assert "secret" not in str(caught.value)
    sleep.assert_not_awaited()


@pytest.mark.parametrize(
    "extra",
    [
        {"freshness_requirement": "TTL_10S"},
        {"ttl_seconds": 10},
        {"minimum_requirement": "HISTORICAL"},
        {"high_risk_write": False},
    ],
)
def test_model_can_choose_intent_but_not_set_freshness_policy(
    extra: dict[str, object],
) -> None:
    parsed = validate_request(
        {
            "need_type": "CURRENT_LEDGER",
            "purpose": "Use live state",
            "freshness_requirement": "CURRENT",
        }
    )
    assert parsed.freshness_requirement is FreshnessRequirement.CURRENT
    with pytest.raises(ContextRequestValidationError):
        validate_request(
            {"need_type": "CURRENT_LEDGER", "purpose": "Use live state", **extra}
        )


async def test_recent_windows_use_different_source_times(
    scope: ContextScope, store: AsyncMock
) -> None:
    source_time = NOW - timedelta(minutes=10)
    store.get_action_node.return_value.snapshot_updated_at = source_time
    store.read_ledger.return_value.updated_at = source_time
    bundle = await ContextService(store, clock=lambda: NOW).build_context(
        scope,
        [
            ContextRequest(
                need_type=kind,
                purpose="Check recent changes",
                freshness_requirement=FreshnessRequirement.RECENT,
            )
            for kind in (NeedType.ACTION_STATUS, NeedType.CURRENT_LEDGER)
        ],
    )
    action, ledger = bundle.items
    assert action.status is ContextStatus.FOUND
    assert action.content is not None
    assert action.source_refs == (scope.action_node_id,)
    assert action.freshness_assessment.status is FreshnessStatus.STALE
    assert action.freshness_assessment.data_as_of == source_time
    assert action.freshness_assessment.recent_window_seconds == 300
    assert ledger.freshness_assessment.status is FreshnessStatus.SATISFIED
    assert ledger.freshness_assessment.recent_window_seconds == 900


async def test_current_uses_authoritative_read_even_if_snapshot_unchanged(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.get_action_node.return_value.snapshot_updated_at = NOW - timedelta(days=400)
    (item,) = (
        await ContextService(store, clock=lambda: NOW).build_context(
            scope,
            ContextRequest(
                need_type=NeedType.ACTION_STATUS,
                purpose="Read current internal state",
                freshness_requirement=FreshnessRequirement.CURRENT,
            ),
        )
    ).items
    assert item.freshness_assessment.status is FreshnessStatus.SATISFIED
    assert item.observed_at == NOW
    assert item.freshness_assessment.data_as_of == NOW - timedelta(days=400)


async def test_history_does_not_expire_and_remains_available_when_stale(
    scope: ContextScope, store: AsyncMock
) -> None:
    row = block(scope, uuid4()).model_copy(
        update={"started_at": NOW - timedelta(days=400)}
    )
    store.list_result_blocks.return_value = [row]
    bundle = await ContextService(store, clock=lambda: NOW).build_context(
        scope,
        [
            ContextRequest(
                need_type=NeedType.EXECUTION_HISTORY,
                purpose="Compare outcomes",
                freshness_requirement=requirement,
            )
            for requirement in FreshnessRequirement
        ],
    )
    assert [item.freshness_assessment.status for item in bundle.items] == [
        FreshnessStatus.UNVERIFIED,
        FreshnessStatus.STALE,
        FreshnessStatus.SATISFIED,
        FreshnessStatus.SATISFIED,
    ]
    assert all(
        item.content == (row,) and item.source_refs == (row.execution_id,)
        for item in bundle.items
    )


async def test_artifact_ingestion_time_cannot_verify_source_freshness(
    scope: ContextScope, store: AsyncMock
) -> None:
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=uuid4(),
        artifact_type="OBSERVATION",
        source="external",
        producer_id="gateway",
        producer_kind="EXTERNAL_SYSTEM",
        created_at=NOW,
        content={"event_at": NOW.isoformat()},
        references=[],
    )
    store.list_artifacts.return_value = [artifact]
    (item,) = (
        await ContextService(store, clock=lambda: NOW).build_context(
            scope,
            ContextRequest(
                need_type=NeedType.ARTIFACTS,
                purpose="Verify recent external evidence",
                freshness_requirement=FreshnessRequirement.RECENT,
                artifact_refs=(artifact.artifact_id,),
            ),
        )
    ).items
    assert item.content == (artifact,)
    assert item.source_refs == (artifact.artifact_id,)
    assert item.freshness_assessment.status is FreshnessStatus.UNVERIFIED
    assert item.freshness_assessment.reason == "source_time_unverified"


async def test_trusted_requirements_cannot_be_weakened(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.read_ledger.return_value.updated_at = NOW - timedelta(hours=1)
    policy = DynamicFreshnessPolicy(
        minimum_requirement=FreshnessRequirement.RECENT, high_risk_write=True
    )
    (item,) = (
        await ContextService(
            store, freshness_policy=policy, clock=lambda: NOW
        ).build_context(
            scope,
            ContextRequest(
                need_type=NeedType.CURRENT_LEDGER,
                purpose="Check historical data",
                freshness_requirement=FreshnessRequirement.HISTORICAL,
            ),
        )
    ).items
    assert item.freshness_requirement is FreshnessRequirement.HISTORICAL
    assert item.freshness_assessment.effective_requirements == (
        FreshnessRequirement.CURRENT,
        FreshnessRequirement.RECENT,
    )
    assert item.freshness_assessment.status is FreshnessStatus.STALE
    assert item.freshness_assessment.requires_execution_time_verification


async def test_high_risk_still_requires_execution_time_check_after_current_read(
    scope: ContextScope, store: AsyncMock
) -> None:
    (item,) = (
        await ContextService(
            store, freshness_policy=DynamicFreshnessPolicy(high_risk_write=True)
        ).build_context(
            scope,
            need(NeedType.ACTION_STATUS),
        )
    ).items
    assert item.freshness_assessment.status is FreshnessStatus.SATISFIED
    assert item.freshness_assessment.effective_requirements == (
        FreshnessRequirement.CURRENT,
    )
    assert item.freshness_assessment.requires_execution_time_verification


async def test_missing_ledger_is_integrity_error_without_retry(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.read_ledger.side_effect = LedgerMissingError("private diagnostics")
    sleep = AsyncMock()
    with pytest.raises(ContextDataIntegrityError) as caught:
        await ContextService(store, sleep=sleep).build_context(
            scope, need(NeedType.CURRENT_LEDGER)
        )
    assert caught.value.code == "CONTEXT_DATA_INTEGRITY"
    assert caught.value.reason == "ledger_missing"
    assert "private diagnostics" not in str(caught.value)
    store.read_ledger.assert_awaited_once()
    sleep.assert_not_awaited()


@pytest.mark.parametrize("need_type", list(NeedType))
async def test_high_risk_policy_is_per_call_and_preserves_historical_evidence(
    scope: ContextScope, store: AsyncMock, need_type: NeedType
) -> None:
    recorded = block(scope, uuid4())
    artifact = Artifact(
        artifact_id=uuid4(),
        execution_id=recorded.execution_id,
        artifact_type="EVIDENCE",
        source="record",
        producer_id="test",
        producer_kind="RUNTIME",
        created_at=NOW,
        content={},
        references=[],
    )
    store.list_result_blocks.return_value = [recorded]
    store.list_artifacts.return_value = [artifact]
    service = ContextService(store, clock=lambda: NOW)
    request = ContextRequest(
        need_type=need_type,
        purpose="Compare evidence",
        freshness_requirement=FreshnessRequirement.HISTORICAL,
        artifact_refs=(artifact.artifact_id,)
        if need_type is NeedType.ARTIFACTS
        else (),
    )
    first = (
        (
            await service.build_context(
                scope,
                request,
                freshness_policy=DynamicFreshnessPolicy(high_risk_write=True),
            )
        )
        .items[0]
        .freshness_assessment
    )
    second = (await service.build_context(scope, request)).items[0].freshness_assessment
    mutable = need_type in (NeedType.ACTION_STATUS, NeedType.CURRENT_LEDGER)
    assert first.effective_requirements == (
        FreshnessRequirement.CURRENT if mutable else FreshnessRequirement.HISTORICAL,
    )
    assert first.status is FreshnessStatus.SATISFIED
    assert first.requires_execution_time_verification
    assert second.effective_requirements == (FreshnessRequirement.HISTORICAL,)
    assert not second.requires_execution_time_verification
    assert first.data_as_of == (None if need_type is NeedType.ARTIFACTS else NOW)


async def test_current_read_does_not_invent_missing_source_time(
    scope: ContextScope, store: AsyncMock
) -> None:
    store.get_action_node.return_value.snapshot_updated_at = None
    (item,) = (
        await ContextService(store, clock=lambda: NOW).build_context(
            scope,
            ContextRequest(
                need_type=NeedType.ACTION_STATUS,
                purpose="Current",
                freshness_requirement=FreshnessRequirement.CURRENT,
            ),
        )
    ).items
    assert item.freshness_assessment.status is FreshnessStatus.SATISFIED
    assert item.observed_at == NOW
    assert item.freshness_assessment.data_as_of is None
