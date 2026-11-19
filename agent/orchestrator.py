"""Dispatches one validated decision within a trusted execution scope."""

import asyncio
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4, uuid5

from pydantic import JsonValue
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError

from agent.budget import ExecutionBudget
from agent.context_cache import (
    CacheEntryTooLarge,
    CacheHit,
    CacheMetadata,
    ExecutionContextCache,
)
from agent.context_models import (
    ContextError,
    ContextScope,
    ContextStatus,
    ContextUnavailableError,
)
from agent.context_service import ContextService
from agent.decisions import (
    AddItem,
    AgentDecision,
    CallTool,
    Complete,
    DecisionError,
    DecisionResult,
    DecisionStatus,
    DecisionType,
    LedgerPatch,
    MarkObsolete,
    RequestContext,
    SelectSkill,
    UpdateLedger,
    Yield,
)
from agent.diagnosis import (
    consumer_regression_match,
    summarize_consumer_metrics,
    summarize_current_deployment,
    verify_consumer_regression,
)
from agent.skill_registry import Skill, SkillRegistry
from agent.state import AgentState
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import metrics_query_key
from runtime.result_store import (
    ActionLedger,
    ActionWriterConflict,
    Artifact,
    ArtifactType,
    Completion,
    InvalidTransition,
    LedgerItem,
    LedgerRevisionConflict,
    LedgerUpdate,
    ResultBlock,
    ResultStore,
    WorkerCleanupTimeout,
    WriterLease,
)
from runtime.result_store import (
    ReferenceError as RuntimeReferenceError,
)

WRITE_TRANSPORT_ERRORS = (TimeoutError, ConnectionError, DBAPIError)
CORE_EVIDENCE_SOURCES = (
    "get_deployment_history",
    "query_service_logs",
)
INITIAL_LOG_WINDOW = timedelta(days=1)
METRICS_TOOL = "get_consumer_group_metrics"


def _write_ack_unknown(error: BaseException) -> bool:
    if isinstance(error, DBAPIError):
        sqlstate = getattr(error.orig, "sqlstate", None)
        return error.connection_invalidated or (
            isinstance(sqlstate, str)
            and (sqlstate.startswith("08") or sqlstate == "40003")
        )
    return isinstance(error, (TimeoutError, ConnectionError))


def _artifact_id_in_use(error: BaseException) -> bool:
    if not isinstance(error, IntegrityError):
        return False
    diag = getattr(error.orig, "diag", None)
    return (
        getattr(error.orig, "sqlstate", None) == "23505"
        and getattr(diag, "constraint_name", None) == "artifacts_pkey"
    )


def _same_json(left: JsonValue, right: JsonValue) -> bool:
    # JSON has a single number type, but Python treats True and 1 as equal.
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(
            _same_json(value, right[key]) for key, value in left.items()
        )
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(
            _same_json(a, b) for a, b in zip(left, right, strict=True)
        )
    return left == right


def _question_key(question: str) -> str:
    return " ".join(question.casefold().split())


def _unresolved_ledger_item(item: LedgerItem) -> bool:
    # Interpret only explicit status labels; the Agent remains responsible for
    # deciding whether evidence answers a question or leaves a partial gap.
    label = item.status.partition(":")[0].strip().upper()
    return label in {"GAP", "OPEN", "PENDING", "UNRESOLVED", "PARTIAL"}


class ArtifactIntegrityConflict(Exception):
    pass


class ArtifactWriteUnconfirmed(Exception):
    pass


class DecisionRejected(Exception):
    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


def failure(
    kind: DecisionType,
    status: DecisionStatus,
    code: str,
    message: str,
    *,
    output: JsonValue = None,
) -> DecisionResult:
    return DecisionResult(
        decision_type=kind,
        status=status,
        summary=message,
        output=output,
        error=DecisionError(
            code=code, message=message, retryable=status == "RETRYABLE_ERROR"
        ),
    )


def success(
    kind: DecisionType, summary: str, output: JsonValue = None
) -> DecisionResult:
    return DecisionResult(
        decision_type=kind, status="SUCCEEDED", summary=summary, output=output
    )


class DecisionOrchestrator:
    def __init__(
        self,
        *,
        store: ResultStore,
        tool_stores: Mapping[str, ResultStore],
        context_service: ContextService,
        cache: ExecutionContextCache,
        skills: SkillRegistry,
        gateway: ToolExecutor,
        scope: ContextScope,
        lease: WriterLease,
        agent_producer: str,
        budget: ExecutionBudget,
        service_id: str,
        initial_skill: str | None = None,
    ) -> None:
        if (
            scope.execution_id != lease.execution_id
            or scope.action_node_id != lease.action_node_id
        ):
            raise ValueError("Execution scope must match the trusted lease.")
        self.store = store
        self._tool_stores = tool_stores
        self._context = context_service
        cache.bind(lease.execution_id)
        self.cache = cache
        self.skills = skills
        self.gateway = gateway
        self.scope = scope
        self.lease = lease
        self._agent_producer = agent_producer
        self.budget = budget
        self._service_id = service_id
        self.selected_skill: Skill | None = (
            skills.get(initial_skill) if initial_skill is not None else None
        )
        if initial_skill is not None and self.selected_skill is None:
            raise ValueError("The trusted initial Skill must be registered.")
        self._artifact_refs: list[UUID] = []
        self._core_observations: list[Artifact] = []
        self._metrics_cache_refs: dict[str, UUID] = {}
        self._metrics_summary: dict[str, JsonValue] | None = None
        self._lease_lock = asyncio.Lock()
        self.finalized = False
        self.stopping = False

    async def renew_lease(self) -> bool:
        # A committed finish releases the lease. Wait until its outcome has been
        # confirmed before a heartbeat can interpret that release as ownership loss.
        async with self._lease_lock:
            if self.finalized or self.stopping:
                return False
            self.lease = await self.store.renew_lease(lease=self.lease)
            return True

    async def read_ledger(self) -> ActionLedger:
        return await self.store.read_ledger(
            task_id=self.scope.task_id,
            plan_version_id=self.scope.plan_version_id,
            action_node_id=self.scope.action_node_id,
        )

    def investigation_progress(self, ledger: ActionLedger) -> dict[str, JsonValue]:
        match = consumer_regression_match(
            self._core_observations, self._service_id, self._tool_stores.keys()
        )
        return {
            "evidence_floor": "CORRELATION_READY" if match else "NOT_YET_MET",
            "match": match,
            "current_deployment": summarize_current_deployment(
                self._core_observations, self._service_id
            ),
            "consumer_metrics": self._metrics_summary,
            "unresolved_item_ids": [
                str(item.item_id)
                for item in ledger.items
                if _unresolved_ledger_item(item)
            ],
            "observations_by_tool": {
                source: [
                    str(artifact.artifact_id)
                    for artifact in self._core_observations
                    if artifact.source == source
                ]
                for source in CORE_EVIDENCE_SOURCES
            },
        }

    def state_update(self) -> dict[str, object]:
        return {
            "context_index": self.cache.get_index(),
            "artifact_refs": tuple(self._artifact_refs[-50:]),
        }

    def initial_state(self) -> AgentState:
        return AgentState(
            task_id=self.scope.task_id,
            plan_version_id=self.scope.plan_version_id,
            active_action_node_id=self.scope.action_node_id,
            execution_id=self.lease.execution_id,
            result_refs=(self.lease.execution_id,),
        )

    def _reserve_tool(self) -> bool:
        return not self.stopping and self.budget.reserve_tool()

    async def dispatch(self, decision: AgentDecision) -> DecisionResult:
        try:
            if self.finalized or self.stopping:
                raise DecisionRejected(
                    "EXECUTION_CLOSED", "Execution is already closed."
                )
            match decision:
                case RequestContext():
                    return await self._request_context(decision)
                case SelectSkill():
                    skill = self.skills.get(decision.skill_name)
                    if skill is None:
                        return failure(
                            decision.type,
                            "REJECTED",
                            "SKILL_NOT_FOUND",
                            "Choose a registered Skill.",
                            output=list(self.skills.catalog()),
                        )
                    self.selected_skill = skill
                    return success(
                        decision.type, "Skill selected.", skill.model_dump(mode="json")
                    )
                case CallTool():
                    return await self._call_tool(decision)
                case UpdateLedger():
                    return await self._update_ledger(decision)
                case Complete():
                    return await self._complete(decision)
                case Yield():
                    return await self._yield(decision)
        except DecisionRejected as exc:
            return failure(decision.type, "REJECTED", exc.code, str(exc))
        except ContextUnavailableError as exc:
            if exc.reason == "database_worker_cleanup_unconfirmed":
                return failure(
                    decision.type,
                    "FATAL_ERROR",
                    "WORKER_STATE_UNCONFIRMED",
                    "Context read worker cleanup is unconfirmed.",
                )
            return failure(
                decision.type,
                "RETRYABLE_ERROR",
                exc.code,
                "Context is temporarily unavailable.",
            )
        except ContextError as exc:
            return failure(
                decision.type, "REJECTED", exc.code, "Context request was rejected."
            )
        except ArtifactIntegrityConflict:
            return failure(
                decision.type,
                "FATAL_ERROR",
                "ARTIFACT_INTEGRITY_CONFLICT",
                "Artifact identity is already bound to different data.",
            )
        except ArtifactWriteUnconfirmed:
            return failure(
                decision.type,
                "FATAL_ERROR",
                "ARTIFACT_WRITE_UNCONFIRMED",
                "The Artifact write could not be confirmed.",
            )
        except ActionWriterConflict:
            return failure(
                decision.type,
                "FATAL_ERROR",
                "EXECUTION_OWNERSHIP_LOST",
                "Execution cannot safely continue.",
            )
        except (PermissionError, RuntimeReferenceError):
            return failure(
                decision.type,
                "REJECTED",
                "SCOPE_OR_REFERENCE_INVALID",
                "Scope or evidence reference is unavailable.",
            )
        except WorkerCleanupTimeout:
            return failure(
                decision.type,
                "FATAL_ERROR",
                "WORKER_STATE_UNCONFIRMED",
                "Persistence worker cleanup is unconfirmed.",
            )
        except Exception:  # noqa: BLE001 - redact errors at the execution boundary
            return failure(
                decision.type,
                "FATAL_ERROR",
                "DECISION_EXECUTION_FAILED",
                "Decision could not be completed safely.",
            )

    async def _request_context(self, decision: RequestContext) -> DecisionResult:
        count = len(decision.runtime_needs) + len(decision.cache_refs)
        if self.budget.context_needs + count > self.budget.limits.context_needs:
            raise DecisionRejected(
                "CONTEXT_BUDGET_EXHAUSTED", "Context need budget is exhausted."
            )
        self.budget.context_needs += count
        output: list[JsonValue] = []
        missing = 0
        for ref in decision.cache_refs:
            entry = self.cache.get(ref)
            if isinstance(entry, CacheHit):
                output.append(
                    {
                        "metadata": entry.metadata.model_dump(mode="json"),
                        "content": entry.content,
                    }
                )
            else:
                missing += 1
                output.append({"cache_ref": str(ref), "error": entry.code})
        if decision.runtime_needs:
            bundle = await self._context.build_context(
                # The model can request history, but only within this trusted ActionNode.
                self.scope.model_copy(update={"execution_id": None}),
                tuple(need.to_request() for need in decision.runtime_needs),
            )
            for item in bundle.items:
                payload: dict[str, JsonValue] = item.model_dump(mode="json")
                items = payload.get("content")
                if isinstance(items, list) and item.need_type == "ARTIFACTS":
                    for artifact in items:
                        if isinstance(artifact, dict):
                            artifact.pop("producer_id", None)
                metadata = CacheMetadata(
                    description=item.need_type.value,
                    source_type="RUNTIME",
                    source_name=item.need_type.value,
                    fetched_at=bundle.generated_at,
                    observed_at=item.observed_at,
                    source_version=str(item.revision)
                    if item.revision is not None
                    else None,
                    completeness=item.status.value,
                    artifact_refs=item.source_refs
                    if item.need_type == "ARTIFACTS"
                    else (),
                )
                if item.status != ContextStatus.NOT_FOUND:
                    try:
                        entry_index = self.cache.put(payload, metadata)
                        payload = {**payload, "cache_ref": str(entry_index.cache_ref)}
                    except CacheEntryTooLarge:
                        payload = {
                            "need_type": item.need_type.value,
                            "error": "CONTEXT_ITEM_TOO_LARGE",
                        }
                output.append(payload)
                if item.status != ContextStatus.FOUND or "error" in payload:
                    missing += 1
        if missing:
            return failure(
                decision.type,
                "REJECTED" if missing >= len(output) else "PARTIAL",
                "CACHE_MISS"
                if all(
                    isinstance(item, dict) and item.get("error") == "CACHE_MISS"
                    for item in output
                )
                else "CONTEXT_INCOMPLETE",
                "Some requested context was unavailable or incomplete.",
                output=output,
            )
        return success(decision.type, "Requested context returned.", output)

    async def _append(
        self,
        kind: ArtifactType,
        source: str,
        content: JsonValue,
        *,
        refs: tuple[UUID, ...] = (),
        producer: str | None = None,
        artifact_id: UUID | None = None,
    ) -> Artifact:
        artifact = Artifact(
            artifact_id=artifact_id or uuid4(),
            execution_id=self.lease.execution_id,
            artifact_type=kind,
            source=source,
            producer_id=producer or self._agent_producer,
            producer_kind="TOOL" if producer else "AGENT",
            created_at=datetime.now(UTC),
            content=content,
            references=list(refs),
        )
        writer = self._tool_stores[producer] if producer else self.store
        if artifact_id is not None:
            existing = await self._find_optional(artifact.artifact_id)
            if existing is not None:
                result = self._confirm_artifact(existing, artifact)
                self._remember(result.artifact_id)
                return result

        # Runtime returns transport errors only after the transaction worker exits.
        # Cancellation and WorkerCleanupTimeout never take this replay path.
        for attempt in range(2):
            try:
                result = await writer.append_artifact(
                    artifact=artifact, lease=self.lease
                )
            except WRITE_TRANSPORT_ERRORS as exc:
                id_in_use = _artifact_id_in_use(exc)
                if not id_in_use and not _write_ack_unknown(exc):
                    raise
                existing = await self._read_after_artifact_error(artifact.artifact_id)
                if existing is not None:
                    result = self._confirm_artifact(existing, artifact)
                elif id_in_use:
                    raise ArtifactIntegrityConflict from None
                elif attempt == 0:
                    if not await self.renew_lease():
                        raise ActionWriterConflict("Execution is stopping.") from None
                    continue
                else:
                    raise ArtifactWriteUnconfirmed from None
            self._remember(result.artifact_id)
            return result
        raise AssertionError("Artifact retry budget must return or raise.")

    async def _read_after_artifact_error(self, artifact_id: UUID) -> Artifact | None:
        try:
            return await self._find_optional(artifact_id)
        except (
            TimeoutError,
            ConnectionError,
            SQLAlchemyError,
            PermissionError,
            RuntimeReferenceError,
        ):
            raise ArtifactWriteUnconfirmed from None

    @staticmethod
    def _confirm_artifact(existing: Artifact, expected: Artifact) -> Artifact:
        if not _same_json(
            existing.model_dump(mode="json", exclude={"created_at"}),
            expected.model_dump(mode="json", exclude={"created_at"}),
        ):
            raise ArtifactIntegrityConflict
        return existing

    def _remember(self, ref: UUID) -> None:
        self._artifact_refs = list(dict.fromkeys((*self._artifact_refs, ref)))[-50:]

    async def _find_optional(self, ref: UUID) -> Artifact | None:
        found = await self.store.list_artifacts(
            task_id=self.scope.task_id,
            action_node_id=self.scope.action_node_id,
            artifact_ids=(ref,),
        )
        return found[0] if found else None

    def _outside_initial_scope(self, decision: CallTool) -> bool:
        service = decision.arguments.get("service_id")
        if isinstance(service, str) and service != self._service_id:
            return True
        if decision.tool_name == "query_service_logs":
            start, end = decision.arguments.get("start"), decision.arguments.get("end")
            if isinstance(start, str) and isinstance(end, str):
                try:
                    return (
                        datetime.fromisoformat(end) - datetime.fromisoformat(start)
                        > INITIAL_LOG_WINDOW
                    )
                except (ValueError, TypeError):
                    # Gateway validates malformed or timezone-incompatible dates.
                    return False
        return False

    async def _check_scope_expansion(self, decision: CallTool) -> None:
        expansion = decision.expansion
        if expansion is not None:
            ledger = await self.read_ledger()
            item = next(
                (item for item in ledger.items if item.item_id == expansion.item_id),
                None,
            )
            if item is not None and _unresolved_ledger_item(item):
                evidence = await self._artifacts(item.artifact_refs)
                if any(
                    row.execution_id == self.lease.execution_id
                    and row.artifact_type == "OBSERVATION"
                    and row.producer_kind == "TOOL"
                    and row.producer_id in self._tool_stores
                    and isinstance(row.content, dict)
                    and "error_code" not in row.content
                    for row in evidence
                ):
                    return
        raise DecisionRejected(
            "INVESTIGATION_SCOPE_EXPANSION_REQUIRED",
            "Link an open or partial Ledger item backed by a tool observation from "
            "this execution. State the conflicting evidence or which recovery "
            "recommendation could change; otherwise keep this as a follow-up.",
        )

    async def _call_tool(self, decision: CallTool) -> DecisionResult:
        invocation_content: dict[str, JsonValue] = {
            "tool": decision.tool_name,
            "phase": "PROPOSED",
        }
        if self._outside_initial_scope(decision):
            await self._check_scope_expansion(decision)
            assert decision.expansion is not None
            invocation_content["scope_expansion"] = decision.expansion.model_dump(
                mode="json"
            )
        metrics_key = (
            metrics_query_key(decision.arguments)
            if decision.tool_name == METRICS_TOOL
            else None
        )
        if metrics_key is not None:
            if decision.refresh_reason is not None:
                invocation_content["refresh_reason"] = decision.refresh_reason
                self._metrics_cache_refs.pop(metrics_key, None)
            elif (cache_ref := self._metrics_cache_refs.get(metrics_key)) is not None:
                hit = self.cache.get(cache_ref)
                if isinstance(hit, CacheHit):
                    return success(
                        decision.type,
                        "Reused the persisted consumer metrics snapshot; no new query ran.",
                        {
                            "artifact_ref": str(hit.metadata.artifact_refs[0]),
                            "cache_ref": str(cache_ref),
                            "observation": hit.content,
                            "reused": True,
                        },
                    )
        # Persist the proposal before any external dispatch. Arguments are validated by Gateway.
        invocation = await self._append(
            "TOOL_INVOCATION",
            decision.tool_name,
            invocation_content,
        )
        outcome = await self.gateway.execute(
            decision.tool_name,
            decision.arguments,
            reserve_attempt=self._reserve_tool,
        )
        if outcome.response is None:
            await self._append(
                "OBSERVATION",
                decision.tool_name,
                {"error_code": outcome.code, "attempts": outcome.attempts},
                producer=outcome.producer_id,
                refs=(invocation.artifact_id,),
            )
            return failure(
                decision.type,
                "RETRYABLE_ERROR" if outcome.retryable else "REJECTED",
                outcome.code or "TOOL_EXECUTION_ERROR",
                "Gateway did not return an observation.",
            )
        response = outcome.response
        if (
            response.execution_id != self.lease.execution_id
            or response.attempt_id is not None
            or outcome.producer_id is None
        ):
            raise InvalidTransition("Unexpected read-only tool response binding.")
        artifact = await self._append(
            "OBSERVATION",
            decision.tool_name,
            response.payload,
            refs=(invocation.artifact_id,),
            producer=outcome.producer_id,
        )
        if decision.tool_name in CORE_EVIDENCE_SOURCES:
            self._core_observations.append(artifact)
        elif metrics_key is not None:
            self._metrics_summary = summarize_consumer_metrics(artifact)
        data = response.payload if isinstance(response.payload, dict) else {}
        metadata = CacheMetadata(
            description=decision.tool_name,
            source_type="TOOL",
            source_name=response.source,
            fetched_at=datetime.now(UTC),
            observed_at=response.observed_at,
            source_version=str(data["source_version"])
            if data.get("source_version") is not None
            else None,
            completeness=str(data.get("completeness", "UNKNOWN")),
            artifact_refs=(artifact.artifact_id,),
        )
        result: dict[str, JsonValue] = {"artifact_ref": str(artifact.artifact_id)}
        try:
            index = self.cache.put(response.payload, metadata)
            if metrics_key is not None and metadata.completeness == "COMPLETE":
                self._metrics_cache_refs[metrics_key] = index.cache_ref
            result["cache_ref"] = str(index.cache_ref)
            result["observation"] = response.payload
        except CacheEntryTooLarge:
            return failure(
                decision.type,
                "PARTIAL",
                "CACHE_ENTRY_TOO_LARGE",
                "Observation persisted but exceeds the cache limit.",
                output=result,
            )
        if metadata.completeness == "PARTIAL":
            return DecisionResult(
                decision_type=decision.type,
                status="PARTIAL",
                summary="Tool observation persisted. Additional results are available.",
                output=result,
            )
        return success(decision.type, "Tool observation persisted.", result)

    async def _artifacts(self, refs: list[UUID]) -> list[Artifact]:
        if not refs:
            return []
        rows = await self.store.list_artifacts(
            task_id=self.scope.task_id,
            action_node_id=self.scope.action_node_id,
            artifact_ids=tuple(set(refs)),
        )
        if {row.artifact_id for row in rows} != set(refs):
            raise DecisionRejected(
                "EVIDENCE_REFERENCE_INVALID",
                "An evidence reference is unavailable in this action.",
            )
        return rows

    async def _update_ledger(self, decision: UpdateLedger) -> DecisionResult:
        ledger = await self.read_ledger()
        try:
            update = await self._prepare_ledger_update(decision, ledger)
            saved = await self._save_ledger_update(update)
        except LedgerRevisionConflict:
            return self._conflict(await self.read_ledger(), decision.type)
        return success(decision.type, "Ledger updated.", {"revision": saved.revision})

    async def _prepare_ledger_update(
        self, patch: LedgerPatch, ledger: ActionLedger
    ) -> LedgerUpdate:
        if ledger.revision != patch.base_revision:
            raise LedgerRevisionConflict("Ledger patch revision is stale.")
        previous = {item.item_id: item for item in ledger.items}
        items = previous.copy()
        touched: set[UUID] = set()
        refs: list[UUID] = []
        for operation in patch.operations:
            if isinstance(operation, AddItem):
                existing = next(
                    (
                        item
                        for item in items.values()
                        if _question_key(item.question)
                        == _question_key(operation.question)
                        and item.status.strip().upper() != "OBSOLETE"
                    ),
                    None,
                )
                if existing is not None:
                    raise DecisionRejected(
                        "LEDGER_QUESTION_EXISTS",
                        f"Use UPDATE on item_id={existing.item_id} to revise this question; "
                        "retain any still-unresolved parts in that item.",
                    )
                item = LedgerItem(
                    item_id=uuid4(), **operation.model_dump(exclude={"type"})
                )
                items[item.item_id] = item
                refs.extend(item.artifact_refs)
                continue
            if operation.item_id not in items or operation.item_id in touched:
                raise DecisionRejected(
                    "LEDGER_ITEM_INVALID",
                    "Patch must address an existing item at most once.",
                )
            touched.add(operation.item_id)
            old = items[operation.item_id]
            changes = (
                {"status": "OBSOLETE"}
                if isinstance(operation, MarkObsolete)
                else operation.changes.model_dump(exclude_unset=True)
            )
            new = LedgerItem.model_validate({**old.model_dump(), **changes})
            items[new.item_id] = new
            refs.extend(new.artifact_refs)
        if list(items.values()) == ledger.items:
            raise DecisionRejected(
                "LEDGER_PATCH_NO_CHANGE", "Patch would not change the Ledger."
            )
        if any(
            item.status in {"PARTIAL", "RESOLVED"}
            and not item.artifact_refs
            and item != previous.get(item.item_id)
            for item in items.values()
        ):
            raise DecisionRejected(
                "LEDGER_EVIDENCE_REQUIRED",
                "Reference the evidence for answered parts of a PARTIAL or RESOLVED item. "
                "Keep the item OPEN when no evidence answers it yet.",
            )
        await self._artifacts(refs)
        return LedgerUpdate(
            action_node_id=self.scope.action_node_id,
            execution_id=self.lease.execution_id,
            update_id=uuid4(),
            expected_revision=ledger.revision,
            items=list(items.values()),
            artifact_refs=list(dict.fromkeys(refs)),
        )

    async def _save_ledger_update(self, update: LedgerUpdate) -> ActionLedger:
        try:
            return await self.store.update_ledger(update=update, lease=self.lease)
        except WRITE_TRANSPORT_ERRORS as exc:
            if not _write_ack_unknown(exc):
                raise
            # Reuse the exact candidate and id; Runtime may read back an already committed update.
            return await self.store.update_ledger(update=update, lease=self.lease)

    @staticmethod
    def _conflict(ledger: ActionLedger, kind: DecisionType) -> DecisionResult:
        return failure(
            kind,
            "REJECTED",
            "LEDGER_REVISION_CONFLICT",
            "Ledger changed. Reconsider the patch against the latest revision.",
            output={"revision": ledger.revision},
        )

    async def _complete(self, decision: Complete) -> DecisionResult:
        # Confirm ownership against the database before evaluating evidence; final writes recheck fencing.
        if not await self.renew_lease():
            raise ActionWriterConflict("Execution is stopping.")
        evidence = await self._artifacts(decision.evidence_refs)
        if not verify_consumer_regression(
            evidence, self._service_id, self._tool_stores.keys()
        ):
            raise DecisionRejected(
                "DIAGNOSIS_EVIDENCE_INSUFFICIENT",
                "Cite matching deployment and consumer parser-error observations.",
            )
        ledger = await self.read_ledger()
        try:
            update = None
            if decision.ledger_patch is not None:
                update = await self._prepare_ledger_update(
                    decision.ledger_patch, ledger
                )
                ledger = ledger.model_copy(
                    update={"revision": ledger.revision + 1, "items": update.items}
                )
            content = self._diagnosis_content(decision, ledger)
            if isinstance(content, DecisionResult):
                return content
            # Both proposals have been checked. Preserve the accepted Ledger even
            # if a later conclusion write or execution close cannot be confirmed.
            if update is not None:
                await self._save_ledger_update(update)
        except LedgerRevisionConflict:
            return self._conflict(await self.read_ledger(), decision.type)
        refs = tuple(sorted(set(decision.evidence_refs)))
        key = json.dumps([content, [str(ref) for ref in refs]], sort_keys=True)
        conclusion = await self._append(
            "CONCLUSION",
            "agent",
            content,
            refs=refs,
            artifact_id=uuid5(self.lease.execution_id, key),
        )
        completion = Completion(
            execution_status="SUCCEEDED",
            end_reason="COMPLETED",
            output_refs=[str(conclusion.artifact_id)],
            status_summary="Read-only diagnosis completed.",
        )
        await self._finish(completion, accepted=True)
        return success(
            decision.type,
            completion.status_summary,
            {
                "artifact_ref": str(conclusion.artifact_id),
                "unresolved_items": content["unresolved_items"],
            },
        )

    @staticmethod
    def _diagnosis_content(
        decision: Complete, ledger: ActionLedger
    ) -> dict[str, JsonValue] | DecisionResult:
        unresolved = [item for item in ledger.items if _unresolved_ledger_item(item)]
        disclosed_ids = set(decision.unresolved_item_ids)
        if disclosed_ids - {item.item_id for item in ledger.items}:
            raise DecisionRejected(
                "LEDGER_ITEM_INVALID",
                "Use the current investigation_progress.unresolved_item_ids.",
            )
        # A bundled report discloses every remaining gap, including items that
        # receive their IDs when applying its patch.
        if decision.ledger_patch is not None:
            disclosed_ids.update(item.item_id for item in unresolved)
        missing = [
            item
            for item in unresolved
            if item.item_id not in disclosed_ids
            and not any(
                _question_key(item.question) in _question_key(disclosure)
                for disclosure in decision.unresolved_items
            )
        ]
        if missing:
            return failure(
                decision.type,
                "REJECTED",
                "LEDGER_GAPS_UNDISCLOSED",
                "Review these Ledger items before completion. Update answered items by "
                "item_id; include each remaining question in unresolved_items.",
                output={
                    "revision": ledger.revision,
                    "items": [
                        {
                            "item_id": str(item.item_id),
                            "question": item.question,
                            "status": item.status,
                            "priority": item.priority,
                        }
                        for item in missing
                    ],
                },
            )
        return {
            "diagnosis": decision.conclusion,
            "unresolved_items": list(
                dict.fromkeys(
                    [
                        *decision.unresolved_items,
                        *(
                            item.question
                            for item in unresolved
                            if item.item_id in disclosed_ids
                        ),
                    ]
                )
            ),
            "scope": "READ_ONLY_DIAGNOSIS",
            "rollback_or_recovery_verified": False,
            "causal_root_cause_verified": False,
            "evidence_assessment": "CORRELATION_ONLY",
            "ledger_revision": ledger.revision,
            "unresolved_ledger_item_refs": [str(item.item_id) for item in unresolved],
        }

    async def _yield(self, decision: Yield) -> DecisionResult:
        artifact = await self._append(
            "DECISION",
            "agent",
            {
                "reason": decision.reason,
                "unresolved_items": list(decision.unresolved_items),
            },
        )
        await self._finish(
            Completion(
                execution_status="UNKNOWN",
                end_reason="YIELDED",
                output_refs=[str(artifact.artifact_id)],
                status_summary="Agent yielded execution.",
            )
        )
        return success(
            decision.type,
            "Agent yielded execution.",
            {"artifact_ref": str(artifact.artifact_id)},
        )

    async def _finish(self, completion: Completion, *, accepted: bool = False) -> None:
        finish = self.store.accept_result if accepted else self.store.finish_execution
        async with self._lease_lock:
            try:
                try:
                    await finish(lease=self.lease, completion=completion)
                except WRITE_TRANSPORT_ERRORS as exc:
                    if not _write_ack_unknown(exc):
                        raise
                    rows = await self._read_execution()
                    if (
                        len(rows) != 1
                        or rows[0].model_dump(include=set(Completion.model_fields))
                        != completion.model_dump()
                    ):
                        raise
            except WorkerCleanupTimeout:
                self.stopping = True
                raise
            self.finalized = True

    async def _read_execution(self) -> list[ResultBlock]:
        return await self.store.list_result_blocks(
            task_id=self.scope.task_id,
            plan_version_id=self.scope.plan_version_id,
            action_node_id=self.scope.action_node_id,
            execution_id=self.lease.execution_id,
        )

    async def stop_safely(self, reason: str) -> None:
        if not self.finalized:
            [execution] = await self._read_execution()
            if execution.execution_status != "RUNNING":
                self.finalized = True
                return
            # Use Runtime's database clock and fencing check; a stale lease cannot close an execution.
            self.lease = await self.store.renew_lease(lease=self.lease)
            await self._finish(
                Completion(
                    execution_status="UNKNOWN",
                    end_reason="COMPLETED",
                    status_summary=reason,
                )
            )
