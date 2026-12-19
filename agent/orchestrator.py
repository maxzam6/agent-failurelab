"""Dispatches one validated decision within a trusted execution scope."""

import asyncio
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4, uuid5

from pydantic import JsonValue, ValidationError
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError

from agent.budget import ExecutionBudget
from agent.canary_evidence import (
    CANARY_INSPECT,
    CANARY_READER,
    CanaryEvidenceError,
    declared_canary_risks,
    validate_canary_handoff,
)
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
    ScopeExpansion,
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
from agent.model_context import log_message_preview
from agent.repair import assess_repair
from agent.review_context import decision_state
from agent.skill_registry import Skill, SkillRegistry
from agent.state import AgentState
from agent.trace import ExecutionTrace, content_digest, trace_event
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import (
    SANDBOX_PRODUCER,
    LogsInput,
    ServicePage,
    metrics_query_key,
)
from runtime.authority import OperationProposal
from runtime.preflight_capture import PreflightCapture
from runtime.repair_claims import REQUIRED_PREDICATES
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
from sandbox.authority import ROLLBACK
from sandbox.broker_provenance import (
    BROKER_ANALYSES,
    BROKER_PARSER_SOURCE,
    BROKER_RECORD_TOOL,
    BROKER_SCHEMA_SOURCE,
    analyze_broker_record,
    read_broker_record,
)
from sandbox.scenario import BROKER, CONSUMER

WRITE_TRANSPORT_ERRORS = (TimeoutError, ConnectionError, DBAPIError)
CORE_EVIDENCE_SOURCES = (
    "get_deployment_history",
    "query_service_logs",
)
INITIAL_LOG_WINDOW = timedelta(days=1)
METRICS_TOOL = "get_consumer_group_metrics"
LOGS_TOOL = "query_service_logs"
HEALTH_TOOL = "get_service_health"
DEPLOYMENTS_TOOL = "get_deployment_history"
BROKER_SCHEMA_REJECTION = "EVENT_SCHEMA_REJECTED"
BASELINE_CAPTURE_QUESTION = "What baseline state was captured for consumer rollback?"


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


def _matching_log_rows(
    content: JsonValue, service: str, error_code: str
) -> list[dict[str, JsonValue]]:
    if not isinstance(content, dict) or content.get("service_id") != service:
        return []
    rows = content.get("items")
    if not isinstance(rows, list):
        return []
    return [
        row
        for row in rows
        if isinstance(row, dict) and row.get("error_code") == error_code
    ]


class ArtifactIntegrityConflict(Exception):
    pass


class ArtifactWriteUnconfirmed(Exception):
    pass


class DecisionRejected(Exception):
    def __init__(self, code: str, message: str, *, output: JsonValue = None) -> None:
        self.code = code
        self.output = output
        super().__init__(message)


def failure(
    kind: DecisionType,
    status: DecisionStatus,
    code: str,
    message: str,
    *,
    output: JsonValue = None,
) -> DecisionResult:
    stage = {
        "CALL_TOOL": "tool_read",
        "REQUEST_CONTEXT": "context_read",
        "SELECT_SKILL": "skill_selection",
        "UPDATE_LEDGER": "ledger_update",
        "COMPLETE": "report_submission",
        "YIELD": "pause_submission",
    }[kind]
    error = DecisionError(code=code, message=message, stage=stage)
    if status == "FATAL_ERROR":
        error.next_action = (
            "RECONCILE"
            if code in {"ARTIFACT_WRITE_UNCONFIRMED", "WORKER_STATE_UNCONFIRMED"}
            else "STOP"
        )
    elif code.endswith("BUDGET_EXHAUSTED"):
        error.write_state = "NOT_ATTEMPTED"
        error.next_action = "CLOSE"
    elif status == "RETRYABLE_ERROR":
        error.write_state = "NOT_ATTEMPTED"  # The failed operation is a read.
        error.next_action = "WAIT"
        error.retryable = True
    elif code in {
        "TOOL_RESOURCE_DENIED",
        "TOOL_PERMISSION_DENIED",
        "SIDE_EFFECT_DENIED",
        "SCOPE_OR_REFERENCE_INVALID",
        "REPORT_NOT_READY",
        "PAUSE_REQUIRES_BLOCKER",
    }:
        error.write_state = "NOT_ATTEMPTED"
        error.next_action = "REPLAN"
    else:
        error.write_state = (
            "NOT_COMMITTED"
            if kind in {"UPDATE_LEDGER", "COMPLETE", "YIELD"}
            else "NOT_ATTEMPTED"
        )
        error.next_action = "CORRECT"
    return DecisionResult(
        decision_type=kind,
        status=status,
        summary=message,
        output=output,
        error=error,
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
        completion_policy: Literal[
            "CORRELATION", "EVIDENCE_REPORT", "CANARY_REPORT"
        ] = "EVIDENCE_REPORT",
        trace: ExecutionTrace | None = None,
        scenario_label: str | None = None,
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
        self.trace = trace or ExecutionTrace.from_env(
            lease.execution_id, scenario_label=scenario_label
        )
        self.lease = lease
        self._agent_producer = agent_producer
        self.budget = budget
        self._service_id = service_id
        self._completion_policy = completion_policy
        self.selected_skill: Skill | None = (
            skills.get(initial_skill) if initial_skill is not None else None
        )
        if initial_skill is not None and self.selected_skill is None:
            raise ValueError("The trusted initial Skill must be registered.")
        self._baseline_capture: tuple[Artifact, PreflightCapture] | None = None
        self._artifact_refs: list[UUID] = []
        self._observation_refs: dict[UUID, str] = {}
        self._observations: list[Artifact] = []
        self._log_queries: dict[UUID, LogsInput] = {}
        self._approved_expansions: dict[str, ScopeExpansion] = {}
        self._broker_checks: dict[UUID, set[UUID]] = {}
        self._metrics_cache_refs: dict[str, UUID] = {}
        self._health_cache_refs: dict[str, UUID] = {}
        self._deployment_cache_refs: dict[str, UUID] = {}
        self._metrics_summary: dict[str, JsonValue] | None = None
        self._lease_lock = asyncio.Lock()
        self.finalized = False
        self.stopping = False

    def bind_baseline_capture(
        self, artifact: Artifact, *, trusted_producer_id: str
    ) -> None:
        """Declare the host-selected persisted Capture for this investigation only."""
        if (
            self._baseline_capture is not None
            or artifact.execution_id != self.lease.execution_id
            or artifact.artifact_type != "OBSERVATION"
            or artifact.source != "capture"
            or artifact.producer_kind != "RUNTIME"
            or artifact.producer_id != trusted_producer_id
            or not isinstance(artifact.content, dict)
        ):
            raise ValueError(
                "Expected one Runtime baseline Observation from this execution."
            )
        capture = PreflightCapture.model_validate(
            artifact.content.get("preflight_capture")
        )
        if (
            capture.task_id != self.scope.task_id
            or capture.target.resource_id != self._service_id
            or capture.target.resource_type != "DEPLOYMENT"
            or capture.contract_id != "sandbox.consumer-rollback"
        ):
            raise ValueError("Baseline Capture does not match the investigation scope.")
        self._baseline_capture = (artifact.model_copy(deep=True), capture)

    async def check_baseline_capture_binding(
        self, required_state: Mapping[str, JsonValue] | None = None
    ) -> None:
        """Enforce an explicit host declaration before using model decisions."""
        if required_state is None:
            action = await self.store.get_action_node(
                task_id=self.scope.task_id,
                plan_version_id=self.scope.plan_version_id,
                action_node_id=self.scope.action_node_id,
            )
            required_state = action.required_state
        if "baseline_capture_artifact_id" not in required_state:
            return

        declared = required_state["baseline_capture_artifact_id"]
        try:
            ref = UUID(declared) if isinstance(declared, str) else None
        except ValueError:
            ref = None
        if ref is None:
            raise DecisionRejected(
                "BASELINE_CAPTURE_BINDING_INVALID",
                "Action must declare a valid baseline_capture_artifact_id.",
            )
        if self._baseline_capture is None:
            raise DecisionRejected(
                "BASELINE_CAPTURE_BINDING_REQUIRED",
                "Host must bind the declared Baseline Capture before investigation.",
            )
        artifact, _ = self._baseline_capture
        if ref == artifact.artifact_id:
            rows = await self.store.list_artifacts(
                task_id=self.scope.task_id,
                action_node_id=self.scope.action_node_id,
                execution_id=self.scope.execution_id,
                artifact_ids=(ref,),
                valid_only=True,
            )
            if rows == [artifact]:
                return
        raise DecisionRejected(
            "BASELINE_CAPTURE_BINDING_INVALID",
            "Host binding must match the declared and valid Baseline Capture in this execution.",
        )

    async def baseline_capture_context(
        self, ledger: ActionLedger
    ) -> dict[str, JsonValue] | None:
        if self._baseline_capture is None:
            return None
        artifact, capture = self._baseline_capture
        candidates = [
            item
            for item in ledger.items
            if item.status.strip().upper() != "OBSOLETE"
            and _question_key(item.question) == _question_key(BASELINE_CAPTURE_QUESTION)
        ]
        evidence_refs = {
            ref
            for item in candidates
            for ref in item.artifact_refs
            if ref != artifact.artifact_id
        }
        broker_refs: set[UUID] = set()
        if evidence_refs:
            broker_sources = BROKER_ANALYSES | {BROKER_RECORD_TOOL}
            rows = await self.store.list_artifacts(
                task_id=self.scope.task_id,
                action_node_id=self.scope.action_node_id,
                artifact_ids=tuple(evidence_refs),
            )
            broker_refs = {
                row.artifact_id for row in rows if row.source in broker_sources
            }
        mixed_ids = {
            item.item_id
            for item in candidates
            if broker_refs.intersection(item.artifact_refs)
        }
        linked: list[JsonValue] = [
            str(item.item_id)
            for item in candidates
            if item.item_id not in mixed_ids
            and item.finding.strip()
            and artifact.artifact_id in item.artifact_refs
        ]
        if mixed_ids:
            finding_instruction = (
                "For each item_id in mixed_finding_ids, use UPDATE_LEDGER with UPDATE to remove Broker references "
                "only, including the original record and its analyses. Preserve the original Capture artifact_ref "
                "and all other valid baseline evidence. Keep Broker evidence in separate Findings. After cleanup, "
                "reuse an existing clean Finding that already links the Capture if available. Otherwise, UPDATE "
                "an existing finding_ids item to link the original Capture. ADD a Baseline Finding only when "
                "finding_ids is empty. Select one valid Baseline Finding for the handoff."
            )
        elif linked:
            finding_instruction = "Reuse an item from linked_finding_ids. Do not ADD another Baseline Finding."
        elif candidates:
            finding_instruction = (
                "Use UPDATE_LEDGER with UPDATE on an existing finding_ids item_id. "
                "Describe the captured deployment state, retain baseline evidence already cited, "
                "and add the original artifact_ref to artifact_refs. Do not ADD another Baseline Finding."
            )
        else:
            finding_instruction = (
                "If a Baseline Finding already cites this Capture under a different question, "
                "use UPDATE_LEDGER with UPDATE on its existing item_id and copy finding_question "
                "verbatim into changes.question. Do not ADD a replacement. Otherwise, use "
                "UPDATE_LEDGER with ADD once and copy finding_question verbatim into ADD.question. "
                "Do not rephrase it or add words. Describe the captured deployment state in finding "
                "and put the original artifact_ref in artifact_refs. Other Findings may use "
                "natural-language questions."
            )
        return {
            "artifact_ref": str(artifact.artifact_id),
            "artifact_type": artifact.artifact_type,
            "source": artifact.source,
            "producer_kind": artifact.producer_kind,
            "producer_id": artifact.producer_id,
            "purpose": "Captured rollback baseline state, separate from Broker and causal findings.",
            "captured_deployment": next(
                (
                    state.state
                    for state in capture.resource_states
                    if state.resource == capture.target
                ),
                {},
            ),
            "deployment_eligible": capture.deployment_eligible,
            "finding_question": BASELINE_CAPTURE_QUESTION,
            "finding_ids": [str(item.item_id) for item in candidates],
            "linked_finding_ids": linked,
            "mixed_finding_ids": [
                str(item.item_id) for item in candidates if item.item_id in mixed_ids
            ],
            "instruction": (
                f"Before closing a rollback evidence handoff, {finding_instruction} "
                "Select the Baseline Finding in repair.finding_refs and cite the same Artifact ID "
                "in the report and repair.evidence_refs. Keep the Capture separate from Broker "
                "Claim Findings and preserve historical evidence."
            ),
        }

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

    def _canary_read(self, evidence: list[Artifact]) -> dict[str, JsonValue] | None:
        """Project a persisted tool observation, never the candidate or Capture."""
        for row in reversed(evidence):
            data = row.content
            if (
                row.execution_id == self.lease.execution_id
                and row.artifact_type == "OBSERVATION"
                and row.producer_kind == "TOOL"
                and row.producer_id == CANARY_READER
                and row.producer_id in self._tool_stores
                and row.source == CANARY_INSPECT
                and isinstance(data, dict)
                and data.get("service_id") == self._service_id
                and "error_code" not in data
            ):
                return {
                    "artifact_ref": str(row.artifact_id),
                    **{
                        key: data.get(key)
                        for key in (
                            "service_id",
                            "environment_id",
                            "collection_enabled",
                            "pause_reason",
                            "generation",
                            "sample_count",
                            "completeness",
                        )
                    },
                }
        return None

    def investigation_progress(self, ledger: ActionLedger) -> dict[str, JsonValue]:
        if self._completion_policy == "CANARY_REPORT":
            observation = self._canary_read(self._observations)
            # A limited report can describe a mismatch. READY still requires the
            # independent comparison against the bound Capture at submission.
            return {
                "completion_policy": self._completion_policy,
                "report_ready": observation is not None,
                "evidence_floor": "CANARY_OBSERVED" if observation else "NOT_YET_MET",
                "canary_observation": observation,
                "unresolved_item_ids": [
                    str(item.item_id)
                    for item in ledger.items
                    if _unresolved_ledger_item(item)
                ],
            }
        match = consumer_regression_match(
            self._observations, self._service_id, self._tool_stores.keys()
        )
        report_ready = (
            match is not None
            if self._completion_policy == "CORRELATION"
            else self._report_evidence_ready(self._observations)
        )
        broker_evidence: list[JsonValue] = [
            {"artifact_ref": str(ref), "source": source}
            for ref, source in self._observation_refs.items()
            if source in BROKER_ANALYSES | {BROKER_RECORD_TOOL}
        ]
        return {
            "evidence_floor": "CORRELATION_READY" if match else "NOT_YET_MET",
            "match": match,
            "current_deployment": summarize_current_deployment(
                self._observations, self._service_id
            ),
            "deployments_seen": self._deployment_comparisons(),
            "report_ready": report_ready,
            "completion_policy": self._completion_policy,
            "consumer_metrics": self._metrics_summary,
            "service_health": [
                {
                    "service_id": service,
                    "artifact_ref": str(hit.metadata.artifact_refs[0]),
                    "health": hit.content.get("health"),
                    "data_as_of": hit.content.get("data_as_of"),
                    "projection_offset": hit.content.get("projection_offset"),
                    "deployment_id": hit.content.get("current_deployment_id"),
                }
                for service, ref in self._health_cache_refs.items()
                if isinstance(hit := self.cache.get(ref), CacheHit)
                and isinstance(hit.content, dict)
            ],
            "scope": self._investigation_scope(ledger),
            **({"broker_evidence_refs": broker_evidence} if broker_evidence else {}),
            "log_coverage": self._log_coverage(),
            "unresolved_item_ids": [
                str(item.item_id)
                for item in ledger.items
                if _unresolved_ledger_item(item)
            ],
            "observations_by_tool": {
                source: [
                    str(artifact.artifact_id)
                    for artifact in self._observations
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

    def _deployment_comparisons(self) -> list[JsonValue]:
        results: list[JsonValue] = []
        for service in self._deployment_cache_refs:
            summary = summarize_current_deployment(self._observations, service)
            if summary is None:
                continue
            deployed_at = summary.get("deployed_at")
            if isinstance(deployed_at, str):
                anchor = datetime.fromisoformat(deployed_at)
                summary["comparison_window"] = {
                    "service_id": service,
                    "start": (anchor - timedelta(minutes=10)).isoformat(),
                    "end": (anchor + timedelta(minutes=3)).isoformat(),
                }
            results.append(summary)
        return results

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
            if isinstance(decision, (UpdateLedger, Complete, Yield)):
                patch = (
                    decision
                    if isinstance(decision, UpdateLedger)
                    else decision.ledger_patch
                )
                if patch is not None:
                    trace_event(
                        "ledger_patch_rejected",
                        patch=patch.model_dump(mode="json", exclude_unset=True),
                        reason=exc.code,
                        details=exc.output,
                        database_commit="NOT_ATTEMPTED",
                    )
            return failure(
                decision.type, "REJECTED", exc.code, str(exc), output=exc.output
            )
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
        trace_event(
            "context_read_requested",
            cache_refs=[str(ref) for ref in decision.cache_refs],
            runtime_needs=[
                need.model_dump(mode="json") for need in decision.runtime_needs
            ],
        )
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
            trace_event(
                "context_read_result",
                cache_ref=str(ref),
                status="FOUND" if isinstance(entry, CacheHit) else entry.code,
                artifact_refs=[str(x) for x in entry.metadata.artifact_refs]
                if isinstance(entry, CacheHit)
                else [],
            )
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
                trace_event(
                    "context_read_result",
                    need_type=item.need_type.value,
                    status=item.status.value,
                    artifact_refs=[str(ref) for ref in item.source_refs],
                    revision=item.revision,
                )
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

    async def save_review_state(self, state: dict) -> None:
        """Persist validated advisory state under this execution's existing writer lease."""
        await self._append(
            "DECISION",
            "review_control",
            state,
            artifact_id=uuid5(self.lease.execution_id, content_digest(state)),
        )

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
                if self.trace is not None:
                    self.trace.available_artifact_ids.add(str(result.artifact_id))
                    self.trace.emit(
                        "artifact_persisted",
                        artifact_id=str(result.artifact_id),
                        artifact_type=kind,
                        source=source,
                        content_digest=content_digest(result.content),
                        references=[str(ref) for ref in refs],
                        reconciled=True,
                    )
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
            if self.trace is not None:
                self.trace.available_artifact_ids.add(str(result.artifact_id))
                self.trace.emit(
                    "artifact_persisted",
                    artifact_id=str(result.artifact_id),
                    artifact_type=kind,
                    source=source,
                    content_digest=content_digest(result.content),
                    references=[str(ref) for ref in refs],
                )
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
        return (
            isinstance(service, str) and service != self._service_id
        ) or self._wide_log_query(decision)

    def _expansion_item_ids(self, ledger: ActionLedger) -> list[JsonValue]:
        return [
            str(item.item_id)
            for item in ledger.items
            if _unresolved_ledger_item(item)
            and any(
                ref in self._observation_refs
                and self._observation_refs[ref] not in BROKER_ANALYSES
                for ref in item.artifact_refs
            )
        ]

    def _investigation_scope(self, ledger: ActionLedger) -> dict[str, JsonValue]:
        scope: dict[str, JsonValue] = {
            "initial_service_id": self._service_id,
            "previously_expanded_services": [
                service for service in sorted(self._approved_expansions)
            ],
            "expansion_item_ids": self._expansion_item_ids(ledger),
        }
        if self._broker_checks or any(
            artifact.source == LOGS_TOOL
            and _matching_log_rows(artifact.content, CONSUMER, "EVENT_PARSE_ERROR")
            for artifact in self._observations
        ):
            scope["broker_log_check"] = self._broker_log_progress(ledger)
        return scope

    def _broker_log_progress(self, ledger: ActionLedger) -> dict[str, JsonValue]:
        linked = {item.item_id: set(item.artifact_refs) for item in ledger.items}
        refs = set().union(*self._broker_checks.values())
        return {
            "tool_name": LOGS_TOOL,
            "service_id": BROKER,
            "error_code": BROKER_SCHEMA_REJECTION,
            "next_action": (
                "If an upstream format error could change the diagnosis, query Broker "
                "logs with start and end covering the relevant parse error, using level "
                "ERROR and no deployment_id or error_code argument. Choose a current "
                "expansion_item_id supported by an observation or first record an open "
                "gap with that observation. Explain why the result could change the "
                "recommendation. Keep an empty or failed check unresolved. If a match "
                "is available, cite its Artifact ID in that item's artifact_refs and "
                "in the handoff. Explain how it affects the hypothesis."
            ),
            "checks": [
                {
                    "item_id": str(item_id),
                    "artifact_refs": [str(ref) for ref in sorted(evidence)],
                    "linked": bool(evidence and evidence <= linked.get(item_id, set())),
                }
                for item_id, evidence in self._broker_checks.items()
            ],
            "observations": [
                {
                    "artifact_ref": str(artifact.artifact_id),
                    "rows": [
                        {
                            "log_id": row.get("log_id"),
                            "occurred_at": row.get("occurred_at"),
                            "error_code": BROKER_SCHEMA_REJECTION,
                            **log_message_preview(row.get("message")),
                        }
                        for row in _matching_log_rows(
                            artifact.content, BROKER, BROKER_SCHEMA_REJECTION
                        )[:3]
                    ],
                }
                for artifact in self._observations
                if artifact.artifact_id in refs
            ],
        }

    @staticmethod
    def _wide_log_query(decision: CallTool) -> bool:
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

    async def _check_scope_expansion(self, decision: CallTool) -> ScopeExpansion:
        expansion = decision.expansion
        service = decision.arguments.get("service_id")
        if (
            expansion is None
            and isinstance(service, str)
            and not self._wide_log_query(decision)
        ):
            expansion = self._approved_expansions.get(service)
        ledger = await self.read_ledger()
        if expansion is not None:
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
                    return expansion
        eligible = self._expansion_item_ids(ledger)
        raise DecisionRejected(
            "INVESTIGATION_SCOPE_EXPANSION_REQUIRED",
            "Link an open or partial Ledger item backed by a tool observation from "
            "this execution. State the conflicting evidence or which recovery "
            "recommendation could change; otherwise keep this as a follow-up.",
            output={
                "field": "expansion",
                "service_id": decision.arguments.get("service_id"),
                "supplied_item_id": str(expansion.item_id) if expansion else None,
                "eligible_item_ids": eligible,
                **(
                    {
                        "correction": (
                            "Resubmit with expansion.item_id from eligible_item_ids, "
                            "trigger CHANGES_RECOMMENDATION or CONTRADICTORY_EVIDENCE, "
                            "and a reason explaining what the Broker evidence would change. "
                            "Do not repeat the unchanged request."
                            if eligible
                            else "First record an open Ledger item with a current tool "
                            "observation in artifact_refs, then use its ID for expansion."
                        )
                    }
                    if service == BROKER
                    else {}
                ),
            },
        )

    def _log_coverage(self) -> list[JsonValue]:
        coverage: list[JsonValue] = []
        for ref, query in self._log_queries.items():
            hit = self.cache.get(ref)
            if not isinstance(hit, CacheHit) or not isinstance(hit.content, dict):
                continue
            rows = hit.content.get("items")
            coverage.append(
                {
                    "query": query.model_dump(mode="json", exclude_none=True),
                    "artifact_ref": str(hit.metadata.artifact_refs[0]),
                    "completeness": hit.metadata.completeness,
                    "rows": [
                        {
                            "deployment_id": row.get("deployment_id"),
                            "occurred_at": row.get("occurred_at"),
                            "error_code": row.get("error_code"),
                            **log_message_preview(row.get("message")),
                        }
                        for row in rows[:5]
                        if isinstance(row, dict)
                    ]
                    if isinstance(rows, list)
                    else [],
                }
            )
        return coverage

    def _reuse_logs(self, query: LogsInput) -> DecisionResult | None:
        if query.cursor is not None or query.start >= query.end:
            return None
        for ref, previous in reversed(self._log_queries.items()):
            if (
                previous.cursor is not None
                or previous.service_id != query.service_id
                or not previous.start <= query.start < query.end <= previous.end
                or previous.level is not None
                and previous.level != query.level
                or previous.deployment_id is not None
                and previous.deployment_id != query.deployment_id
            ):
                continue
            hit = self.cache.get(ref)
            if (
                not isinstance(hit, CacheHit)
                or hit.metadata.completeness != "COMPLETE"
                or not isinstance(hit.content, dict)
            ):
                continue
            rows = hit.content.get("items")
            if not isinstance(rows, list) or len(rows) > query.limit:
                continue
            try:
                same_rows = all(
                    isinstance(row, dict)
                    and isinstance(at := row.get("occurred_at"), str)
                    and query.start <= datetime.fromisoformat(at) < query.end
                    and (query.level is None or row.get("level") == query.level)
                    and (
                        query.deployment_id is None
                        or row.get("deployment_id") == query.deployment_id
                    )
                    for row in rows
                )
            except (ValueError, TypeError):
                continue
            if same_rows:
                return success(
                    "CALL_TOOL",
                    "The existing complete observation covers this query and has the same rows.",
                    {
                        "artifact_ref": str(hit.metadata.artifact_refs[0]),
                        "cache_ref": str(ref),
                        "observation": hit.content,
                        "reused": True,
                    },
                )
        return None

    async def _call_tool(self, decision: CallTool) -> DecisionResult:
        trace_event(
            "tool_selected",
            tool_name=decision.tool_name,
            arguments=decision.arguments,
            refresh_reason=decision.refresh_reason,
            service_id=decision.arguments.get("service_id"),
            scope_validation="PENDING"
            if self._outside_initial_scope(decision)
            else "IN_SCOPE",
        )
        invocation_content: dict[str, JsonValue] = {
            "tool": decision.tool_name,
            "phase": "PROPOSED",
        }
        expansion = None
        if self._outside_initial_scope(decision):
            try:
                expansion = await self._check_scope_expansion(decision)
            except DecisionRejected as exc:
                trace_event(
                    "tool_scope",
                    tool_name=decision.tool_name,
                    accepted=False,
                    reason=exc.code,
                )
                raise
            trace_event(
                "tool_scope",
                tool_name=decision.tool_name,
                accepted=True,
                expansion=expansion.model_dump(mode="json"),
            )
            invocation_content["scope_expansion"] = expansion.model_dump(mode="json")
            if decision.expansion is None:
                invocation_content["scope_expansion_reused"] = True
        service = decision.arguments.get("service_id")
        broker_refs = (
            self._broker_checks.setdefault(expansion.item_id, set())
            if service == BROKER and decision.tool_name == LOGS_TOOL and expansion
            else None
        )
        health_key = (
            service
            if decision.tool_name == HEALTH_TOOL
            and isinstance(service, str)
            and len(decision.arguments) == 1
            else None
        )
        if health_key is not None:
            if decision.refresh_reason is not None:
                self._health_cache_refs.pop(health_key, None)
                invocation_content["refresh_reason"] = decision.refresh_reason
            elif (health_ref := self._health_cache_refs.get(health_key)) is not None:
                hit = self.cache.get(health_ref)
                if isinstance(hit, CacheHit):
                    trace_event(
                        "tool_cache",
                        tool_name=decision.tool_name,
                        status="HIT",
                        cache_ref=str(health_ref),
                        artifact_id=str(hit.metadata.artifact_refs[0]),
                        dispatched=False,
                    )
                    return success(
                        decision.type,
                        "Reused the recorded health snapshot; no new query ran.",
                        {
                            "artifact_ref": str(hit.metadata.artifact_refs[0]),
                            "cache_ref": str(health_ref),
                            "observation": hit.content,
                            "reused": True,
                        },
                    )
        logs_query = None
        deployment_query = None
        if decision.tool_name == DEPLOYMENTS_TOOL:
            try:
                deployment_query = ServicePage.model_validate_json(
                    json.dumps(decision.arguments, allow_nan=False)
                )
            except (ValidationError, ValueError, TypeError, RecursionError):
                pass
            if deployment_query is not None and deployment_query.cursor is None:
                service_id = deployment_query.service_id
                if decision.refresh_reason is not None:
                    self._deployment_cache_refs.pop(service_id, None)
                    invocation_content["refresh_reason"] = decision.refresh_reason
                elif (
                    deployment_ref := self._deployment_cache_refs.get(service_id)
                ) is not None:
                    hit = self.cache.get(deployment_ref)
                    if isinstance(hit, CacheHit) and isinstance(hit.content, dict):
                        rows = hit.content.get("items")
                        if (
                            isinstance(rows, list)
                            and len(rows) <= deployment_query.limit
                        ):
                            trace_event(
                                "tool_cache",
                                tool_name=decision.tool_name,
                                status="HIT",
                                cache_ref=str(deployment_ref),
                                artifact_id=str(hit.metadata.artifact_refs[0]),
                                dispatched=False,
                            )
                            return success(
                                decision.type,
                                "Reused the complete deployment observation; no new query ran.",
                                {
                                    "artifact_ref": str(hit.metadata.artifact_refs[0]),
                                    "cache_ref": str(deployment_ref),
                                    "observation": hit.content,
                                    "reused": True,
                                },
                            )
        if decision.tool_name == LOGS_TOOL:
            try:
                logs_query = LogsInput.model_validate_json(
                    json.dumps(decision.arguments, allow_nan=False)
                )
            except (ValidationError, ValueError, TypeError, RecursionError):
                pass  # Gateway reports invalid arguments.
            if decision.refresh_reason is not None:
                invocation_content["refresh_reason"] = decision.refresh_reason
            elif logs_query is not None and (reused := self._reuse_logs(logs_query)):
                if (
                    broker_refs is not None
                    and isinstance(reused.output, dict)
                    and isinstance(ref := reused.output.get("artifact_ref"), str)
                    and _matching_log_rows(
                        reused.output.get("observation"),
                        BROKER,
                        BROKER_SCHEMA_REJECTION,
                    )
                ):
                    broker_refs.add(UUID(ref))
                trace_event(
                    "tool_cache",
                    tool_name=decision.tool_name,
                    status="REUSE",
                    artifact_id=reused.output.get("artifact_ref")
                    if isinstance(reused.output, dict)
                    else None,
                    dispatched=False,
                )
                return reused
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
                    trace_event(
                        "tool_cache",
                        tool_name=decision.tool_name,
                        status="HIT",
                        cache_ref=str(cache_ref),
                        artifact_id=str(hit.metadata.artifact_refs[0]),
                        dispatched=False,
                    )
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
        trace_event(
            "tool_cache", tool_name=decision.tool_name, status="MISS", dispatched=True
        )
        outcome = await self.gateway.execute(
            decision.tool_name,
            decision.arguments,
            reserve_attempt=self._reserve_tool,
        )
        if outcome.response is None:
            failed_artifact = await self._append(
                "OBSERVATION",
                decision.tool_name,
                {"error_code": outcome.code, "attempts": outcome.attempts},
                producer=outcome.producer_id,
                refs=(invocation.artifact_id,),
            )
            trace_event(
                "tool_observation",
                tool_name=decision.tool_name,
                artifact_id=str(failed_artifact.artifact_id),
                status="ERROR",
                error_code=outcome.code,
            )
            return failure(
                decision.type,
                "RETRYABLE_ERROR" if outcome.retryable else "REJECTED",
                outcome.code or "TOOL_EXECUTION_ERROR",
                {
                    "TOOL_INPUT_INVALID": "Correct the specified tool arguments; no request was dispatched.",
                    "TOOL_RESOURCE_DENIED": "Choose an authorized resource; repeating this request will be denied.",
                    "TOOL_PERMISSION_DENIED": "This tool is unavailable to the current caller.",
                    "TOOL_NOT_REGISTERED": "Choose a tool from the supplied catalog.",
                }.get(
                    outcome.code or "", "The tool read did not return an observation."
                ),
                output={
                    "tool_name": decision.tool_name,
                    "attempts": outcome.attempts,
                    "details": outcome.details,
                },
            )
        response = outcome.response
        if (
            response.execution_id != self.lease.execution_id
            or response.attempt_id is not None
            or outcome.producer_id is None
        ):
            raise InvalidTransition("Unexpected read-only tool response binding.")
        record = None
        if decision.tool_name == BROKER_RECORD_TOOL:
            record = read_broker_record(response.payload)
            if record is None or outcome.producer_id != SANDBOX_PRODUCER:
                return failure(
                    decision.type,
                    "REJECTED",
                    "BROKER_RECORD_UNVERIFIED",
                    "The trusted Broker tool did not supply a verifiable original record.",
                )
        artifact = await self._append(
            "OBSERVATION",
            decision.tool_name,
            response.payload,
            refs=(invocation.artifact_id,),
            producer=outcome.producer_id,
        )
        data_summary = response.payload if isinstance(response.payload, dict) else {}
        summary_items = data_summary.get("items")
        trace_event(
            "tool_observation",
            tool_name=decision.tool_name,
            artifact_id=str(artifact.artifact_id),
            status="PERSISTED",
            source=response.source,
            observed_at=response.observed_at.isoformat(),
            completeness=data_summary.get("completeness"),
            item_count=len(summary_items) if isinstance(summary_items, list) else None,
            result_shape="list"
            if isinstance(summary_items, list)
            else (
                "object"
                if isinstance(response.payload, dict) and "items" not in data_summary
                else "unknown"
            ),
            result_summary={
                key: data_summary.get(key)
                for key in (
                    "service_id",
                    "group_id",
                    "health",
                    "projection_offset",
                    "error_code",
                )
                if key in data_summary
            },
        )
        self._observation_refs[artifact.artifact_id] = artifact.source
        analysis_refs: list[JsonValue] = []
        if record is not None:
            analyses = analyze_broker_record(
                record,
                task_id=self.scope.task_id,
                execution_id=self.lease.execution_id,
                source_artifact_id=artifact.artifact_id,
            )
            for source, analysis in zip(
                (BROKER_SCHEMA_SOURCE, BROKER_PARSER_SOURCE), analyses, strict=True
            ):
                content = analysis.model_dump(mode="json")
                evidence = await self._append(
                    "EVIDENCE",
                    source,
                    content,
                    refs=(artifact.artifact_id,),
                    producer=outcome.producer_id,
                    artifact_id=uuid5(artifact.artifact_id, source),
                )
                self._observation_refs[evidence.artifact_id] = source
                analysis_refs.append(
                    {"artifact_ref": str(evidence.artifact_id), **content}
                )
        service = decision.arguments.get("service_id")
        if (
            expansion is not None
            and isinstance(service, str)
            and service != self._service_id
            and not self._wide_log_query(decision)
        ):
            self._approved_expansions[service] = expansion
        self._observations.append(artifact)
        if broker_refs is not None and _matching_log_rows(
            artifact.content, BROKER, BROKER_SCHEMA_REJECTION
        ):
            broker_refs.add(artifact.artifact_id)
        if metrics_key is not None:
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
        if analysis_refs:
            result["analysis_artifacts"] = analysis_refs
        try:
            index = self.cache.put(response.payload, metadata)
            if self.trace is not None:
                self.trace.emit(
                    "context_index_added",
                    cache_ref=str(index.cache_ref),
                    artifact_refs=[str(ref) for ref in index.artifact_refs],
                    source=index.source_name,
                    completeness=index.completeness,
                    original_content_digest=content_digest(response.payload),
                )
            if logs_query is not None:
                self._log_queries[index.cache_ref] = logs_query
            if metrics_key is not None and metadata.completeness == "COMPLETE":
                self._metrics_cache_refs[metrics_key] = index.cache_ref
            if health_key is not None and metadata.completeness == "COMPLETE":
                self._health_cache_refs[health_key] = index.cache_ref
            if (
                deployment_query is not None
                and deployment_query.cursor is None
                and metadata.completeness == "COMPLETE"
            ):
                self._deployment_cache_refs[deployment_query.service_id] = (
                    index.cache_ref
                )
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

    async def _artifacts(
        self,
        refs: list[UUID],
        *,
        locations: dict[UUID, list[JsonValue]] | None = None,
        ledger_ids: set[UUID] | None = None,
        valid_only: bool = False,
    ) -> list[Artifact]:
        if not refs:
            return []
        rows = await self.store.list_artifacts(
            task_id=self.scope.task_id,
            action_node_id=self.scope.action_node_id,
            artifact_ids=tuple(set(refs)),
            valid_only=valid_only,
        )
        missing = set(refs) - {row.artifact_id for row in rows}
        if missing:
            raise DecisionRejected(
                "EVIDENCE_REFERENCE_INVALID",
                "Use an available Artifact ID from this action. Replace revoked or superseded evidence.",
                output={
                    "invalid_refs": [
                        {
                            "ref": str(ref),
                            "paths": (locations or {}).get(ref, []),
                            "reason": "LEDGER_ITEM_ID_NOT_ARTIFACT"
                            if ledger_ids is not None and ref in ledger_ids
                            else "ARTIFACT_UNAVAILABLE_IN_ACTION",
                        }
                        for ref in sorted(missing)
                    ],
                    "available_observation_refs": [
                        {"ref": str(ref), "source": source}
                        for ref, source in self._observation_refs.items()
                    ],
                },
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
        if self._completion_policy == "CANARY_REPORT" and not self._canary_read(
            self._observations
        ):
            raise DecisionRejected(
                "CANARY_OBSERVATION_REQUIRED",
                "Read inspect_diagnostic_canary before writing a Finding. A Capture alone cannot confirm the current state.",
            )
        trace_event(
            "ledger_patch_proposed",
            patch=patch.model_dump(mode="json", exclude_unset=True),
            before_revision=ledger.revision,
            before_items=[
                {
                    "item_id": str(item.item_id),
                    "finding": item.finding,
                    "artifact_refs": [str(ref) for ref in item.artifact_refs],
                }
                for item in ledger.items
            ],
        )
        if ledger.revision != patch.base_revision:
            raise LedgerRevisionConflict("Ledger patch revision is stale.")
        previous = {item.item_id: item for item in ledger.items}
        items = previous.copy()
        touched: set[UUID] = set()
        refs: list[UUID] = []
        locations: dict[UUID, list[JsonValue]] = {}
        for index, operation in enumerate(patch.operations):
            if isinstance(operation, AddItem):
                provided_refs = operation.artifact_refs
                field = "artifact_refs"
            elif isinstance(operation, MarkObsolete):
                provided_refs = []
                field = "changes.artifact_refs"
            else:
                provided_refs = operation.changes.artifact_refs or []
                field = "changes.artifact_refs"
            for position, ref in enumerate(provided_refs):
                locations.setdefault(ref, []).append(
                    f"operations[{index}].{field}[{position}]"
                )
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
            if new.finding != old.finding and self._broker_checks.get(new.item_id):
                self._check_broker_findings(
                    {new.item_id: new}, {new.item_id}, provided_refs
                )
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
        await self._artifacts(refs, locations=locations, ledger_ids=set(previous))
        self._check_broker_findings(items, touched)
        missing_structured_refs = [
            {"item_id": str(item.item_id), "artifact_id": str(ref)}
            for item in items.values()
            for ref in self._observation_refs
            if str(ref) in item.finding and ref not in item.artifact_refs
        ]
        trace_event(
            "ledger_patch_validated",
            accepted=True,
            expected_revision=ledger.revision,
            submitted_fields=[
                operation.model_dump(mode="json", exclude_unset=True)
                for operation in patch.operations
            ],
            candidate_items=[
                {
                    "item_id": str(item.item_id),
                    "finding": item.finding,
                    "artifact_refs": [str(ref) for ref in item.artifact_refs],
                }
                for item in items.values()
            ],
            text_artifact_ids_without_refs=missing_structured_refs,
        )
        return LedgerUpdate(
            action_node_id=self.scope.action_node_id,
            execution_id=self.lease.execution_id,
            update_id=uuid4(),
            expected_revision=ledger.revision,
            items=list(items.values()),
            artifact_refs=list(dict.fromkeys(refs)),
        )

    def _check_broker_findings(
        self,
        items: Mapping[UUID, LedgerItem],
        item_ids: set[UUID],
        report_refs: list[UUID] | None = None,
    ) -> None:
        for item_id in item_ids & self._broker_checks.keys():
            item = items[item_id]
            evidence = self._broker_checks[item_id]
            if not evidence:
                if _unresolved_ledger_item(item):
                    continue
                raise DecisionRejected(
                    "BROKER_EVIDENCE_MISSING",
                    "Keep this Broker check open or partial until a relevant log is read.",
                    output={"item_id": str(item_id)},
                )
            if (
                item.status.strip().upper() == "OBSOLETE"
                or not evidence.issubset(item.artifact_refs)
                or report_refs is not None
                and not evidence.issubset(report_refs)
            ):
                raise DecisionRejected(
                    "BROKER_EVIDENCE_LINK_REQUIRED",
                    "Explicitly retain the Broker observation when revising this Finding, "
                    "and cite it when submitting the report.",
                    output={
                        "item_id": str(item_id),
                        "required_artifact_refs": [
                            str(ref) for ref in sorted(evidence)
                        ],
                    },
                )

    def _check_broker_handoff(self, ledger: ActionLedger, refs: list[UUID]) -> None:
        if self._broker_checks:
            items = {item.item_id: item for item in ledger.items}
            self._check_broker_findings(items, set(items), refs)

    async def _save_ledger_update(self, update: LedgerUpdate) -> ActionLedger:
        try:
            saved = await self.store.update_ledger(update=update, lease=self.lease)
        except WRITE_TRANSPORT_ERRORS as exc:
            if not _write_ack_unknown(exc):
                raise
            # Reuse the exact candidate and id; Runtime may read back an already committed update.
            saved = await self.store.update_ledger(update=update, lease=self.lease)
        trace_event(
            "ledger_patch_committed",
            update_id=str(update.update_id),
            database_commit="CONFIRMED",
            after_revision=saved.revision,
            after_items=[
                {
                    "item_id": str(item.item_id),
                    "finding": item.finding,
                    "artifact_refs": [str(ref) for ref in item.artifact_refs],
                }
                for item in saved.items
            ],
        )
        return saved

    @staticmethod
    def _conflict(ledger: ActionLedger, kind: DecisionType) -> DecisionResult:
        return failure(
            kind,
            "REJECTED",
            "LEDGER_REVISION_CONFLICT",
            "Ledger changed. Reconsider the patch against the latest revision.",
            output={"revision": ledger.revision},
        )

    def _repair_handoff(
        self,
        decision: Complete | Yield,
        ledger: ActionLedger,
        refs: list[UUID],
        *,
        capture_refs: frozenset[UUID] = frozenset(),
    ) -> dict[str, JsonValue]:
        from agent.decisions import ReviewedComplete, ReviewedYield

        reviewed = isinstance(decision, (ReviewedComplete, ReviewedYield))
        control = {}
        payload = {}
        if reviewed:
            payload = decision.model_dump(mode="json", exclude_unset=True)
            control = decision_state(payload)
            declared = {
                ref for claim in decision.key_claims for ref in claim.evidence_refs
            }
            if not declared.issubset(self._observation_refs):
                raise DecisionRejected(
                    "EVIDENCE_REFERENCE_INVALID",
                    "A key claim cites an unavailable observation.",
                )
        if decision.repair is None:
            return (
                {
                    "decision_control": control,
                    "key_claims": payload.get("key_claims", []),
                }
                if reviewed
                else {}
            )
        findings = {
            str(item.item_id): {str(ref) for ref in item.artifact_refs}
            for item in ledger.items
            if item.finding.strip() and item.status.strip().upper() != "OBSOLETE"
        }
        checked = assess_repair(
            decision.repair,
            findings=findings,
            observations={
                str(ref)
                for ref in self._observation_refs.keys()
                | (
                    capture_refs
                    if self._completion_policy != "CANARY_REPORT"
                    else frozenset()
                )
            },
            report_refs={str(ref) for ref in refs},
            action_evidence=(
                {str(ref) for ref in capture_refs}
                if self._completion_policy == "CANARY_REPORT"
                else None
            ),
        )
        if reviewed:
            if checked["readiness"] != "READY" and (
                control["repair_readiness"] == "READY"
                or control["disposition"] == "REPAIR_READY"
            ):
                raise DecisionRejected(
                    "REPAIR_NOT_READY",
                    "Final evidence links or authorization do not support the proposed repair.",
                )
            return {
                "repair_readiness": checked,
                "decision_control": control,
                "key_claims": payload.get("key_claims", []),
            }
        return {"repair_readiness": checked}

    async def _check_bound_baseline_link(
        self,
        decision: Complete,
        ledger: ActionLedger,
        persisted_ledger: ActionLedger,
        rows: Mapping[UUID, Artifact],
    ) -> None:
        handoff = decision.repair
        if self._baseline_capture is None or handoff is None:
            return
        artifact, _ = self._baseline_capture
        ref = artifact.artifact_id
        if not (
            handoff.readiness in {"READY", "HUMAN_APPROVAL_REQUIRED"}
            or handoff.claims
            or ref in handoff.evidence_refs
            or BROKER_ANALYSES.issubset(self._observation_refs.values())
        ):
            return
        [stored] = await self._artifacts([ref], valid_only=True)
        if stored != artifact:
            raise DecisionRejected(
                "HANDOFF_BASELINE_CAPTURE_INVALID",
                "The host-bound Capture no longer matches the persisted Runtime Observation.",
            )
        selected = set(handoff.finding_refs)
        claim_findings = {claim.finding_id for claim in handoff.claims}
        linked: set[UUID] = set()
        misplaced: set[UUID] = set()
        question_corrections: list[JsonValue] = []
        persisted_ids = {item.item_id for item in persisted_ledger.items}
        broker_sources = BROKER_ANALYSES | {BROKER_RECORD_TOOL}
        for item in ledger.items:
            if (
                item.status.strip().upper() == "OBSOLETE"
                or ref not in item.artifact_refs
            ):
                continue
            if (
                not item.finding.strip()
                or item.item_id in claim_findings
                or any(
                    rows[evidence].source in broker_sources
                    for evidence in item.artifact_refs
                )
            ):
                misplaced.add(item.item_id)
                continue
            if _question_key(item.question) == _question_key(BASELINE_CAPTURE_QUESTION):
                linked.add(item.item_id)
                continue
            misplaced.add(item.item_id)
            if item.item_id in persisted_ids:
                question_corrections.append(
                    {
                        "item_id": str(item.item_id),
                        "field": "question",
                        "actual_question": item.question,
                        "expected_question": BASELINE_CAPTURE_QUESTION,
                    }
                )
        missing: list[JsonValue] = []
        if not linked & selected:
            missing.append("selected_baseline_finding.artifact_refs")
        if ref not in decision.evidence_refs:
            missing.append("evidence_refs")
        if ref not in handoff.evidence_refs:
            missing.append("repair.evidence_refs")
        if missing or misplaced:
            message = (
                "Use a separate baseline Finding and cite the same Capture in the report "
                "and Handoff. Select that Finding and remove the Capture from unrelated Findings."
            )
            if question_corrections:
                message = (
                    "Baseline Finding question does not match the required wording. For each "
                    "item_id in baseline_question_corrections, use UPDATE_LEDGER with UPDATE and "
                    "copy expected_question verbatim into changes.question on that item_id. "
                    "Keep the original Capture reference. Do not ADD a replacement or duplicate Finding. "
                    "Select the corrected Finding in repair.finding_refs."
                )
            raise DecisionRejected(
                "BASELINE_CAPTURE_NOT_LINKED",
                message,
                output={
                    "baseline_capture": await self.baseline_capture_context(
                        persisted_ledger
                    ),
                    "ledger_revision": persisted_ledger.revision,
                    "missing_links": missing,
                    **(
                        {"baseline_question_corrections": question_corrections}
                        if question_corrections
                        else {}
                    ),
                    "misplaced_finding_ids": [
                        str(item) for item in sorted(misplaced & persisted_ids)
                    ],
                },
            )

    async def _check_complete_evidence(
        self, decision: Complete, ledger: ActionLedger, persisted_ledger: ActionLedger
    ) -> frozenset[UUID]:
        active = {
            item.item_id: item
            for item in ledger.items
            if item.status.strip().upper() != "OBSOLETE"
        }
        locations: dict[UUID, list[JsonValue]] = {}
        for item in active.values():
            for ref in item.artifact_refs:
                locations.setdefault(ref, []).append(
                    f"ledger[{item.item_id}].artifact_refs"
                )
        handoff = decision.repair
        if handoff is not None:
            for ref in handoff.evidence_refs:
                locations.setdefault(ref, []).append("repair.evidence_refs")
            for precondition in handoff.preconditions:
                for ref in precondition.evidence_refs:
                    locations.setdefault(ref, []).append(
                        "repair.preconditions.evidence_refs"
                    )
        rows = {
            row.artifact_id: row
            for row in await self._artifacts(
                list(locations), locations=locations, valid_only=True
            )
        }
        if handoff is None:
            return frozenset()
        selected = set(handoff.finding_refs)
        evidence = set(handoff.evidence_refs)
        report_refs = set(decision.evidence_refs)
        findings = {
            item_id: set(item.artifact_refs)
            for item_id, item in active.items()
            if item.finding.strip()
        }
        if selected - findings.keys():
            raise DecisionRejected(
                "HANDOFF_FINDING_INVALID",
                "Use current Ledger Finding IDs in repair.finding_refs.",
                output={
                    "finding_ids": [
                        str(ref) for ref in sorted(selected - findings.keys())
                    ]
                },
            )
        rollback = handoff.action_type == ROLLBACK and handoff.target == CONSUMER
        claim_ids = {claim.claim_id for claim in handoff.claims}
        bad_claims: list[JsonValue] = [
            str(claim.claim_id)
            for claim in handoff.claims
            if claim.finding_id not in active
        ]
        if len(claim_ids) != len(handoff.claims) or bad_claims:
            raise DecisionRejected(
                "HANDOFF_CLAIM_LINK_INVALID",
                "Use unique Claim IDs and bind each Claim to a current Ledger Finding.",
                output={"invalid_claim_ids": bad_claims},
            )
        if self._completion_policy == "CANARY_REPORT" and handoff.readiness == "READY":
            action = await self.store.get_action_node(
                task_id=self.scope.task_id,
                plan_version_id=self.scope.plan_version_id,
                action_node_id=self.scope.action_node_id,
            )
            try:
                candidate = OperationProposal.model_validate(
                    action.required_state["repair_candidate"]
                )
                report_rows = await self._artifacts(
                    decision.evidence_refs, valid_only=True
                )
                capture_ref = validate_canary_handoff(
                    handoff,
                    candidate,
                    ledger,
                    (*rows.values(), *report_rows),
                    decision.evidence_refs,
                    task_id=self.scope.task_id,
                    execution_id=self.lease.execution_id,
                )
            except CanaryEvidenceError as exc:
                raise DecisionRejected(
                    str(exc),
                    "Cite only the scoped Runtime Capture in repair.evidence_refs and link it to every selected "
                    "resolved Finding. Include the matching Canary tool observation in the report. "
                    "Keep any unresolved risks and declare NOT_READY if they remain.",
                ) from exc
            except (ValidationError, KeyError, TypeError) as exc:
                raise DecisionRejected(
                    "CANARY_CANDIDATE_UNAVAILABLE",
                    "A trusted Canary candidate is required.",
                ) from exc
            return frozenset({capture_ref})
        if not rollback:
            return frozenset()
        await self._check_bound_baseline_link(decision, ledger, persisted_ledger, rows)
        scoped = {
            ref
            for ref, row in rows.items()
            if row.execution_id == self.lease.execution_id
            and row.artifact_type in {"OBSERVATION", "EVIDENCE"}
        }
        shared = evidence & report_refs & scoped
        # A draft can disclose gaps. Validate any references it actually supplies.
        ready = handoff.readiness in {"READY", "HUMAN_APPROVAL_REQUIRED"}
        precondition_refs = {
            ref for check in handoff.preconditions for ref in check.evidence_refs
        }
        broken = (evidence | precondition_refs) - scoped
        unlinked_findings: list[JsonValue] = []
        if ready:
            missing = set(REQUIRED_PREDICATES) - {
                claim.predicate
                for claim in handoff.claims
                if claim.finding_id in selected
                and shared.intersection(findings[claim.finding_id])
            }
            if missing:
                raise DecisionRejected(
                    "HANDOFF_REQUIRED_CLAIMS_MISSING",
                    "Bind the required Claims to selected Findings with shared Report "
                    "and Handoff evidence, or declare the repair NOT_READY.",
                    output={"missing_predicates": [*sorted(missing)]},
                )
            linked = set().union(*(findings[ref] for ref in selected))
            broken |= (evidence - shared) | (evidence - linked) | (linked - scoped)
            broken |= precondition_refs - evidence
            unlinked_findings = [
                str(ref)
                for ref in sorted(selected)
                if not shared.intersection(findings[ref])
            ]
        if broken or unlinked_findings:
            raise DecisionRejected(
                "HANDOFF_EVIDENCE_LINK_INVALID",
                "Use the same current Execution Artifact IDs in the selected Findings, "
                "Report and Handoff for evidence required by rollback Prepare.",
                output={
                    "artifact_ids": [str(ref) for ref in sorted(broken)],
                    "finding_ids": unlinked_findings,
                },
            )
        captures = set()
        for ref in shared:
            row = rows[ref]
            if (
                row.producer_kind not in {"RUNTIME", "TOOL", "EXTERNAL_SYSTEM"}
                or not isinstance(row.content, dict)
                or "preflight_capture" not in row.content
            ):
                continue
            try:
                capture = PreflightCapture.model_validate(
                    row.content["preflight_capture"]
                )
            except ValidationError:
                continue
            if (
                capture.task_id == self.scope.task_id
                and capture.target.resource_id == handoff.target
            ):
                captures.add(ref)
        if ready and not captures:
            raise DecisionRejected(
                "HANDOFF_BASELINE_CAPTURE_REQUIRED",
                "Cite the persisted baseline Capture in the Report, repair.evidence_refs "
                "and a selected Ledger Finding about rollback preconditions.",
            )
        return frozenset(captures)

    async def _retain_canary_risks(self, decision: Complete | Yield) -> list[str]:
        if self._completion_policy != "CANARY_REPORT":
            return []
        current = decision.repair.unresolved_risks if decision.repair else []
        if current:
            risks: list[JsonValue] = [*sorted(set(current))]
            await self._append(
                "DECISION",
                "canary-risk-declaration",
                {"unresolved_risks": risks},
                artifact_id=uuid5(
                    self.lease.execution_id,
                    json.dumps(["canary-risk-declaration", risks]),
                ),
            )
        history = await self.store.list_artifacts(
            task_id=self.scope.task_id,
            action_node_id=self.scope.action_node_id,
            execution_id=self.scope.execution_id,
        )
        open_risks = declared_canary_risks(
            history, self._agent_producer, self.lease.execution_id
        )
        if open_risks and decision.repair is not None:
            decision.repair = decision.repair.model_copy(
                update={"unresolved_risks": open_risks}
            )
        return open_risks

    async def _complete(self, decision: Complete) -> DecisionResult:
        # Confirm ownership against the database before evaluating evidence; final writes recheck fencing.
        if not await self.renew_lease():
            raise ActionWriterConflict("Execution is stopping.")
        await self.check_baseline_capture_binding()
        risks = await self._retain_canary_risks(decision)
        evidence = await self._artifacts(decision.evidence_refs, valid_only=True)
        if self._completion_policy == "CORRELATION" and not verify_consumer_regression(
            evidence, self._service_id, self._tool_stores.keys()
        ):
            raise DecisionRejected(
                "DIAGNOSIS_EVIDENCE_INSUFFICIENT",
                "COMPLETE needs matching deployment and parser-error observations for the "
                "initial service. Use YIELD with your evidence and remaining questions if "
                "you cannot establish the required match.",
            )
        if (
            self._completion_policy == "EVIDENCE_REPORT"
            and not self._report_evidence_ready(evidence)
        ):
            raise DecisionRejected(
                "REPORT_NOT_READY",
                "Cite two distinct tool observations, including evidence about the starting service. "
                "Use YIELD only if progress requires waiting for something outside this run.",
                output={
                    "initial_service_id": self._service_id,
                    "required_distinct_sources": 2,
                },
            )
        if self._completion_policy == "CANARY_REPORT" and not self._canary_read(
            evidence
        ):
            raise DecisionRejected(
                "CANARY_OBSERVATION_REQUIRED",
                "Read inspect_diagnostic_canary and cite its persisted observation in the report.",
            )
        persisted_ledger = ledger = await self.read_ledger()
        try:
            update = None
            if decision.ledger_patch is not None:
                update = await self._prepare_ledger_update(
                    decision.ledger_patch, ledger
                )
                ledger = ledger.model_copy(
                    update={"revision": ledger.revision + 1, "items": update.items}
                )
            self._check_broker_handoff(ledger, decision.evidence_refs)
            captures = await self._check_complete_evidence(
                decision, ledger, persisted_ledger
            )
            content = self._diagnosis_content(decision, ledger)
            if isinstance(content, DecisionResult):
                return content
            repair = self._repair_handoff(
                decision, ledger, decision.evidence_refs, capture_refs=captures
            )
            content.update(repair)
            if risks:
                content["unresolved_safety_risks"] = list(risks)
            if self._completion_policy == "EVIDENCE_REPORT":
                if not content["unresolved_items"]:
                    raise DecisionRejected(
                        "REPORT_LIMITATIONS_REQUIRED",
                        "State an unresolved check or evidence limitation.",
                    )
                content["evidence_assessment"] = "LIMITED_DIAGNOSIS"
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
        trace_event(
            "final_diagnosis",
            decision="COMPLETE",
            report_artifact_refs=[str(ref) for ref in decision.evidence_refs],
            claims=[
                {
                    "text": decision.conclusion,
                    "artifact_refs": [str(ref) for ref in decision.evidence_refs],
                }
            ],
            ledger_revision=ledger.revision,
            ledger_items=[item.model_dump(mode="json") for item in ledger.items],
            unresolved_items=content["unresolved_items"],
            diagnosis_level=content.get("evidence_assessment"),
            acceptance="CONFIRMED",
            artifact_id=str(conclusion.artifact_id),
            **repair,
        )
        return success(
            decision.type,
            completion.status_summary,
            {
                "artifact_ref": str(conclusion.artifact_id),
                "unresolved_items": content["unresolved_items"],
            },
        )

    def _report_evidence_ready(self, evidence: list[Artifact]) -> bool:
        sources: set[str] = set()
        initial_service_observed = False
        for artifact in evidence:
            data = artifact.content
            if (
                artifact.artifact_type != "OBSERVATION"
                or artifact.producer_kind != "TOOL"
                or artifact.producer_id not in self._tool_stores
                or not isinstance(data, dict)
                or "error_code" in data
            ):
                continue
            rows = data.get("items")
            if not (
                isinstance(data.get("health"), str) or isinstance(rows, list) and rows
            ):
                continue
            sources.add(artifact.source)
            initial_service_observed |= data.get("service_id") == self._service_id or (
                isinstance(rows, list)
                and any(
                    isinstance(row, dict) and row.get("service_id") == self._service_id
                    for row in rows
                )
            )
        return (
            initial_service_observed
            and len(sources) >= 2
            and bool(
                sources.intersection(
                    {
                        "query_service_logs",
                        "get_deployment_history",
                        "get_service_dependencies",
                    }
                )
            )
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
        if self._completion_policy == "EVIDENCE_REPORT":
            if self._report_evidence_ready(self._observations):
                raise DecisionRejected(
                    "REPORT_READY_USE_COMPLETE",
                    "Deliver a limited report with COMPLETE. Unknown root cause can remain in unresolved_items.",
                )
            if decision.wait_for is None:
                raise DecisionRejected(
                    "PAUSE_REQUIRES_BLOCKER",
                    "Specify what must arrive before investigation can resume and explain it in reason.",
                    output={
                        "field": "wait_for",
                        "allowed": [
                            "EXTERNAL_EVIDENCE",
                            "APPROVAL",
                            "DEPENDENCY_RECOVERY",
                        ],
                    },
                )
        ledger = await self.read_ledger()
        refs = decision.evidence_refs or list(self._observation_refs)
        await self._artifacts(refs)
        try:
            update = None
            if decision.ledger_patch is not None:
                update = await self._prepare_ledger_update(
                    decision.ledger_patch, ledger
                )
                ledger = ledger.model_copy(update={"items": update.items})
            self._check_broker_handoff(ledger, refs)
            if update is not None:
                ledger = await self._save_ledger_update(update)
        except LedgerRevisionConflict:
            return self._conflict(await self.read_ledger(), decision.type)
        risks = await self._retain_canary_risks(decision)
        repair = self._repair_handoff(decision, ledger, refs)
        artifact = await self._append(
            "DECISION",
            "agent",
            {
                **repair,
                **({"unresolved_safety_risks": [*risks]} if risks else {}),
                "reason": decision.reason,
                **({"wait_for": decision.wait_for} if decision.wait_for else {}),
                "ledger_revision": ledger.revision,
                "unresolved_items": list(
                    dict.fromkeys(
                        [
                            *decision.unresolved_items,
                            *(
                                item.question
                                for item in ledger.items
                                if _unresolved_ledger_item(item)
                            ),
                        ]
                    )
                ),
            },
            refs=tuple(dict.fromkeys(refs)),
        )
        await self._finish(
            Completion(
                execution_status="UNKNOWN",
                end_reason="YIELDED",
                output_refs=[str(artifact.artifact_id)],
                status_summary="Agent yielded execution.",
            )
        )
        trace_event(
            "final_diagnosis",
            decision="YIELD",
            report_artifact_refs=[str(ref) for ref in refs],
            claims=[
                {"text": decision.reason, "artifact_refs": [str(ref) for ref in refs]}
            ],
            ledger_revision=ledger.revision,
            ledger_items=[item.model_dump(mode="json") for item in ledger.items],
            unresolved_items=decision.unresolved_items,
            diagnosis_level="UNCONFIRMED",
            acceptance="CONFIRMED",
            artifact_id=str(artifact.artifact_id),
            **repair,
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

    async def stop_safely(
        self,
        reason: str,
        *,
        pending_ledger_repair: JsonValue = None,
        review: JsonValue = None,
    ) -> None:
        if not self.finalized:
            [execution] = await self._read_execution()
            if execution.execution_status != "RUNNING":
                self.finalized = True
                return
            # Use Runtime's database clock and fencing check; a stale lease cannot close an execution.
            self.lease = await self.store.renew_lease(lease=self.lease)
            output_refs: list[str] = []
            if (
                review is not None
                or reason.endswith("BUDGET_EXHAUSTED")
                and (self._observation_refs or pending_ledger_repair is not None)
            ):
                ledger = await self.read_ledger()
                handoff = await self._append(
                    "DECISION",
                    "agent",
                    {
                        "reason": reason,
                        "status": "INCOMPLETE_INVESTIGATION",
                        "ledger_revision": ledger.revision,
                        "unresolved_items": [
                            item.question
                            for item in ledger.items
                            if _unresolved_ledger_item(item)
                        ],
                        "evidence": [
                            {"artifact_ref": str(ref), "source": source}
                            for ref, source in self._observation_refs.items()
                        ],
                        "log_coverage": self._log_coverage(),
                        "uncommitted_ledger_repair": pending_ledger_repair,
                        **({"review": review} if review is not None else {}),
                    },
                    refs=tuple(self._observation_refs),
                )
                output_refs.append(str(handoff.artifact_id))
            await self._finish(
                Completion(
                    execution_status="UNKNOWN",
                    end_reason="COMPLETED",
                    output_refs=output_refs,
                    status_summary=reason,
                )
            )
