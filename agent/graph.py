"""One real LangGraph decision loop for an already acquired Execution."""

import asyncio
import json
import math
from collections.abc import Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, TypeVar

from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError

from agent.context_models import MAX_REQUEST_GENERATIONS
from agent.decisions import DecisionEnvelope, DecisionResult
from agent.nodes.investigate import ModelDecision, investigate
from agent.nodes.router import route_next
from agent.orchestrator import DecisionOrchestrator
from agent.state import AgentState
from runtime.result_store import ActionWriterConflict, WorkerCleanupTimeout

T = TypeVar("T")


@dataclass(frozen=True)
class RunOutcome:
    code: str
    result: DecisionResult | None = None


async def _drain(task: asyncio.Task[T]) -> bool:
    task.cancel()
    result = (await asyncio.shield(asyncio.gather(task, return_exceptions=True)))[0]
    return not (
        isinstance(result, WorkerCleanupTimeout)
        or isinstance(result, DecisionResult)
        and result.error is not None
        and result.error.code == "WORKER_STATE_UNCONFIRMED"
    )


async def _join_cleanup(cleanup: asyncio.Task[None]) -> None:
    # Keep waiting if the caller is cancelled again during cleanup.
    cancelled: asyncio.CancelledError | None = None
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError as exc:
            cancelled = exc
    cleanup.result()
    if cancelled is not None:
        raise cancelled


class _Loop:
    """Ephemeral graph scratch. Only IDs and indices are returned as state updates."""

    def __init__(
        self, orchestrator: DecisionOrchestrator, model: ModelDecision
    ) -> None:
        self.agent = orchestrator
        self.model = model
        self.bootstrap_data: dict[str, object] = {}
        self.raw: object = None
        self.validated: DecisionEnvelope | None = None
        self.feedback: dict[str, object] | None = None
        self.invalid = 0
        self.last: DecisionResult | None = None
        self.stop: str | None = None
        self.active_work: asyncio.Task[object] | None = None

    async def _tracked(self, call: Coroutine[Any, Any, T]) -> T:
        # Keep a handle outside LangGraph so cancellation can join database cleanup.
        task = asyncio.create_task(call)
        self.active_work = task
        result = await asyncio.shield(task)
        self.active_work = None
        return result

    async def bootstrap(self, state: AgentState) -> dict[str, object]:
        return await self._tracked(self._load_bootstrap())

    async def _load_bootstrap(self) -> dict[str, object]:
        scope = self.agent.scope
        store = self.agent.store
        action = await store.get_action_node(
            task_id=scope.task_id,
            plan_version_id=scope.plan_version_id,
            action_node_id=scope.action_node_id,
        )
        executions = await store.list_result_blocks(
            task_id=scope.task_id,
            plan_version_id=scope.plan_version_id,
            action_node_id=scope.action_node_id,
            execution_id=scope.execution_id,
        )
        if len(executions) != 1 or executions[0].execution_status != "RUNNING":
            raise RuntimeError("Expected one running execution.")
        self.bootstrap_data = {
            "task_goal": await store.get_task_objective(task_id=scope.task_id),
            "action": action.model_dump(
                mode="json",
                include={
                    "action_type",
                    "goal",
                    "description",
                    "required_state",
                    "preconditions",
                    "declared_effects",
                    "current_status_snapshot",
                },
            ),
            "execution": {
                "id": str(scope.execution_id),
                "status": executions[0].execution_status,
            },
            "skills": self.agent.skills.catalog(),
            "tools": self.agent.gateway.catalog(),
            "constraints": [
                "READ_ONLY",
                "No rollback or recovery verification in this execution.",
            ],
        }
        return self.agent.state_update()

    async def decide(self, state: AgentState) -> dict[str, object]:
        budget = self.agent.budget
        if budget.llm_turns >= budget.limits.llm_turns:
            self.stop = "LLM_BUDGET_EXHAUSTED"
            return {}
        ledger = await self._tracked(self.agent.read_ledger())
        if self.agent.stopping:
            return {}
        budget.llm_turns += 1
        self.raw = await investigate(
            self.model,
            {
                **self.bootstrap_data,
                "now": datetime.now(UTC).isoformat(),
                "ledger": ledger.model_dump(mode="json", include={"revision", "items"}),
                "context_index": [
                    entry.model_dump(mode="json")
                    for entry in self.agent.cache.get_index()
                ],
                "budget": budget.remaining(),
                "investigation_progress": self.agent.investigation_progress(ledger),
                "selected_skill": self.agent.selected_skill.model_dump(mode="json")
                if self.agent.selected_skill
                else None,
                "last_result": self.last.model_dump(mode="json") if self.last else None,
                "schema_feedback": self.feedback,
            },
        )
        return {"observed_ledger_revision": ledger.revision}

    def validate(self, state: AgentState) -> dict[str, object]:
        try:
            if not isinstance(self.raw, dict):
                raise TypeError("Expected one decision object.")
            self.validated = DecisionEnvelope.model_validate_json(
                json.dumps(self.raw, allow_nan=False)
            )
        except (ValidationError, ValueError, TypeError, RecursionError) as exc:
            self.validated = None
            self.invalid += 1
            rules = []
            if isinstance(exc, ValidationError):
                rules = [
                    {
                        "rule": error["type"],
                        "field": str(error["loc"][-1])
                        if error["loc"] and error["loc"][-1] in _PROPOSAL_FIELDS
                        else "decision",
                    }
                    for error in exc.errors(
                        include_input=False, include_context=False, include_url=False
                    )[:8]
                ]
            self.feedback = {
                "code": "REQUEST_INVALID",
                "rules": rules,
                "remaining_corrections": MAX_REQUEST_GENERATIONS - self.invalid,
            }
            if self.invalid >= MAX_REQUEST_GENERATIONS:
                self.stop = "SCHEMA_BUDGET_EXHAUSTED"
        else:
            self.invalid = 0
            self.feedback = None
        finally:
            self.raw = None
        return {}

    async def dispatch(self, state: AgentState) -> dict[str, object]:
        if self.validated is None or self.agent.stopping:
            return {}
        self.last = await self._tracked(self.agent.dispatch(self.validated.decision))
        self.validated = None
        if self.last.status == "FATAL_ERROR":
            self.stop = self.last.error.code if self.last.error else "FATAL_ERROR"
        elif self.agent.finalized:
            self.stop = self.last.decision_type
        elif self.last.error and self.last.error.code in {
            "TOOL_BUDGET_EXHAUSTED",
            "CONTEXT_BUDGET_EXHAUSTED",
        }:
            self.stop = self.last.error.code
        return self.agent.state_update()

    async def stop_work(self) -> bool:
        self.agent.stopping = True
        if self.active_work is None:
            return True
        return await _drain(self.active_work)

    def after_decide(self, state: AgentState) -> str:
        return "end" if self.stop else "validate"

    def after_validate(self, state: AgentState) -> str:
        if self.stop:
            return "end"
        return "dispatch" if self.validated is not None else "decide"

    def after_dispatch(self, state: AgentState) -> str:
        return route_next(stopped=self.stop is not None)


_PROPOSAL_FIELDS = frozenset(
    {
        "type",
        "decision",
        "cache_refs",
        "runtime_needs",
        "need_type",
        "purpose",
        "freshness_requirement",
        "artifact_refs",
        "min_ledger_revision",
        "skill_name",
        "tool_name",
        "arguments",
        "expansion",
        "trigger",
        "refresh_reason",
        "base_revision",
        "ledger_patch",
        "operations",
        "item_id",
        "changes",
        "question",
        "status",
        "finding",
        "priority",
        "conclusion",
        "evidence_refs",
        "unresolved_items",
        "unresolved_item_ids",
        "reason",
    }
)


def build_graph(loop: _Loop) -> StateGraph[AgentState]:
    graph = StateGraph(AgentState)
    graph.add_node("bootstrap", loop.bootstrap)
    graph.add_node("decide", loop.decide)
    graph.add_node("validate", loop.validate)
    graph.add_node("dispatch", loop.dispatch)
    graph.add_edge(START, "bootstrap")
    graph.add_edge("bootstrap", "decide")
    graph.add_conditional_edges(
        "decide", loop.after_decide, {"validate": "validate", "end": END}
    )
    graph.add_conditional_edges(
        "validate",
        loop.after_validate,
        {"dispatch": "dispatch", "decide": "decide", "end": END},
    )
    graph.add_conditional_edges(
        "dispatch", loop.after_dispatch, {"decide": "decide", "end": END}
    )
    return graph


async def run_agent(
    orchestrator: DecisionOrchestrator,
    model: ModelDecision,
    *,
    renewal_interval_seconds: float,
) -> RunOutcome:
    if not math.isfinite(renewal_interval_seconds) or renewal_interval_seconds <= 0:
        raise ValueError("Renewal interval must be positive.")
    loop = _Loop(orchestrator, model)

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(renewal_interval_seconds)
            await orchestrator.renew_lease()

    async def execute() -> None:
        deadline = asyncio.timeout(orchestrator.budget.remaining_seconds())
        try:
            async with deadline:
                graph = build_graph(loop).compile()
                await graph.ainvoke(
                    orchestrator.initial_state(),
                    config={
                        "recursion_limit": 4 * orchestrator.budget.limits.llm_turns + 5
                    },
                )
        except TimeoutError:
            if not deadline.expired():
                raise
            loop.stop = "TIME_BUDGET_EXHAUSTED"

    running = asyncio.create_task(execute())
    renewing = asyncio.create_task(heartbeat())

    async def cleanup() -> None:
        await asyncio.gather(loop.stop_work(), _drain(running), _drain(renewing))
        orchestrator.cache.clear()

    try:
        await asyncio.wait({running, renewing}, return_when=asyncio.FIRST_COMPLETED)
        ownership_lost = renewing.done() and not orchestrator.finalized
        work_clean = await loop.stop_work()
        if ownership_lost:
            clean = await _drain(running)
            renewal_clean = await _drain(renewing)
            return RunOutcome(
                "LEASE_LOST"
                if work_clean and clean and renewal_clean
                else "WORKER_STATE_UNCONFIRMED"
            )
        if (
            not await _drain(renewing) or not work_clean
        ) and not orchestrator.finalized:
            return RunOutcome("WORKER_STATE_UNCONFIRMED")
        try:
            running.result()
        except WorkerCleanupTimeout:
            return RunOutcome("WORKER_STATE_UNCONFIRMED")
        except ActionWriterConflict:
            return RunOutcome("LEASE_LOST")
        except Exception:  # noqa: BLE001 - redact errors at the execution boundary
            loop.stop = "AGENT_EXECUTION_FAILED"
        if loop.stop in {
            "LLM_BUDGET_EXHAUSTED",
            "SCHEMA_BUDGET_EXHAUSTED",
            "TIME_BUDGET_EXHAUSTED",
            "TOOL_BUDGET_EXHAUSTED",
            "CONTEXT_BUDGET_EXHAUSTED",
            "AGENT_EXECUTION_FAILED",
            "DECISION_EXECUTION_FAILED",
            "ARTIFACT_INTEGRITY_CONFLICT",
        }:
            try:
                async with asyncio.timeout(5):
                    await orchestrator.stop_safely(loop.stop)
            except ActionWriterConflict:
                return RunOutcome("LEASE_LOST", loop.last)
            except WorkerCleanupTimeout:
                return RunOutcome("WORKER_STATE_UNCONFIRMED", loop.last)
            except Exception:  # noqa: BLE001 - redact errors at the execution boundary
                return RunOutcome("SAFE_STOP_UNCONFIRMED")
        return RunOutcome(loop.stop or "AGENT_EXECUTION_FAILED", loop.last)
    finally:
        orchestrator.stopping = True
        await _join_cleanup(asyncio.create_task(cleanup()))
