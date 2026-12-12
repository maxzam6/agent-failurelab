"""One real LangGraph decision loop for an already acquired Execution."""

import asyncio
import json
import math
import os
from collections.abc import Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, TypeVar

from langgraph.graph import END, START, StateGraph
from pydantic import JsonValue, ValidationError

from agent.budget import CLOSING_TURNS
from agent.context_models import MAX_REQUEST_GENERATIONS
from agent.decisions import (
    Complete,
    DecisionEnvelope,
    DecisionResult,
    ReviewedEnvelope,
    UpdateLedger,
    Yield,
)
from agent.nodes.investigate import (
    MODEL_OUTPUT_TRUNCATED,
    ModelDecision,
    TruncatedModelOutput,
    investigate,
)
from agent.nodes.router import route_next
from agent.orchestrator import DecisionOrchestrator, failure
from agent.state import AgentState
from agent.trace import artifact_ids, commit_sha, trace_scope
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
        self.reviewer = None
        self.bootstrap_data: dict[str, object] = {}
        self.raw: object = None
        self.validated: DecisionEnvelope | ReviewedEnvelope | None = None
        self.feedback: dict[str, object] | None = None
        self.invalid = 0
        self.last: DecisionResult | None = None
        self.stop: str | None = None
        self.closing = False
        self.closing_turns = 0
        self.close_with_yield = False
        self.pending_ledger_repair: JsonValue = None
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
        await self.agent.check_baseline_capture_binding(action.required_state)
        if os.getenv("REVIEWER_ENABLED") == "1":
            from agent.active_review import ActiveReview

            self.reviewer = ActiveReview()
            await self.reviewer.load_execution(self.agent)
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
        self.closing = self.closing or budget.closing()
        if self.closing_turns >= CLOSING_TURNS:
            self.stop = "CLOSING_BUDGET_EXHAUSTED"
            return {}
        ledger = await self._tracked(self.agent.read_ledger())
        baseline_capture = await self._tracked(
            self.agent.baseline_capture_context(ledger)
        )
        if self.agent.stopping:
            return {}
        if self.closing:
            self.closing_turns += 1
        budget.llm_turns += 1
        if self.agent.trace is not None:
            self.agent.trace.turn = budget.llm_turns
            self.agent.trace.selected_proposal_id = None
        progress = self.agent.investigation_progress(ledger)
        context = {
            **self.bootstrap_data,
            "now": datetime.now(UTC).isoformat(),
            "ledger": ledger.model_dump(mode="json", include={"revision", "items"}),
            "context_index": [
                entry.model_dump(mode="json") for entry in self.agent.cache.get_index()
            ],
            "budget": budget.remaining(),
            "investigation_progress": progress,
            "baseline_capture": baseline_capture,
            "selected_skill": self.agent.selected_skill.model_dump(mode="json")
            if self.agent.selected_skill
            else None,
            "last_result": self.last.model_dump(mode="json") if self.last else None,
            "schema_feedback": self.feedback,
            "pending_ledger_repair": self.pending_ledger_repair,
            "evidence_rules": "Use log_coverage before requesting logs again. "
            "If a preview is truncated and the missing detail matters, "
            "request the stored result by cache_ref or ARTIFACTS by artifact ID. "
            "Use service_health and deployments_seen for observations already gathered. "
            "Leave optional page limit unset unless needed. For a new service, "
            "set expansion.item_id from investigation_progress.scope.expansion_item_ids. "
            "Before read_broker_record: read Consumer logs, then UPDATE_LEDGER with an OPEN "
            "item whose artifact_refs contain the current log Observation ID. Use that item's "
            "eligible UUID from investigation_progress.scope.expansion_item_ids. In arguments set "
            "service_id=broker-simulator, topic=order-events, and the observed partition and offset. "
            "Put expansion beside arguments with item_id, trigger CHANGES_RECOMMENDATION or "
            "CONTRADICTORY_EVIDENCE, and a reason explaining how this record could change recovery. "
            "Use order-event-consumer for Consumer reads. Logs do not replace the original record. "
            "Describe a single snapshot with values and source timestamps, without "
            "claiming a trend or stall duration. Keep leading causes conditional and "
            "do not rule out untested explanations. "
            "Fix a pending evidence-reference error before repeating a read. "
            "If a deployment is a candidate cause, check both sides of the change. "
            "Use deployments_seen.comparison_window as the log arguments, without a deployment filter. "
            "Report readiness is a minimum; prioritize evidence that changes the next safe action. "
            "A supported limited report can COMPLETE with unresolved cause. "
            "YIELD requires waiting for evidence, access, or dependency recovery.",
            "closing": {
                "allowed": ["YIELD"]
                if self.close_with_yield
                else ["COMPLETE", "YIELD"],
                "preferred": "YIELD"
                if self.close_with_yield or not progress["report_ready"]
                else "COMPLETE",
                "instruction": "Use COMPLETE with evidence and open checks when report_ready. "
                "Use YIELD only for a real external dependency; include wait_for and reason. "
                "Include any corrected ledger_patch in the same decision.",
            }
            if self.closing
            else None,
        }
        if self.agent.trace is not None:
            from agent.model_context import model_context

            projected = model_context(context)
            index = context["context_index"]
            available = sorted(self.agent.trace.available_artifact_ids)
            visible = artifact_ids(projected)
            self.agent.trace.emit(
                "context_availability",
                ledger_revision=ledger.revision,
                available_artifact_ids=available,
                context_index_candidates=index,
                visible_artifact_ids=visible,
                omitted_artifacts=[
                    {"artifact_id": ref, "reason": "NOT_IN_MODEL_CONTEXT_PROJECTION"}
                    for ref in available
                    if ref not in visible
                ],
                model_context_projection=projected,
            )
        if self.reviewer is not None:
            self.reviewer.prepare_context(context)
        self.raw = await investigate(self.model, context)
        return {"observed_ledger_revision": ledger.revision}

    def validate(self, state: AgentState) -> dict[str, object]:
        try:
            if not isinstance(self.raw, dict):
                raise TypeError("Expected one decision object.")
            self.validated = (
                ReviewedEnvelope if self.reviewer else DecisionEnvelope
            ).model_validate_json(json.dumps(self.raw, allow_nan=False))
        except (ValidationError, ValueError, TypeError, RecursionError) as exc:
            self.validated = None
            self.invalid += 1
            raw = self.raw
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
                "code": MODEL_OUTPUT_TRUNCATED
                if isinstance(raw, TruncatedModelOutput)
                else "REQUEST_INVALID",
                "stage": "decision_validation",
                "write_state": "NOT_ATTEMPTED",
                "next_action": "CORRECT",
                "rules": rules,
                "remaining_corrections": MAX_REQUEST_GENERATIONS - self.invalid,
            }
            if isinstance(raw, TruncatedModelOutput):
                self.feedback["finish_reason"] = raw.finish_reason
                raw = None  # A partial proposal is unavailable to review or dispatch.
            if self.reviewer and self.reviewer.invalid_revision(
                self.agent, raw, "INVALID_PRIMARY_REVISION", validation=rules
            ):
                self.stop = "REVIEW_ESCALATED"
            elif self.invalid >= MAX_REQUEST_GENERATIONS:
                self.stop = "SCHEMA_BUDGET_EXHAUSTED"
            if self.agent.trace is not None:
                self.agent.trace.emit(
                    "decision_validation", accepted=False, feedback=self.feedback
                )
        else:
            self.invalid = 0
            self.feedback = None
            if self.agent.trace is not None:
                self.agent.trace.emit(
                    "decision_validation",
                    accepted=True,
                    decision=self.validated.decision.model_dump(
                        mode="json", exclude_unset=True
                    ),
                )
        finally:
            self.raw = None
        return {}

    async def dispatch(self, state: AgentState) -> dict[str, object]:
        if self.validated is None or self.agent.stopping:
            return {}
        decision = self.validated.decision
        self.validated = None
        if self.closing and not (
            isinstance(decision, Yield)
            or isinstance(decision, Complete)
            and not self.close_with_yield
        ):
            if self.reviewer and self.reviewer.invalid_revision(
                self.agent,
                decision.model_dump(mode="json"),
                "REVISION_OUTSIDE_CLOSING_SCOPE",
            ):
                self.stop = "REVIEW_ESCALATED"
                return {}
            self.last = failure(
                decision.type,
                "REJECTED",
                "CLOSING_REQUIRED",
                "Submit YIELD using accumulated evidence."
                if self.close_with_yield
                else "Only closure is available. Submit COMPLETE or YIELD using accumulated evidence.",
            )
            if self.agent.trace is not None:
                self.agent.trace.emit(
                    "decision_result",
                    decision_type=decision.type,
                    status=self.last.status,
                    error=self.last.error.model_dump(mode="json")
                    if self.last.error
                    else None,
                )
            return {}
        if self.reviewer is not None:
            outcome, advice = await self._tracked(
                self.reviewer.before_dispatch(self.agent, decision)
            )
            if outcome == "ESCALATE":
                self.stop = "REVIEW_ESCALATED"
                return {}
            if outcome == "REVISE":
                self.feedback = {"code": "REVIEW_REVISION", "review": advice}
                return {}
            # The review can register constraints for this same proposal.
            feedback = (
                advice
                if outcome == "BLOCKED"
                else await self._tracked(
                    self.reviewer.constraint_feedback(self.agent, decision)
                )
            )
            if feedback is not None:
                self.feedback = feedback
                self.last = failure(
                    decision.type,
                    "REJECTED",
                    "REVIEW_CONSTRAINT",
                    "Correct the cited constraints or submit a limited handoff.",
                )
                return {}
        self.last = await self._tracked(self.agent.dispatch(decision))
        if self.reviewer is not None:
            self.reviewer.after_dispatch(self.agent, decision, self.last)
        if self.agent.trace is not None:
            self.agent.trace.emit(
                "decision_result",
                decision_type=decision.type,
                status=self.last.status,
                error=self.last.error.model_dump(mode="json")
                if self.last.error
                else None,
                output=self.last.output,
            )
        if (
            self.closing
            and self.last.error
            and self.last.error.code == "DIAGNOSIS_EVIDENCE_INSUFFICIENT"
        ):
            self.close_with_yield = True
        patch = (
            decision
            if isinstance(decision, UpdateLedger)
            else decision.ledger_patch
            if isinstance(decision, (Complete, Yield))
            else None
        )
        if patch is not None:
            if self.agent.trace is not None:
                self.agent.trace.emit(
                    "ledger_patch_result",
                    patch=patch.model_dump(mode="json", exclude_unset=True),
                    status=self.last.status,
                    rejection_reason=self.last.error.code if self.last.error else None,
                    write_state=self.last.error.write_state
                    if self.last.error
                    else "CONFIRMED",
                )
            if self.last.status == "SUCCEEDED":
                self.pending_ledger_repair = None
            elif self.last.error and self.last.error.code in {
                "EVIDENCE_REFERENCE_INVALID",
                "LEDGER_REVISION_CONFLICT",
                "LEDGER_ITEM_INVALID",
                "LEDGER_EVIDENCE_REQUIRED",
            }:
                self.pending_ledger_repair = {
                    "patch": patch.model_dump(
                        mode="json", exclude_unset=True, exclude={"type"}
                    ),
                    "error": self.last.error.code,
                    "details": self.last.output,
                    "instruction": "This patch was not committed. Correct the specified fields "
                    "and submit it again. Keep the new evidence and the rest of the patch.",
                }
        if self.last.status == "FATAL_ERROR":
            self.stop = self.last.error.code if self.last.error else "FATAL_ERROR"
        elif self.agent.finalized:
            self.stop = self.last.decision_type
        elif self.last.error and self.last.error.code in {
            "TOOL_BUDGET_EXHAUSTED",
            "CONTEXT_BUDGET_EXHAUSTED",
        }:
            self.closing = True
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
        "wait_for",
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
    trace = orchestrator.trace
    if trace is not None:
        trace.emit(
            "execution_started",
            commit_sha=commit_sha(),
            model=os.getenv("OPENAI_MODEL"),
            scenario_label=trace.scenario_label,
            budget=orchestrator.budget.limits.__dict__,
            task_id=str(orchestrator.scope.task_id),
            action_node_id=str(orchestrator.scope.action_node_id),
        )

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

    with trace_scope(trace):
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
            "REVIEW_ESCALATED",
            "LLM_BUDGET_EXHAUSTED",
            "SCHEMA_BUDGET_EXHAUSTED",
            "TIME_BUDGET_EXHAUSTED",
            "TOOL_BUDGET_EXHAUSTED",
            "CONTEXT_BUDGET_EXHAUSTED",
            "CLOSING_BUDGET_EXHAUSTED",
            "AGENT_EXECUTION_FAILED",
            "DECISION_EXECUTION_FAILED",
            "ARTIFACT_INTEGRITY_CONFLICT",
        }:
            try:
                async with asyncio.timeout(5):
                    await orchestrator.stop_safely(
                        loop.stop,
                        pending_ledger_repair=loop.pending_ledger_repair,
                        **(
                            {"review": loop.reviewer.handoff}
                            if loop.reviewer and loop.reviewer.handoff
                            else {}
                        ),
                    )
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
        if trace is not None:
            trace.finish(
                status=loop.stop
                or ("COMPLETED" if orchestrator.finalized else "UNCONFIRMED"),
                model=os.getenv("OPENAI_MODEL"),
                budget=orchestrator.budget.limits.__dict__,
                tool_dispatches=orchestrator.budget.tool_calls,
            )
