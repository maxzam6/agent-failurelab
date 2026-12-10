"""Active operational review hooks. The primary graph owns dispatch and safe stop."""

from uuid import UUID

from agent.decisions import Complete, Yield
from agent.review_context import build as review_context
from agent.review_context import decision_state
from agent.reviewer import Reviewer
from agent.trace import content_digest


class ActiveReview(Reviewer):
    async def load_execution(self, agent):
        store, scope = agent.store, agent.scope
        records = await store.list_artifacts(
            task_id=scope.task_id,
            action_node_id=scope.action_node_id,
            execution_id=scope.execution_id,
        )
        for item in sorted(records, key=lambda a: a.created_at):
            if item.source == "review_control" and isinstance(item.content, dict):
                self.restore(item.content)

    def prepare_context(self, context):
        self.review_input = dict(context)
        if self.constraints.rows:
            context["reviewer_feedback"] = {"constraints": self.constraints.rows}

    def invalid_revision(self, agent, proposal, reason, **details):
        if self.pending is None:
            return False
        self.handoff = {"reason": reason, **details}
        if agent.trace:
            agent.trace.emit(
                "primary_revision", before=self.pending, after=proposal, accepted=False
            )
            agent.trace.emit("review_completed", outcome="REVIEW_ESCALATED")
        return True

    async def constraint_feedback(self, agent, decision) -> dict[str, object] | None:
        proposal = decision.model_dump(mode="json", exclude_unset=True)
        observed = {
            str(ref) for entry in agent.cache.get_index() for ref in entry.artifact_refs
        }
        self.observed = observed
        previous_status = [c["status"] for c in self.constraints.rows]
        blocked = self.constraints.check(proposal, observed, commit=False)
        if previous_status != [c["status"] for c in self.constraints.rows]:
            await agent.save_review_state(self.snapshot())
        control = decision_state(proposal)
        if blocked or not control["proposal_valid"]:
            feedback = {
                "code": "REVIEW_CONSTRAINT",
                "blocked": blocked,
                "decision_state": control,
                "constraints": self.constraints.rows,
            }
            if agent.trace:
                agent.trace.emit(
                    "review_constraint_blocked",
                    feedback=feedback,
                    proposal=proposal,
                )
            return feedback
        return None

    async def before_dispatch(self, agent, decision):
        feedback = await self.constraint_feedback(agent, decision)
        if feedback is not None:
            return "BLOCKED", feedback
        proposal = decision.model_dump(mode="json", exclude_unset=True)
        tool = (proposal.get("tool_name"), proposal.get("arguments"))
        repeated = decision.type == "CALL_TOOL" and any(
            (row["proposal"].get("tool_name"), row["proposal"].get("arguments")) == tool
            for row in self.history
        )
        reason = (
            "revision"
            if self.pending is not None
            else "closure"
            if isinstance(decision, (Complete, Yield))
            else "repeat"
            if repeated
            else "stalled"
            if len(self.history) >= 2
            and all(row["status"] == "REJECTED" for row in self.history[-2:])
            else None
        )
        if reason:
            trace = agent.trace
            plan_reader = getattr(agent.store, "review_plan", None)
            if plan_reader is not None:
                self.review_input["plan_graph"] = await plan_reader(
                    task_id=agent.scope.task_id,
                    plan_version_id=agent.scope.plan_version_id,
                )
            artifacts = []
            raw_plan = self.review_input.get("plan_graph")
            plan = raw_plan if isinstance(raw_plan, dict) else {}
            for node in plan.get("nodes", [{"id": str(agent.scope.action_node_id)}]):
                records = await agent.store.list_artifacts(
                    task_id=agent.scope.task_id,
                    action_node_id=UUID(node["id"]),
                )
                artifacts.extend(
                    a.model_dump(mode="json") | {"node": node["id"]} for a in records
                )
            ctx = review_context(
                self.review_input,
                self.review_input["context_index"],
                self.history,
                proposal,
                {
                    "model_requests": trace.model_calls if trace else None,
                    "tokens": trace.total_input_tokens + trace.total_output_tokens
                    if trace
                    else None,
                    "tool_dispatches": trace.gateway_dispatches if trace else None,
                    "elapsed_seconds": agent.budget.limits.seconds
                    - agent.budget.remaining_seconds(),
                },
                events=trace.review_events or [] if trace else [],
                artifacts=artifacts,
                constraints=self.constraints.rows,
            )
            ctx["review_event_id"] = (
                f"{agent.scope.execution_id}:{agent.budget.llm_turns}:{content_digest(proposal)}"
            )
            outcome, advice = await self.inspect(
                ctx, reason, trace.emit if trace else lambda *a, **kw: None
            )
            await agent.save_review_state(self.snapshot())
            return outcome, advice
        return "SKIP", {}

    def after_dispatch(self, agent, decision, result):
        proposal = decision.model_dump(mode="json", exclude_unset=True)
        if result.status == "SUCCEEDED" and agent.finalized:
            self.constraints.check(proposal, self.observed)
            if agent.trace:
                agent.trace.emit(
                    "review_constraints_closed", rows=self.constraints.rows
                )
        self.history.append(
            {
                "proposal": proposal,
                "status": result.status,
                "error": result.error.code if result.error else None,
            }
        )
