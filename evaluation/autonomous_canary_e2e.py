"""Run one real-model autonomous diagnostic-canary repair in an isolated Sandbox."""

import argparse
import asyncio
import json
import os
import platform
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict
from sqlalchemy import Engine, func, select, text
from sqlalchemy.orm import Session, sessionmaker

from agent.budget import ExecutionBudget, ExecutionLimits
from agent.canary_evidence import CANARY_CAPTURE_PRODUCER, CANARY_INSPECT, CANARY_READER
from agent.context_cache import ExecutionContextCache
from agent.context_models import ContextScope
from agent.context_service import ContextService
from agent.graph import run_agent
from agent.main import HostSettings, build_host_from_settings
from agent.model import openai_decider
from agent.nodes.investigate import ModelDecision
from agent.orchestrator import DecisionOrchestrator
from agent.repair import RepairPrepareRequest
from agent.repair_host_bridge import ExecutionIdentities
from agent.skill_registry import SkillRegistry
from agent.trace import ExecutionTrace
from gateway.contracts import ToolContract, ToolResponse
from gateway.executor import ToolExecutor
from gateway.registry import RegisteredTool, ToolRegistry
from gateway.sandbox_adapter import (
    SandboxExecutionAdapter,
    SandboxVerificationObserver,
    is_isolated_sandbox_engine,
)
from runtime.authority import OperationProposal, Principal, ResourceIdentity, Role
from runtime.database import DatabaseSettings, open_runtime_databases
from runtime.models import TaskRow
from runtime.permission_models import AuthorizationResult
from runtime.result_store import ActionDefinition, Artifact
from runtime.service import PostgresRuntime
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
    read_canary,
    samples,
    seed_disabled_canary,
)
from sandbox.models import operations, sandbox_fixture
from sandbox.preflight import capture_preflight
from sandbox.simulation import seed_stage1

ENVIRONMENT = "autonomous-canary-isolated"
PRODUCER = CANARY_CAPTURE_PRODUCER
LIMITS = ExecutionLimits()
PROMPT = """Investigate the Sandbox diagnostic canary from the trusted, current
preflight observation below. Call inspect_diagnostic_canary only when no successful
observation is available. Once it succeeds, use that evidence to determine whether
collection is disabled and which
registered repair applies. This observation is already persisted. Its Artifact
UUID is the only required action evidence.

Create a RESOLVED Ledger Finding with the actual observation and its Artifact
UUID in artifact_refs, using UPDATE_LEDGER. Wait for the returned Finding item_id.
Submit COMPLETE with both the capture UUID and the tool observation UUID in report evidence_refs, plus a structured repair Handoff.
Use READY only when the trusted Capture and current observation agree and the
operation is eligible. A FAULT_INJECTION pause reason identifies the known seeded
cause; do not infer historical causes from the current switch. Keep genuine
unresolved risks. For an eligible action, use the supplied operation
and exact resource ID. Set finding_refs to the returned item_id and evidence_refs
to exactly one entry: the Runtime Capture Artifact UUID from the supplied JSON
artifact_id field. Never add the separate tool observation to repair.evidence_refs
or repair.preconditions. The report's outer evidence_refs includes both UUIDs.
For an eligible R1 Canary Handoff, explicitly supply risk LOW_REVERSIBLE,
approval_required false, expected_effects, and verification_plan. Include
a MET precondition supported by the same Runtime Capture UUID. The host
checks these fields and independently decides authorization.
This action has no Broker claims or deployment rollback.
Use an empty unresolved_items list when no evidence gap remains. The host will
independently assess and authorize the repair. You only investigate and report.
"""


def _save(output: Path, name: str, data: object) -> None:
    (output / name).write_text(
        json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8"
    )


class CanaryToolInput(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _canary_tools(store: PostgresRuntime, execution_id):
    registry = ToolRegistry()

    async def inspect(_: BaseModel) -> ToolResponse:
        def query(session: Session) -> ToolResponse:
            session.execute(text("SET TRANSACTION READ ONLY"))
            state = read_canary(session)
            if state is None:
                raise RuntimeError("Diagnostic canary unavailable")
            count = session.scalar(select(func.count()).select_from(samples))
            return ToolResponse(
                execution_id=execution_id,
                attempt_id=None,
                source="sandbox.diagnostic_canary",
                observed_at=session.scalar(select(func.clock_timestamp())),
                payload={
                    "service_id": CANARY_STATE[1],
                    "environment_id": session.scalar(
                        select(sandbox_fixture.c.environment_id)
                    ),
                    "pause_reason": state.pause_reason,
                    "collection_enabled": state.collection_enabled,
                    "generation": state.generation,
                    "sample_count": count,
                    "completeness": "COMPLETE",
                },
            )

        return await store._run(query)

    registry.register(
        RegisteredTool(
            contract=ToolContract(
                name=CANARY_INSPECT,
                description="Read the current diagnostics collection switch and sample count.",
                input_schema=CanaryToolInput.model_json_schema(),
                effect="READ_ONLY",
                required_permissions=["canary:read"],
            ),
            input_model=CanaryToolInput,
            handler=inspect,
            allows_resource=lambda _: True,
            producer_id=CANARY_READER,
        )
    )
    return registry


def _principal(actor_id: str, role: Role) -> Principal:
    return Principal(actor_id=actor_id, role=role, environments=(ENVIRONMENT,))


async def run_canary(
    settings: DatabaseSettings,
    sessions: sessionmaker[Session],
    clock_sessions: sessionmaker[Session],
    output: Path,
    create_model: Callable[[str], ModelDecision],
    *,
    operation: Literal[
        "RESTORE_CANARY_COLLECTION", "PAUSE_CANARY_COLLECTION"
    ] = RESTORE_CANARY_COLLECTION,
    expected_generation: int = 0,
):
    output.mkdir(parents=True, exist_ok=False)
    identities = ExecutionIdentities(
        investigator=_principal("canary-investigator", "INVESTIGATION_AGENT"),
        confirmation_agent=_principal("canary-confirmation", "INVESTIGATION_AGENT"),
        repair_agent=_principal("canary-repair-agent", "REPAIR_AGENT"),
        human_approver=_principal("canary-humans-disabled", "HUMAN_OPERATOR"),
        repair_executor=_principal("canary-executor", "SYSTEM_SERVICE"),
    )
    host = build_host_from_settings(
        HostSettings(
            database=settings,
            environment_id=ENVIRONMENT,
            identities=identities,
            operator_tokens={},
            trusted_sources=frozenset({(PRODUCER, "capture")}),
            canary_generation=expected_generation,
            canary_operation=operation,
            policy_version="autonomous-canary-v2",
        ),
        sessions=sessions,
        clock_sessions=clock_sessions,
    )
    with sessions.begin() as session:
        if not is_isolated_sandbox_engine(session.get_bind()):
            raise PermissionError("Local isolated Sandbox database required")
        environment = session.scalar(select(sandbox_fixture.c.environment_id))
        if operation == RESTORE_CANARY_COLLECTION:
            if (
                environment is not None
                or expected_generation != 0
                or session.scalar(select(func.count()).select_from(operations)) != 0
                or session.scalar(select(func.count()).select_from(TaskRow)) != 0
            ):
                raise ValueError("A fresh Sandbox and Runtime database is required")
            seed_stage1(session, ENVIRONMENT, "version_regression")
            seed_disabled_canary(session)
        elif operation != PAUSE_CANARY_COLLECTION or environment != ENVIRONMENT:
            raise ValueError(
                "Compensation must use the same isolated Canary environment"
            )

    target = ResourceIdentity(
        environment_id=ENVIRONMENT,
        resource_type=CANARY_STATE[0],
        resource_id=CANARY_STATE[1],
    )
    candidate = OperationProposal(
        target=target,
        operation=operation,
        parameters={"expected_generation": expected_generation},
    )
    decision = host.authority.assess(candidate)
    _save(output, "authority.json", decision.model_dump(mode="json"))
    ceiling = host.permission._ceiling(decision)
    _save(
        output,
        "runtime-config.json",
        {
            "policy_version": host.permission._policy.version,
            "configuration_hash": host.permission._configuration_hash,
            "evaluator_enabled": False,
            "ceiling": ceiling.model_dump(mode="json") if ceiling is not None else None,
            "executor": identities.repair_executor.actor_id,
            "independent_verifier": "canary-independent-verifier",
        },
    )
    if (
        ceiling is None
        or decision.risk != "R1"
        or decision.required_authorization != "POLICY"
    ):
        raise PermissionError("Canary does not match an existing autonomous scope")

    store = host.store
    task_id = await store.create_task(
        objective=f"Diagnose Sandbox diagnostic canary collection for {operation}."
    )
    capture = capture_preflight(sessions, store.clock, decision, task_id=task_id)
    if not capture.deployment_eligible or capture.unresolved_operations:
        _save(output, "capture.json", capture.model_dump(mode="json"))
        raise RuntimeError("Canary Capture ineligible")
    capture_id = uuid4()
    plan_id = await store.create_plan(task_id=task_id)
    action_id = uuid4()
    await store.initialize_action(
        action=ActionDefinition(
            action_node_id=action_id,
            plan_version_id=plan_id,
            action_type="DIAGNOSE",
            goal="Diagnose diagnostic canary collection.",
            description="Read the current canary observation and recommend the applicable registered action.",
            required_state={
                "service_id": target.resource_id,
                "repair_candidate": candidate.model_dump(mode="json"),
            },
            preconditions=[],
            declared_effects={},
        )
    )
    await store.publish_plan(plan_version_id=plan_id)
    lease = await store.start_execution(task_id=task_id, action_node_id=action_id)
    scope = ContextScope(
        task_id=task_id,
        plan_version_id=plan_id,
        action_node_id=action_id,
        execution_id=lease.execution_id,
    )
    capture_data = capture.model_dump(mode="json")
    capture_store = PostgresRuntime(
        sessions,
        actor_id=store.actor_id,
        lease_seconds=settings.lease_seconds,
        clock=store.clock,
        producer_kind="RUNTIME",
        producer_id=PRODUCER,
    )
    await capture_store.append_artifact(
        lease=lease,
        artifact=Artifact(
            artifact_id=capture_id,
            execution_id=lease.execution_id,
            artifact_type="OBSERVATION",
            source="capture",
            producer_id=PRODUCER,
            producer_kind="RUNTIME",
            created_at=store.clock.utc_now(),
            content={"preflight_capture": capture_data},
            references=[],
        ),
    )
    _save(
        output,
        "scope.json",
        {**scope.model_dump(mode="json"), "capture_artifact_id": str(capture_id)},
    )
    _save(output, "capture.json", capture_data)
    trace = ExecutionTrace(
        output / "investigation.trace.jsonl",
        lease.execution_id,
        scenario_label="diagnostic_canary",
    )
    tool_store = PostgresRuntime(
        sessions,
        actor_id=store.actor_id,
        lease_seconds=settings.lease_seconds,
        clock=store.clock,
        producer_kind="TOOL",
        producer_id=CANARY_READER,
    )
    orchestrator = DecisionOrchestrator(
        store=store,
        tool_stores={CANARY_READER: tool_store},
        context_service=ContextService(store),
        cache=ExecutionContextCache(),
        skills=SkillRegistry(()),
        gateway=ToolExecutor(
            _canary_tools(store, lease.execution_id),
            permissions=frozenset({"canary:read"}),
        ),
        completion_policy="CANARY_REPORT",
        scope=scope,
        lease=lease,
        agent_producer=identities.investigator.actor_id,
        budget=ExecutionBudget(LIMITS),
        service_id=target.resource_id,
        trace=trace,
    )
    prompt = (
        PROMPT
        + "\n"
        + json.dumps(
            {
                "artifact_id": str(capture_id),
                "resource_states": capture_data["resource_states"],
                "operation": candidate.operation,
                "target": target.resource_id,
            }
        )
    )
    result = await run_agent(
        orchestrator, create_model(prompt), renewal_interval_seconds=10
    )
    _save(output, "investigation.json", {"status": result.code})
    if result.code != "COMPLETE":
        raise RuntimeError(f"Investigation stopped: {result.code}")
    source = await store.read_repair_source(
        task_id=task_id, action_node_id=action_id, execution_id=lease.execution_id
    )
    if source.execution is None:
        raise RuntimeError("Completed execution unavailable")
    report = next(
        artifact
        for artifact in source.artifacts
        if artifact.artifact_type == "CONCLUSION"
        and str(artifact.artifact_id) in source.execution.output_refs
    )
    _save(output, "report.json", report.model_dump(mode="json"))
    _save(output, "ledger.json", source.ledger.model_dump(mode="json"))
    prepared = await host.prepare_and_publish(
        RepairPrepareRequest(
            task_id=task_id,
            action_node_id=action_id,
            investigation_execution_id=lease.execution_id,
            ledger_revision=source.ledger.revision,
            report_artifact_id=report.artifact_id,
            candidate=candidate,
        )
    )
    _save(output, "prepare.json", prepared.preparation.model_dump(mode="json"))
    if prepared.published is None or prepared.preparation.human_approval_required:
        raise RuntimeError(f"Prepare stopped: {prepared.status}")
    proposal = prepared.published
    _save(
        output,
        "proposal.json",
        {
            "id": str(proposal.proposal_id),
            "version": proposal.version,
            "binding": proposal.capture_binding.model_dump(mode="json"),
        },
    )
    grant = await host.authorize_autonomous(
        task_id, proposal.proposal_id, proposal.version
    )
    _save(output, "grant.json", grant.model_dump(mode="json"))
    if grant.grant_id is None or grant.outcome != "APPROVED":
        raise RuntimeError(f"Autonomous authorization stopped: {grant.reason}")
    issued = await host.issue_permit(task_id, grant.grant_id)
    _save(output, "permit.json", issued.model_dump(mode="json"))
    if (
        not isinstance(issued, AuthorizationResult)
        or issued.outcome != "APPROVED"
        or issued.permit is None
    ):
        raise RuntimeError(f"Permit stopped: {issued.reason}")
    verifier = _principal("canary-independent-verifier", "SYSTEM_SERVICE")
    infra = host.create_execution_infrastructure(
        adapter=SandboxExecutionAdapter(store, post_commit_ticks=0),
        observer=SandboxVerificationObserver(store),
        verifier=verifier,
        worker_id="autonomous-canary-recovery",
        consume_permit=True,
        max_retries=0,
    )
    ready = await infra.dispatcher.prepare_dispatch(
        task_id=task_id,
        permit_id=issued.permit.permit_id,
        principal=identities.repair_executor,
    )
    if ready.status != "DISPATCH_READY":
        raise RuntimeError(f"Dispatch admission stopped: {ready.reason}")
    dispatched = await infra.dispatcher.dispatch(
        task_id=task_id,
        checkpoint_id=ready.checkpoint.checkpoint_id,
        principal=identities.repair_executor,
    )
    _save(
        output,
        "dispatch.json",
        {"status": dispatched.status, "reason": dispatched.reason},
    )
    if dispatched.receipt is not None:
        _save(
            output, "execution-receipt.json", dispatched.receipt.model_dump(mode="json")
        )
    if dispatched.status == "UNKNOWN_OUTCOME":
        recovery = await infra.recovery_worker.recover_one(
            task_id, ready.checkpoint.checkpoint_id, auto_retry=False
        )
        _save(output, "recovery.json", recovery.decision.model_dump(mode="json"))
    if dispatched.status != "VERIFICATION_PENDING":
        raise RuntimeError(f"Dispatch stopped: {dispatched.status} {dispatched.reason}")
    verified = await infra.verifier.verify(
        task_id=task_id,
        checkpoint_id=ready.checkpoint.checkpoint_id,
        principal=verifier,
    )
    _save(output, "verification-receipt.json", verified.receipt.model_dump(mode="json"))
    _save(output, "checkpoint.json", verified.checkpoint.model_dump(mode="json"))
    if (
        verified.infrastructure_status != "LIVE_VERIFIED"
        or verified.checkpoint.stage != "VERIFIED"
    ):
        raise RuntimeError(f"Independent verification stopped: {verified.reason}")
    return verified


def _progressive_model(prompt, model_for_prompt):
    """Show which investigation step already succeeded before asking the next turn."""
    models = {"read": model_for_prompt(prompt)}
    observed = None

    async def decide(context):
        nonlocal observed
        result = context.get("last_result")
        if (
            isinstance(result, dict)
            and result.get("decision_type") == "CALL_TOOL"
            and result.get("status") == "SUCCEEDED"
        ):
            output = result.get("output")
            if isinstance(output, dict) and isinstance(output.get("artifact_ref"), str):
                observed = output["artifact_ref"]
        ledger = context.get("ledger")
        items = ledger.get("items", []) if isinstance(ledger, dict) else []
        if observed is None:
            return await models["read"](context)
        phase = "report" if items else "finding"
        if phase not in models:
            next_step = (
                "The Ledger already contains the Finding. Use its current item_id in a COMPLETE report."
                if items
                else "The Ledger is empty. Record the observed disabled state with UPDATE_LEDGER now."
            )
            models[phase] = model_for_prompt(
                prompt
                + "\n\nThe initial Canary read has already succeeded. "
                + f"Tool observation Artifact ID: {observed}. Do not repeat a successful read. "
                + next_step
            )
        return await models[phase](context)

    return decide


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--expected-sha", required=True)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]

    def git(*arguments: str) -> str:
        return subprocess.check_output(["git", *arguments], cwd=repo, text=True).strip()

    head = git("rev-parse", "HEAD")
    if (
        Path.cwd().resolve() != repo
        or head != args.expected_sha
        or git("status", "--porcelain=v1")
    ):
        raise ValueError("The run requires the named clean Git checkout")
    if (
        os.getenv("REVIEWER_ENABLED") != "0"
        or os.getenv("OPENAI_MODEL") != "deepseek-flash"
    ):
        raise ValueError("Use deepseek-flash with Reviewer disabled")
    settings = DatabaseSettings.from_env()
    usage = {"requests": 0, "input_tokens": 0, "output_tokens": 0}

    def record_usage(value):
        if value is None:
            raise ValueError("Provider usage missing")
        usage["requests"] += 1
        for key in ("input_tokens", "output_tokens"):
            usage[key] += int(value[key])
        _save(args.output_dir, "provider-usage.json", usage)
        if usage["input_tokens"] + usage["output_tokens"] > 160000:
            raise RuntimeError("Model token budget exhausted")

    with open_runtime_databases(settings) as (engine, sessions, clock_sessions):
        if not isinstance(engine, Engine) or not is_isolated_sandbox_engine(engine):
            raise PermissionError("Local isolated Sandbox database required")
        with sessions.begin() as session:
            pg = session.execute(text("SHOW server_version")).scalar_one()
            if (
                session.execute(text("SHOW server_version_num")).scalar_one()
                != "170011"
            ):
                raise ValueError("PostgreSQL 17.11 is required")

        result = None
        started = datetime.now(UTC)
        try:
            result = asyncio.run(
                run_canary(
                    settings,
                    sessions,
                    clock_sessions,
                    args.output_dir,
                    lambda prompt: _progressive_model(
                        prompt,
                        lambda phase_prompt: openai_decider(
                            phase_prompt, on_usage=record_usage
                        ),
                    ),
                )
            )
        finally:
            if args.output_dir.is_dir():
                config_file = args.output_dir / "runtime-config.json"
                _save(
                    args.output_dir,
                    "run-manifest.json",
                    {
                        "runtime_commit_sha": head,
                        "clean_before": True,
                        "clean_after": not bool(git("status", "--porcelain=v1")),
                        "branch": git("branch", "--show-current"),
                        "python": platform.python_version(),
                        "postgresql": pg,
                        "database": engine.url.database,
                        "model": os.environ["OPENAI_MODEL"],
                        "endpoint": os.getenv("OPENAI_BASE_URL")
                        or "https://api.deepseek.com",
                        "evaluator_enabled": False,
                        "operation": RESTORE_CANARY_COLLECTION,
                        "started_at": started.isoformat(),
                        "finished_at": datetime.now(UTC).isoformat(),
                        "run_status": result.infrastructure_status
                        if result
                        else "STOPPED",
                        "usage": usage,
                        "runtime_config": json.loads(
                            config_file.read_text(encoding="utf-8")
                        )
                        if config_file.is_file()
                        else None,
                    },
                )


if __name__ == "__main__":
    main()
