"""Run the first read-only investigation using a configured real model."""

import asyncio
import json
import os
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import httpx

from agent.budget import ExecutionBudget, ExecutionLimits
from agent.context_cache import ExecutionContextCache
from agent.context_models import ContextScope
from agent.context_service import ContextService
from agent.graph import run_agent
from agent.model import openai_decider
from agent.nodes.investigate import ModelDecision
from agent.orchestrator import DecisionOrchestrator
from agent.skill_registry import SkillRegistry
from gateway.executor import ToolExecutor
from gateway.sandbox_tools import SANDBOX_PRODUCER, SANDBOX_READ, sandbox_registry
from runtime.clock import RuntimeClock
from runtime.database import DatabaseSettings, open_runtime_databases
from runtime.result_store import ActionDefinition
from runtime.service import PostgresRuntime
from sandbox.scenario import CONSUMER, DEMO_SERVICES, GROUP


def _investigation_model(prompt: str) -> ModelDecision:
    """Build the real-model demo with the full Repair Claim contract enabled."""
    return openai_decider(prompt, repair_claims=True)


async def main() -> int:
    token = os.environ["SANDBOX_READ_TOKEN"]
    sandbox_url = os.environ["SANDBOX_BASE_URL"]
    if not token or not os.getenv("OPENAI_API_KEY"):
        raise ValueError("Both Sandbox and model credentials are required.")
    prompt = (
        Path(__file__)
        .with_name("prompts")
        .joinpath("investigator.md")
        .read_text(encoding="utf-8")
    )
    model = _investigation_model(prompt)
    skills = SkillRegistry.local()
    settings = replace(
        DatabaseSettings.from_env(), url=os.environ["RUNTIME_DATABASE_URL"]
    )
    with open_runtime_databases(settings) as (_, sessions, clock_sessions):
        clock = RuntimeClock(clock_sessions)
        actor_id = "local-investigator-demo"
        store = PostgresRuntime(
            sessions,
            actor_id=actor_id,
            lease_seconds=settings.lease_seconds,
            clock=clock,
        )
        tool_store = PostgresRuntime(
            sessions,
            actor_id=actor_id,
            clock=clock,
            lease_seconds=settings.lease_seconds,
            producer_id=SANDBOX_PRODUCER,
            producer_kind="TOOL",
        )
        task_id = await store.create_task(
            objective="Diagnose the consumer deployment regression and recommend recovery."
        )
        plan_id = await store.create_plan(task_id=task_id)
        action_id = uuid4()
        await store.initialize_action(
            action=ActionDefinition(
                action_node_id=action_id,
                plan_version_id=plan_id,
                action_type="DIAGNOSE",
                goal="Explain the consumer regression using persisted read-only evidence.",
                description="Investigate the Exchange Infrastructure Sandbox.",
                required_state={
                    "service_id": CONSUMER,
                    "consumer_group": GROUP,
                    "services": sorted(DEMO_SERVICES),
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
        async with httpx.AsyncClient(
            base_url=sandbox_url,
            headers={"Authorization": f"Bearer {token}"},
            trust_env=False,
        ) as client:
            registry = sandbox_registry(
                client,
                execution_id=lease.execution_id,
                services=DEMO_SERVICES,
                groups=frozenset({GROUP}),
            )
            orchestrator = DecisionOrchestrator(
                store=store,
                tool_stores={SANDBOX_PRODUCER: tool_store},
                context_service=ContextService(store),
                cache=ExecutionContextCache(),
                skills=skills,
                gateway=ToolExecutor(registry, permissions=frozenset({SANDBOX_READ})),
                scope=scope,
                lease=lease,
                agent_producer=actor_id,
                budget=ExecutionBudget(ExecutionLimits()),
                service_id=CONSUMER,
                initial_skill="consumer-regression",
                completion_policy="CORRELATION",
            )
            print(json.dumps(scope.model_dump(mode="json")), flush=True)
            result = await run_agent(
                orchestrator, model, renewal_interval_seconds=settings.lease_seconds / 3
            )
            print(
                json.dumps(
                    {
                        "outcome": result.code,
                        "result": result.result.model_dump(mode="json")
                        if result.result
                        else None,
                    },
                    ensure_ascii=False,
                )
            )
            return 0 if result.code in {"COMPLETE", "YIELD"} else 1


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except (KeyError, ValueError):
        raise SystemExit("Check the documented demo environment variables.") from None
    except Exception:  # noqa: BLE001 - redact errors at the execution boundary
        raise SystemExit("Demo could not start or finish safely.") from None
