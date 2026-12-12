"""Formal Composition Root and FastAPI application factory for Agent FailureLab Host.

Fails closed when required production configuration or identities are missing;
never embeds hardcoded credentials or test-only operator identities.
Evaluator remains optional and disabled by default (`evaluator_enabled=False`).
Stops strictly at Permit VALIDATED (`consume=False`); never mounts Dispatcher
or executes Sandbox writes.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator, Generator
from contextlib import ExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from typing import Literal

from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from agent.repair_authorization import DEFAULT_LIMITS, AuthorizationLimits
from agent.repair_host import (
    RepairHost,
    TrustedConfirmationRunner,
    bearer_operator_authenticator,
    create_host_app,
    load_operator_tokens_from_env,
)
from agent.repair_host_bridge import ExecutionIdentities
from gateway.independent_verifier import VERIFICATION_RECEIPT_EVENT, VerificationReceipt
from gateway.sandbox_tools import SANDBOX_PRODUCER
from runtime.authority import (
    OperationAuthority,
    OperationProposal,
    Principal,
    ResourceIdentity,
)
from runtime.clock import RuntimeClock
from runtime.database import (
    DatabaseSettings,
    create_clock_database,
    create_database,
    open_runtime_databases,
)
from runtime.models import ExecutionCheckpointRow, PermissionEventRow
from runtime.permission_models import AutonomyPolicy, Ceiling, Snapshot
from runtime.preflight_capture import PreflightCapture
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.broker_provenance import (
    BROKER_PARSER_SOURCE,
    BROKER_RECORD_TOOL,
    BROKER_SCHEMA_SOURCE,
)
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
    canary_eligible,
    read_canary,
)
from sandbox.events import DEPLOYMENT
from sandbox.models import operations, services
from sandbox.preflight_review import review_preflight

DEFAULT_TRUSTED_SOURCES: frozenset[tuple[str, str]] = frozenset(
    {
        (SANDBOX_PRODUCER, BROKER_RECORD_TOOL),
        (SANDBOX_PRODUCER, BROKER_SCHEMA_SOURCE),
        (SANDBOX_PRODUCER, BROKER_PARSER_SOURCE),
        (SANDBOX_PRODUCER, "query_service_logs"),
        (SANDBOX_PRODUCER, "get_deployment_history"),
        (SANDBOX_PRODUCER, "get_service_health"),
        (SANDBOX_PRODUCER, "get_consumer_group_metrics"),
        (SANDBOX_PRODUCER, "list_active_alerts"),
        ("sandbox-preflight", "capture"),
    }
)


def _parse_trusted_sources(raw: str | None) -> frozenset[tuple[str, str]]:
    if not raw or not raw.strip():
        return DEFAULT_TRUSTED_SOURCES
    parsed = json.loads(raw)
    if not isinstance(parsed, list) or not parsed:
        raise ValueError(
            "FAILURELAB_TRUSTED_SOURCES_JSON must be a non-empty JSON list"
        )
    pairs: set[tuple[str, str]] = set()
    for item in parsed:
        if (
            not isinstance(item, list)
            or len(item) != 2
            or not all(isinstance(part, str) and part.strip() for part in item)
        ):
            raise ValueError(
                "Each trusted source entry must be a [producer_id, source] string pair"
            )
        pairs.add((item[0], item[1]))
    return frozenset(pairs)


def _parse_generations(raw: str | None) -> tuple[int, ...]:
    if not raw or not raw.strip():
        return (1, 2, 3, 4)
    values: list[int] = []
    for token in raw.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        number = int(cleaned)
        if number < 0:
            raise ValueError("Rollback generations must be non-negative integers")
        values.append(number)
    if not values or len(values) > 16:
        raise ValueError(
            "FAILURELAB_ROLLBACK_GENERATIONS must list between 1 and 16 generations"
        )
    return tuple(dict.fromkeys(values))


@dataclass(frozen=True)
class HostSettings:
    """Explicit Host configuration loaded from environment or injected by a caller."""

    database: DatabaseSettings
    environment_id: str
    identities: ExecutionIdentities
    operator_tokens: dict[Principal, str]
    trusted_sources: frozenset[tuple[str, str]] = DEFAULT_TRUSTED_SOURCES
    rollback_generations: tuple[int, ...] = (1, 2, 3, 4)
    canary_generation: int | None = None
    canary_operation: Literal[
        "RESTORE_CANARY_COLLECTION", "PAUSE_CANARY_COLLECTION"
    ] = RESTORE_CANARY_COLLECTION
    policy_version: str = "host-v1"
    snapshot_max_age: int = 300
    evidence_max_age: int = 300
    limits: AuthorizationLimits = DEFAULT_LIMITS
    evaluator_enabled: Literal[False] = False

    def __post_init__(self) -> None:
        if not self.environment_id or not self.environment_id.strip():
            raise ValueError("FAILURELAB_ENVIRONMENT_ID must be non-empty")
        if self.canary_operation not in (
            RESTORE_CANARY_COLLECTION,
            PAUSE_CANARY_COLLECTION,
        ):
            raise ValueError("Unknown diagnostic canary action")
        if self.canary_generation is not None and (
            type(self.canary_generation) is not int
            or not 0 <= self.canary_generation < 2**53
        ):
            raise ValueError("Invalid diagnostic canary generation")
        if (
            self.canary_generation is None or self.operator_tokens
        ) and self.identities.human_approver not in self.operator_tokens:
            raise ValueError(
                "Configured operator tokens must include identities.human_approver"
            )
        if not self.trusted_sources:
            raise ValueError("At least one trusted evidence source is required")
        if not 1 <= len(self.rollback_generations) <= 16:
            raise ValueError("rollback_generations must contain 1..16 entries")

    @classmethod
    def from_env(cls) -> HostSettings:
        """Load formal Host settings from environment; fails closed on missing config."""
        db_url = os.getenv("RUNTIME_DATABASE_URL") or os.getenv("DATABASE_URL")
        if not db_url:
            raise ValueError("RUNTIME_DATABASE_URL or DATABASE_URL is required")
        base_db = DatabaseSettings(
            url=db_url,
            lease_seconds=int(os.getenv("RUNTIME_LEASE_SECONDS", "30")),
            statement_timeout_ms=int(os.getenv("RUNTIME_STATEMENT_TIMEOUT_MS", "3000")),
            lock_timeout_ms=int(os.getenv("RUNTIME_LOCK_TIMEOUT_MS", "1000")),
            connect_timeout_seconds=int(
                os.getenv("RUNTIME_CONNECT_TIMEOUT_SECONDS", "3")
            ),
            pool_timeout_seconds=int(os.getenv("RUNTIME_POOL_TIMEOUT_SECONDS", "3")),
        )
        environment_id = os.getenv("FAILURELAB_ENVIRONMENT_ID", "").strip()
        if not environment_id:
            raise ValueError("FAILURELAB_ENVIRONMENT_ID is not configured")
        raw_identities = os.getenv("FAILURELAB_IDENTITIES_JSON", "").strip()
        if not raw_identities:
            raise ValueError("FAILURELAB_IDENTITIES_JSON is not configured")
        identities = ExecutionIdentities.model_validate_json(raw_identities)
        operator_tokens = load_operator_tokens_from_env()
        trusted_sources = _parse_trusted_sources(
            os.getenv("FAILURELAB_TRUSTED_SOURCES_JSON")
        )
        rollback_generations = _parse_generations(
            os.getenv("FAILURELAB_ROLLBACK_GENERATIONS")
        )
        policy_version = os.getenv("FAILURELAB_POLICY_VERSION", "host-v1").strip()
        if not policy_version:
            raise ValueError("FAILURELAB_POLICY_VERSION must be non-empty")
        return cls(
            database=replace(base_db),
            environment_id=environment_id,
            identities=identities,
            operator_tokens=operator_tokens,
            trusted_sources=trusted_sources,
            rollback_generations=rollback_generations,
            policy_version=policy_version,
        )


def _rollback_ceilings(
    environment_id: str, generations: tuple[int, ...]
) -> tuple[Ceiling, ...]:
    target = ResourceIdentity(
        environment_id=environment_id,
        resource_type=DEPLOYMENT[0],
        resource_id=DEPLOYMENT[1],
    )
    return tuple(
        Ceiling(
            proposal=OperationProposal(
                target=target,
                operation=ROLLBACK,
                parameters={
                    "expected_current_version": "v2",
                    "target_version": "v1",
                    "expected_generation": generation,
                },
            ),
            max_uses=4,
            ttl_seconds=55,
            max_risk="R3",
            allow_irreversible=True,
        )
        for generation in generations
    )


def _verified_restore_for_pause(session: Session, capture: PreflightCapture) -> bool:
    observations = session.execute(
        select(
            PermissionEventRow.data,
            ExecutionCheckpointRow.execution_id,
            ExecutionCheckpointRow.checkpoint_id,
            PermissionEventRow.event_id,
            operations.c.payload_hash,
        )
        .join(
            ExecutionCheckpointRow,
            ExecutionCheckpointRow.verification_id == PermissionEventRow.event_id,
        )
        .join(
            operations, operations.c.operation_id == ExecutionCheckpointRow.execution_id
        )
        .where(
            ExecutionCheckpointRow.stage == "VERIFIED",
            PermissionEventRow.task_id == ExecutionCheckpointRow.task_id,
            PermissionEventRow.kind == VERIFICATION_RECEIPT_EVENT,
            operations.c.state == "COMMITTED",
            operations.c.request["environment_id"].astext == capture.environment_id,
            operations.c.request["resource_id"].astext == capture.target.resource_id,
            operations.c.request["action"].astext == RESTORE_CANARY_COLLECTION,
            operations.c.receipt["after"]["generation"].astext
            == str(capture.target_generation),
            operations.c.receipt["after"]["pause_reason"].astext == "NONE",
        )
        .limit(2)
    ).all()
    if len(observations) != 1:
        return False
    data, execution_id, checkpoint_id, verification_id, fingerprint = observations[0]
    try:
        receipt = VerificationReceipt.model_validate_json(
            json.dumps(data.get("receipt"))
        )
    except ValueError:
        return False
    return bool(
        receipt.digest_valid()
        and receipt.execution_id == execution_id
        and receipt.checkpoint_id == checkpoint_id
        and receipt.verification_id == verification_id
        and receipt.operation_fingerprint == fingerprint
        and capture.environment_id in receipt.verifier.environments
        and receipt.verdict == "VERIFIED"
        and receipt.infrastructure_status == "LIVE_VERIFIED"
        and not receipt.simulated
        and receipt.verifier.can_execute
    )


def build_host_from_settings(
    settings: HostSettings,
    *,
    sessions: sessionmaker[Session],
    clock_sessions: sessionmaker[Session],
    clock: RuntimeClock | None = None,
    confirmation_runner: TrustedConfirmationRunner | None = None,
) -> RepairHost:
    """Assemble RepairHost and its trusted Runtime/Authority/Auth boundaries."""
    runtime_clock = clock or RuntimeClock(clock_sessions)
    store = PostgresRuntime(
        sessions,
        actor_id=settings.identities.investigator.actor_id,
        lease_seconds=settings.database.lease_seconds,
        clock=runtime_clock,
    )
    registry = sandbox_resource_registry(
        [settings.environment_id],
        autonomous_canary=settings.canary_generation is not None,
    )
    authority = OperationAuthority(settings.identities.repair_agent, registry)
    target_service_id = DEPLOYMENT[1]

    def verify_live_state(session: Session, snapshot: Snapshot) -> bool:
        capture = snapshot.capture
        if (
            capture
            and (capture.target.resource_type, capture.target.resource_id)
            == CANARY_STATE[:2]
        ):
            state = read_canary(session)
            return canary_eligible(
                state,
                operation=settings.canary_operation,
                generation=capture.target_generation,
            ) and (
                settings.canary_operation != PAUSE_CANARY_COLLECTION
                or _verified_restore_for_pause(session, capture)
            )
        generation = session.scalar(
            select(services.c.generation).where(
                services.c.service_id == target_service_id
            )
        )
        return (
            snapshot.capture is not None
            and snapshot.capture.target_generation == generation
        )

    ceilings = (
        _rollback_ceilings(settings.environment_id, settings.rollback_generations)
        if settings.operator_tokens
        else ()
    )
    if settings.canary_generation is not None:
        ceilings += (
            Ceiling(
                proposal=OperationProposal(
                    target=ResourceIdentity(
                        environment_id=settings.environment_id,
                        resource_type=CANARY_STATE[0],
                        resource_id=CANARY_STATE[1],
                    ),
                    operation=settings.canary_operation,
                    parameters={"expected_generation": settings.canary_generation},
                ),
                max_uses=1,
                ttl_seconds=45,
                max_risk="R1",
                allow_irreversible=False,
            ),
        )

    policy = AutonomyPolicy(
        version=settings.policy_version,
        allow_r3=True,
        snapshot_max_age=settings.snapshot_max_age,
        evidence_max_age=settings.evidence_max_age,
        trusted_sources=tuple(sorted(settings.trusted_sources)),
        ceilings=ceilings,
    )

    async def no_operator_authentication(credential: str) -> Principal | None:
        return None

    authenticator = (
        bearer_operator_authenticator(settings.operator_tokens)
        if settings.operator_tokens
        else no_operator_authentication
    )
    return RepairHost(
        store=store,
        authority=authority,
        identities=settings.identities,
        policy=policy,
        verify_snapshot=verify_live_state,
        event_verifier=review_preflight,
        authenticate_operator=authenticator,
        operators=frozenset(settings.operator_tokens)
        or frozenset({settings.identities.human_approver}),
        trusted_sources=settings.trusted_sources,
        confirmation_runner=confirmation_runner,
        limits=settings.limits,
    )


@contextmanager
def host_runtime_context(
    settings: HostSettings | None = None,
    *,
    confirmation_runner: TrustedConfirmationRunner | None = None,
) -> Generator[RepairHost]:
    """Own database pools and yield a formally assembled RepairHost."""
    resolved = settings if settings is not None else HostSettings.from_env()
    with open_runtime_databases(resolved.database) as (_, sessions, clock_sessions):
        yield build_host_from_settings(
            resolved,
            sessions=sessions,
            clock_sessions=clock_sessions,
            confirmation_runner=confirmation_runner,
        )


def create_application(
    settings: HostSettings | None = None,
    *,
    sessions: sessionmaker[Session] | None = None,
    clock_sessions: sessionmaker[Session] | None = None,
    clock: RuntimeClock | None = None,
    confirmation_runner: TrustedConfirmationRunner | None = None,
) -> FastAPI:
    """Formal FastAPI application factory (`uvicorn agent.main:create_application --factory`).

    Owns database pool cleanup via FastAPI lifespan when pools are created here,
    attaches `RepairHost` to `app.state.repair_host`, mounts the authenticated
    human approval router, and preserves `/health/live` and `/health/ready`.
    """
    resolved = settings if settings is not None else HostSettings.from_env()
    resources = ExitStack()
    owned_pools = False
    if sessions is None:
        engine, sessions = create_database(resolved.database)
        resources.callback(engine.dispose)
        clock_engine, clock_sessions = create_clock_database(resolved.database)
        resources.callback(clock_engine.dispose)
        owned_pools = True
    elif clock_sessions is None:
        clock_sessions = sessions

    try:
        host = build_host_from_settings(
            resolved,
            sessions=sessions,
            clock_sessions=clock_sessions,
            clock=clock,
            confirmation_runner=confirmation_runner,
        )
    except Exception:
        resources.close()
        raise

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        try:
            yield
        finally:
            if owned_pools:
                resources.close()

    app = create_host_app(host, lifespan=lifespan)
    app.state.host_settings = resolved
    app.state.close_resources = resources.close
    return app
