"""Capture the registered operation scope in one PostgreSQL MVCC snapshot."""

import hashlib
import json
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy import select, text
from sqlalchemy.orm import Session, sessionmaker

from runtime.authority import AuthorityDecision, ResourceIdentity
from runtime.clock import ClockUnsafe, RuntimeClock, Sample, postgres_utc
from runtime.database import same_database
from runtime.preflight_capture import (
    CaptureTime,
    ObservedOperation,
    PreflightCapture,
    ResourceCoverage,
    ResourceGeneration,
    ResourceState,
)
from sandbox.authority import ROLLBACK
from sandbox.diagnostic_canary import (
    CANARY_STATE,
    PAUSE_CANARY_COLLECTION,
    RESTORE_CANARY_COLLECTION,
    canary_state_allows_operation,
    read_canary,
)
from sandbox.events import (
    BROKER_PARTITION,
    DEPLOYMENT,
    OFFSET,
    PROCESS,
    PROJECT,
    coverage_rows,
)
from sandbox.models import (
    change_event_counter,
    consumer_offsets,
    deployments,
    operations,
    queue_partitions,
    sandbox_fixture,
    services,
)
from sandbox.operations import BusinessRequest, CanaryBusinessRequest
from sandbox.scenario import CONSUMER, GROUP, TOPIC
from sandbox.simulation import progress


class CaptureUnavailable(RuntimeError):
    """The trusted capture inputs cannot be established."""


def _healthy_utc(sample: Sample):
    if sample.health != "HEALTHY" or sample.utc is None:
        raise ClockUnsafe(sample)
    return sample.utc


def capture_preflight(
    sessions: sessionmaker[Session],
    clock: RuntimeClock,
    decision: AuthorityDecision,
    *,
    task_id: UUID,
) -> PreflightCapture:
    """Read the exact operation scope. Both Clock samples commit outside the observation transaction."""
    contract, target = decision.effect_contract, decision.target
    params, fingerprint = decision.normalized_parameters, decision.payload_hash
    target_key = (target.resource_type, target.resource_id) if target else None
    is_rollback = decision.operation == ROLLBACK and target_key == DEPLOYMENT[:2]
    is_canary = (
        decision.operation in (RESTORE_CANARY_COLLECTION, PAUSE_CANARY_COLLECTION)
        and target_key == CANARY_STATE[:2]
    )
    if (
        not same_database(sessions, clock.sessions)
        or not contract
        or not target
        or not params
        or not fingerprint
        or decision.access != "WRITE"
        or decision.disposition == "DENIED"
        or not (is_rollback or is_canary)
        or contract.operation != decision.operation
        or contract.target != target
    ):
        raise CaptureUnavailable(
            "A trusted operation decision and matching database are required"
        )

    resources = {effect.resource for effect in contract.effects} | {target}
    # Consumer lag is computed from the offset and its Broker partition watermark.
    if any((row.resource_type, row.resource_id) == OFFSET[:2] for row in resources):
        resources.add(
            ResourceIdentity(
                environment_id=target.environment_id,
                resource_type=BROKER_PARTITION[0],
                resource_id=BROKER_PARTITION[1],
            )
        )
    if any(row.environment_id != target.environment_id for row in resources):
        raise CaptureUnavailable("Cross-environment capture scope")
    needed = {(row.resource_type, row.resource_id): row for row in resources}

    required = {key: set() for key in needed}
    for effect in contract.effects:
        key = (effect.resource.resource_type, effect.resource.resource_id)
        required[key].update(field.name for field in effect.fields)

    start = clock.utc_sample()
    started_at = _healthy_utc(start)
    with sessions.begin() as session:
        session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        session.execute(text("SET TRANSACTION READ ONLY"))
        environment = session.execute(
            select(sandbox_fixture.c.environment_id)
        ).scalar_one()
        observed_at = postgres_utc(session)
        if environment != target.environment_id:
            raise CaptureUnavailable("Sandbox environment mismatch")
        states = []
        generations = []
        eligible = False
        for key in sorted(needed):
            resource = needed[key]
            if key == DEPLOYMENT[:2]:
                state, generation, eligible = _deployments(session, params)
            elif key == CANARY_STATE[:2]:
                state, generation = _resource_state(session, key)
                eligible = generation == params[
                    "expected_generation"
                ] and canary_state_allows_operation(
                    state["collection_enabled"],
                    state["pause_reason"],
                    decision.operation or "",
                )
            else:
                state, generation = _resource_state(session, key)
            observed_fields = set(state)
            if generation is not None:
                observed_fields.add("generation")
            if required[key] - observed_fields:
                raise CaptureUnavailable(
                    f"Missing registered state fields for {key[0]}:{key[1]}"
                )
            states.append(ResourceState(resource=resource, state=state))
            if generation is not None:
                generations.append(
                    ResourceGeneration(resource=resource, generation=generation)
                )

        event_cursor = session.execute(
            select(change_event_counter.c.last_sequence)
        ).scalar_one()
        coverage = _coverage(session, needed)
        observed_operations = read_operations(session, target, observed_at)
    end = clock.utc_sample()
    finished_at = _healthy_utc(end)
    if start.epoch != end.epoch:
        raise CaptureUnavailable("Clock epoch changed across capture")

    return PreflightCapture(
        capture_ref=uuid4(),
        task_id=task_id,
        environment_id=environment,
        operation_fingerprint=fingerprint,
        target=target,
        contract_id=contract.contract_id,
        contract_version=contract.version,
        resource_states=tuple(states),
        resource_generations=tuple(generations),
        deployment_eligible=eligible,
        event_cursor=event_cursor,
        observation_coverage=coverage,
        coverage_digest=_coverage_digest(coverage),
        relevant_operations=observed_operations,
        clock_sample_id=start.id,
        clock_end_sample_id=end.id,
        clock_epoch=start.epoch,
        capture_time=CaptureTime(
            started_at=started_at, mvcc_read_at=observed_at, finished_at=finished_at
        ),
    )


def _deployments(session, params):
    current = session.execute(
        select(
            services.c.generation,
            services.c.current_deployment_id,
            deployments.c.version,
            deployments.c.status,
        )
        .join(
            deployments, services.c.current_deployment_id == deployments.c.deployment_id
        )
        .where(services.c.service_id == CONSUMER)
    ).one()
    target = session.execute(
        select(
            deployments.c.deployment_id, deployments.c.version, deployments.c.status
        ).where(
            deployments.c.service_id == CONSUMER,
            deployments.c.deployment_id == "consumer-v1",
        )
    ).one()
    eligible = (
        current.current_deployment_id == "consumer-v2"
        and current.version == params["expected_current_version"]
        and current.generation == params["expected_generation"]
        and current.status == "ACTIVE"
        and target.status == "SUPERSEDED"
        and target.version == params["target_version"]
    )
    return (
        {
            "deployment_id": current.current_deployment_id,
            "version": current.version,
            "status": current.status,
            "rollback_deployment_id": target.deployment_id,
            "rollback_version": target.version,
            "rollback_status": target.status,
        },
        current.generation,
        eligible,
    )


def _resource_state(session, key):
    if key == CANARY_STATE[:2]:
        current = read_canary(session)
        if current is None:
            raise CaptureUnavailable("Canary is not provisioned")
        return {
            "collection_enabled": current.collection_enabled,
            "generation": current.generation,
            "pause_reason": current.pause_reason,
        }, current.generation
    if key in {PROCESS[:2], PROJECT[:2]}:
        row = session.execute(
            select(
                services.c.health, services.c.projection_offset, services.c.generation
            ).where(services.c.service_id == key[1])
        ).one()
        state = {"health": row.health}
        if key == PROJECT[:2]:
            if row.projection_offset is None:
                raise CaptureUnavailable("Missing Projection offset")
            state["projection_offset"] = row.projection_offset
        return state, row.generation
    partition = queue_partitions.c.topic == TOPIC, queue_partitions.c.partition == 0
    if key == BROKER_PARTITION[:2]:
        watermark = session.execute(
            select(queue_partitions.c.high_watermark).where(*partition)
        ).scalar_one()
        return {"watermark": watermark}, None
    if key == OFFSET[:2]:
        row = session.execute(
            select(
                consumer_offsets.c.committed_offset, queue_partitions.c.high_watermark
            )
            .join(
                queue_partitions,
                (queue_partitions.c.topic == consumer_offsets.c.topic)
                & (queue_partitions.c.partition == consumer_offsets.c.partition),
            )
            .where(
                *partition,
                consumer_offsets.c.consumer_group_id == GROUP,
                consumer_offsets.c.service_id == CONSUMER,
            )
        ).one()
        if row.committed_offset is None:
            raise CaptureUnavailable("Missing Consumer offset")
        return progress(row.committed_offset, row.high_watermark), None
    raise CaptureUnavailable(f"No state reader for {key[0]}:{key[1]}")


def _coverage(session, needed):
    rows = {
        (row["resource_type"], row["resource_id"]): row
        for row in coverage_rows(session, needed.keys())
    }
    return tuple(
        ResourceCoverage(
            resource=needed[key],
            coverage_status=rows[key]["coverage_status"],
            supported_event_types=tuple(sorted(rows[key]["supported_event_types"])),
            observation_source=rows[key]["observation_source"],
            last_event_sequence=rows[key]["last_event_sequence"],
        )
        if key in rows
        else ResourceCoverage(
            resource=needed[key],
            coverage_status="NOT_INSTRUMENTED",
            supported_event_types=(),
            observation_source="unregistered",
            last_event_sequence=None,
        )
        for key in sorted(needed)
    )


def _coverage_digest(rows):
    # The policy digest stays stable as the observed last_event_sequence advances.
    rules = [
        row.model_dump(mode="json", exclude={"last_event_sequence"}) for row in rows
    ]
    return hashlib.sha256(
        json.dumps(rules, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def read_operations(session, target, observed_at):
    rows = session.execute(
        select(
            operations.c.operation_id,
            operations.c.state,
            operations.c.payload_hash,
            operations.c.request,
            operations.c.accepted_at,
            operations.c.deadline,
        )
        .where(
            operations.c.request["environment_id"].astext == target.environment_id,
            operations.c.request["resource_id"].astext == target.resource_id,
            operations.c.request["action"].astext.in_(
                (RESTORE_CANARY_COLLECTION, PAUSE_CANARY_COLLECTION)
                if (target.resource_type, target.resource_id) == CANARY_STATE[:2]
                else (ROLLBACK,)
            ),
        )
        .order_by(operations.c.operation_id)
    ).all()
    for row in rows:
        try:
            model = (
                CanaryBusinessRequest
                if (target.resource_type, target.resource_id) == CANARY_STATE[:2]
                else BusinessRequest
            )
            request = model.model_validate(row.request)
        except ValidationError:
            raise CaptureUnavailable("Invalid recorded Operation request") from None
        if request.fingerprint() != row.payload_hash:
            raise CaptureUnavailable(
                "Operation fingerprint disagrees with its stored request"
            )
    return tuple(
        ObservedOperation(
            operation_id=row.operation_id,
            resource=target,
            payload_hash=row.payload_hash,
            stored_state=row.state,
            status="UNKNOWN"
            if row.state == "RESERVED" and row.deadline <= observed_at
            else row.state,
            accepted_at=row.accepted_at,
            deadline=row.deadline,
        )
        for row in rows
    )
