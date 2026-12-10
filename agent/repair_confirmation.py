"""Host-owned Prepare/Confirmation flow. Neither stage executes the Repair."""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from uuid import UUID, uuid5

from pydantic import JsonValue

from agent.repair import (
    PrepareBlocker,
    RepairPreparation,
    RepairPrepareRequest,
    _apply_claim_gate,
    _check_prepare_source,
    _evaluate_repair,
    _prepare_from_report,
)
from gateway.executor import ToolExecutor, ToolOutcome
from runtime.authority import OperationAuthority
from runtime.confirmation_store import (
    TURN_SECONDS,
    ConfirmationRejected,
    ConfirmationStore,
    source_version,
)
from runtime.redaction import configured_secrets, redact
from runtime.repair_confirmation import (
    CONFIRMATION_OBSERVATION_SOURCE,
    AttestationProposal,
    ConfirmationBatch,
    ConfirmationObservation,
)
from runtime.result_store import RepairSource
from runtime.service import PostgresRuntime

CONFIRMATION_READ_TOOLS = frozenset(
    {
        "get_deployment_history",
        "get_service_health",
        "query_service_logs",
        "get_consumer_group_metrics",
        "list_active_alerts",
    }
)


@dataclass(frozen=True)
class ConfirmationRead:
    outcome: ToolOutcome
    artifact_ref: UUID | None


@dataclass(frozen=True)
class ConfirmationInput:
    batch: ConfirmationBatch
    source: RepairSource
    read_tool: Callable[[str, dict[str, JsonValue]], Awaitable[ConfirmationRead]]


async def run_confirmation_turn(
    store: PostgresRuntime,
    batch: ConfirmationBatch,
    *,
    gateway: ToolExecutor,
    investigate: Callable[
        [ConfirmationInput], Awaitable[Sequence[AttestationProposal]]
    ],
) -> None:
    """Enter exactly one host-driven turn with at most one scoped gateway attempt."""
    confirmation = ConfirmationStore(store)
    turn = await confirmation.start(batch.batch_id)
    active = True
    invoked = False
    spent = False
    expired = False
    observation: ConfirmationObservation | None = None

    def reserve() -> bool:
        nonlocal spent, expired
        if not active or spent:
            expired = True
            return False
        spent = True
        return True

    async def read_tool(name: str, arguments: dict[str, JsonValue]) -> ConfirmationRead:
        nonlocal invoked, expired, observation
        if not active or invoked:
            expired = True
            raise ConfirmationRejected("CONFIRMATION_TOOL_BUDGET_EXHAUSTED")
        invoked = True
        if name not in CONFIRMATION_READ_TOOLS:
            raise ConfirmationRejected("CONFIRMATION_TOOL_NOT_ALLOWED")
        # No expansion. Limit the read to the initial action-scoped service/group
        # even when a host-supplied Gateway has a wider catalog.
        service = source.action.required_state.get("service_id")
        group = source.action.required_state.get("consumer_group")
        if (
            name == "get_consumer_group_metrics"
            and (not group or arguments.get("group_id") != group)
        ) or (
            name != "get_consumer_group_metrics"
            and (not service or arguments.get("service_id") != service)
        ):
            raise ConfirmationRejected("CONFIRMATION_SCOPE_DENIED")
        outcome = await gateway.execute(name, arguments, reserve_attempt=reserve)
        response = outcome.response
        if response is None or outcome.producer_id is None:
            return ConfirmationRead(outcome, None)
        safe_payload = redact(response.payload, configured_secrets())
        safe_outcome = replace(
            outcome, response=response.model_copy(update={"payload": safe_payload})
        )
        observation = ConfirmationObservation(
            artifact_id=uuid5(turn.agent_execution_id, CONFIRMATION_OBSERVATION_SOURCE),
            tool_name=name,
            producer_id=outcome.producer_id,
            observed_at=response.observed_at,
            payload=safe_payload,
        )
        return ConfirmationRead(safe_outcome, observation.artifact_id)

    try:
        async with asyncio.timeout(TURN_SECONDS):
            source = await store.read_repair_source(
                task_id=batch.task_id,
                action_node_id=batch.action_node_id,
                execution_id=batch.execution_id,
            )
            if (
                not batch.digest_valid()
                or source_version(source) != batch.source_digest
            ):
                raise ConfirmationRejected("CONFIRMATION_SOURCE_CHANGED")
            submitted = await investigate(ConfirmationInput(batch, source, read_tool))
            active = False
            if expired:
                raise ConfirmationRejected("CONFIRMATION_TOOL_BUDGET_EXHAUSTED")
            await confirmation.submit(turn, submitted, observation=observation)
    except Exception as exc:
        reason = (
            str(exc)
            if isinstance(exc, ConfirmationRejected)
            else (
                "CONFIRMATION_TURN_TIMEOUT"
                if isinstance(exc, TimeoutError)
                else "CONFIRMATION_TURN_FAILED"
            )
        )
        await confirmation.fail(turn, reason)
        raise
    finally:
        active = False


async def revalidate_confirmed_repair(
    store: PostgresRuntime,
    authority: OperationAuthority,
    request: RepairPrepareRequest,
    *,
    batch_id: UUID,
    trusted_sources: frozenset[tuple[str, str]],
) -> RepairPreparation:
    confirmation = ConfirmationStore(store)
    # Apply the same hard gate to the current original report and evidence.
    result, evaluated, material = await _evaluate_repair(
        store, authority, request, trusted_sources=trusted_sources
    )
    if evaluated is not None and material is not None:
        _apply_claim_gate(result, evaluated, material)
    try:
        batch, current, attestations = await confirmation.inspect(batch_id)
    except ConfirmationRejected as exc:
        result.blockers.append(PrepareBlocker(code=str(exc)))
        return result
    if (
        batch.task_id != request.task_id
        or batch.action_node_id != request.action_node_id
        or batch.execution_id != request.investigation_execution_id
        or batch.report_artifact_id != request.report_artifact_id
        or batch.operation_fingerprint != result.authority.payload_hash
        or request.ledger_revision != current.ledger.revision
    ):
        result.blockers.append(PrepareBlocker(code="CONFIRMATION_BINDING_INVALID"))
        return result
    if evaluated != current:
        result.blockers.append(PrepareBlocker(code="CONFIRMATION_SOURCE_CHANGED"))
        return result
    if current.ledger.revision != batch.source_ledger_revision:
        # A certified confirmation transaction is the only permitted successor.
        # Re-run the immutable report/receipt gates at the adjudicated version,
        # with the current, validated item content and all current artifacts.
        if any(
            b.code not in {"CURRENT_INVESTIGATION_REPORT_REQUIRED"}
            for b in result.blockers
        ):
            return result
        latest_request = result.request
        result.blockers.clear()
        result.next_required_action = "INVESTIGATE_EVIDENCE"
        result.request = latest_request.model_copy(
            update={"ledger_revision": batch.source_ledger_revision}
        )
        pinned = current.model_copy(
            update={
                "ledger": current.ledger.model_copy(
                    update={"revision": batch.source_ledger_revision}
                )
            }
        )
        if _check_prepare_source(pinned, result):
            material = _prepare_from_report(pinned, result, trusted_sources)
            if material is not None:
                _apply_claim_gate(result, pinned, material)
        result.request = latest_request
    acknowledged = {
        a.finding_id
        for a in attestations
        if a.disposition == "ACKNOWLEDGED_RESIDUAL_RISK"
    }
    result.blockers = [
        blocker
        for blocker in result.blockers
        if blocker.classification == "HARD_BLOCK"
        or not blocker.finding_refs
        or not set(blocker.finding_refs) <= acknowledged
    ]
    if result.blockers:
        return result
    try:
        _, after, _ = await confirmation.inspect(batch_id)
    except ConfirmationRejected as exc:
        result.blockers.append(PrepareBlocker(code=str(exc)))
        return result
    if after != current:
        result.blockers.append(PrepareBlocker(code="CONFIRMATION_SOURCE_CHANGED"))
        return result
    result.preparation_result = "PREPARED"
    result.next_required_action = (
        "REQUEST_HUMAN_APPROVAL"
        if result.human_approval_required
        else "REQUEST_TECHNICAL_CONFIRMATION"
        if result.authority.required_authorization == "TECHNICAL_CONFIRMATION"
        else "REQUEST_AUTHORIZATION"
    )
    return result
