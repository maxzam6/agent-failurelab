"""Task-scoped permission routing and decisions on the existing Runtime transaction boundary."""

import asyncio
import json
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import NamedTuple, Protocol, overload
from uuid import UUID, uuid4, uuid5

from pydantic import AwareDatetime, TypeAdapter, ValidationError
from sqlalchemy import func, select
from sqlalchemy.exc import NoResultFound, SQLAlchemyError
from sqlalchemy.orm import Session

from runtime.authority import (
    AuthorityDecision,
    OperationAuthority,
    OperationProposal,
    Principal,
)
from runtime.clock import ClockUnsafe, Sample
from runtime.investigation_finding import (
    PROTOCOL,
    Attestation,
    EvidenceBinding,
    adjudicate,
)
from runtime.models import (
    ActionRow,
    ArtifactRow,
    PermissionEventRow,
    PermissionStateRow,
    PlanRow,
    ResultRow,
)
from runtime.permission_models import (
    Attempt,
    AttemptRecord,
    AutonomyPolicy,
    Ceiling,
    Challenge,
    ConfirmationIdentityBinding,
    Grant,
    InitialDemand,
    InvestigationRequest,
    Outcome,
    PermissionState,
    ProposalAuthorization,
    ProposalBinding,
    Result,
    Review,
    Scope,
    Snapshot,
    SnapshotInput,
)
from runtime.preflight_capture import PreflightCapture
from runtime.preflight_review import RECAPTURE, UNRESOLVED, EventReview
from runtime.read_receipt import (
    PROJECTION_VERSIONS,
    RECEIPT_EVENT,
    SCHEMA_V1,
    SERIALIZATION_V1,
    ReadReceipt,
    ReadReceiptResponse,
    ReceiptStatus,
    create_receipt,
    verify_projection,
)
from runtime.read_receipt import source_digest as _digest
from runtime.redaction import configured_secrets
from runtime.repair_confirmation import (
    ATTESTED_EVENT,
    BATCH_EVENT,
    TURN_EVENT,
    ConfirmationAttestation,
    ConfirmationBatch,
    ConfirmationTurn,
)
from runtime.service import PostgresRuntime

_CLOCK = TypeAdapter(AwareDatetime)
PREPARED_PROPOSAL_EVENT = "REPAIR_PROPOSAL_PREPARED"
CONFIRMATION_IDENTITY_EVENT = "CONFIRMATION_IDENTITY_BOUND"


@dataclass(frozen=True)
class ConfirmationExecutionContext:
    """Single-use, Runtime-minted capability binding one Confirmation Runner execution."""

    task_id: UUID
    action_node_id: UUID
    investigation_execution_id: UUID
    batch_id: UUID
    batch_digest: str
    operation_fingerprint: str
    source_ledger_revision: int
    principal: Principal
    _token: bytes


class EvidenceReader(Protocol):
    @overload
    async def __call__(self, artifact_id: UUID, /) -> dict: ...

    @overload
    async def __call__(
        self, artifact_id: UUID, /, *, tool_call_id: str
    ) -> ReadReceiptResponse: ...


Reviewer = Callable[[dict, EvidenceReader], Awaitable[object]]


class _InvestigationRoute(NamedTuple):
    context: dict
    artifact_ids: set[UUID]
    event_ids: set[UUID]


def _binding(decision: AuthorityDecision) -> str:
    return _digest(
        {
            "target": decision.target.model_dump(mode="json")
            if decision.target
            else None,
            "operation": decision.operation,
            "payload": decision.payload_hash,
            "contract": decision.effect_contract.model_dump(mode="json")
            if decision.effect_contract
            else None,
            "risk": decision.risk,
            "policy": decision.policy_version,
        }
    )


class _Transaction:
    def __init__(self, session, task, state, sample: Sample, actor):
        self.session: Session = session
        self.task: UUID = task
        self.state: PermissionState = state
        assert sample.utc is not None
        self.now = sample.utc
        self.clock_sample = sample
        self.actor: Principal = actor
        self.event_review: EventReview | None = None
        self.event_review_ref: UUID | None = None
        self.refresh: tuple[Snapshot, AuthorityDecision, UUID] | None = None

    def emit(self, kind, *, event_id=None, **data) -> UUID:
        event_id = event_id or uuid4()
        self.state.sequence += 1
        payload = {
            "actor": self.actor.model_dump(mode="json"),
            "boundary_version": self.state.boundary_version,
            **(
                {"event_review_ref": str(self.event_review_ref)}
                if self.event_review_ref
                else {}
            ),
            **data,
            "clock_sample_id": str(self.clock_sample.id),
        }
        self.session.add(
            PermissionEventRow(
                event_id=event_id,
                task_id=self.task,
                sequence=self.state.sequence,
                kind=kind,
                occurred_at=self.now,
                data=json.loads(json.dumps(payload, default=str, allow_nan=False)),
            )
        )
        return event_id

    def result(
        self, outcome: Outcome, reason: str, challenge: Challenge | None = None, **data
    ) -> Result:
        return Result(
            outcome=outcome,
            reason=reason,
            boundary_version=self.state.boundary_version,
            request_id=challenge.request_id if challenge else None,
            challenge_id=challenge.challenge_id if challenge else None,
            **data,
        )

    def deny(
        self, outcome: Outcome, reason: str, challenge: Challenge | None = None, **data
    ) -> Result:
        result = self.result(outcome, reason, challenge, **data)
        self.emit(
            "HUMAN_ESCALATED" if outcome == "HUMAN_ESCALATION" else "PERMISSION_DENIED",
            **result.model_dump(mode="json"),
        )
        return result

    def expire(self):
        for grant in self.state.grants.values():
            if (
                grant.status == "ACTIVE"
                and grant.clock_epoch != self.clock_sample.epoch
            ):
                self.state.boundary_version += 1
                grant.status = "REVOKED"
                self.emit(
                    "PERMISSION_REVOKED",
                    grant_id=grant.grant_id,
                    request_id=grant.request_id,
                    challenge_id=grant.challenge_id,
                    reason="CLOCK_EPOCH_CHANGED",
                )
            elif grant.status == "ACTIVE" and grant.expires_at <= self.now:
                self.state.boundary_version += 1
                grant.status = "EXPIRED"
                self.emit(
                    "PERMISSION_EXPIRED",
                    grant_id=grant.grant_id,
                    request_id=grant.request_id,
                    challenge_id=grant.challenge_id,
                )
        for challenge in self.state.challenges.values():
            if challenge.status != "FINAL" and challenge.expires_at <= self.now:
                challenge.status = "FINAL"
                challenge.result = self.result(
                    "REJECTED", "CHALLENGE_EXPIRED", challenge
                )
                self.emit(
                    "PERMISSION_EXPIRED",
                    request_id=challenge.request_id,
                    challenge_id=challenge.challenge_id,
                )

    def sync_permits(self) -> None:
        for permit in self.state.execution_permits.values():
            if permit.status != "ISSUED":
                continue
            grant = self.state.grants.get(permit.grant_id)
            if grant is None or grant.status in {"REVOKED", "EXHAUSTED"}:
                permit.status = "REVOKED"
            elif grant.status == "EXPIRED" or permit.expires_at <= self.now:
                permit.status = "EXPIRED"
            else:
                continue
            self.emit(
                f"EXECUTION_PERMIT_{permit.status}",
                permit_id=permit.permit_id,
                grant_id=permit.grant_id,
                proposal_id=permit.binding.proposal_id,
            )


class PermissionRuntime:
    """Host-owned controller. Methods are routed by the host, never exposed as LLM tools."""

    def __init__(
        self,
        runtime: PostgresRuntime,
        *,
        repair: OperationAuthority,
        investigator: Principal,
        policy: AutonomyPolicy,
        confirmation_agent: Principal | None = None,
        verify_snapshot: Callable[[Session, Snapshot], bool] | None = None,
        review_timeout: float = 45,
        require_capture: bool = True,
        event_verifier: Callable[
            [Session, PreflightCapture, AuthorityDecision, datetime], EventReview
        ]
        | None = None,
        finding_source: tuple[str, str] | None = None,
        verify_dependency: Callable[[Session, EvidenceBinding], bool] | None = None,
        recapture: Callable[[AuthorityDecision, Snapshot], Awaitable[SnapshotInput]]
        | None = None,
    ):
        if (
            repair.principal.role != "REPAIR_AGENT"
            or investigator.role != "INVESTIGATION_AGENT"
            or repair.principal.actor_id == investigator.actor_id
        ):
            raise ValueError(
                "Distinct trusted Repair and Investigation principals required"
            )
        self._runtime = runtime
        self._repair = repair
        self._investigator = investigator
        self._system = Principal(
            actor_id=runtime.actor_id,
            role="SYSTEM_SERVICE",
            environments=repair.principal.environments,
        )
        if confirmation_agent is not None:
            reserved_ids = {
                investigator.actor_id,
                repair.principal.actor_id,
                self._system.actor_id,
            }
            if (
                confirmation_agent.role != "INVESTIGATION_AGENT"
                or confirmation_agent.actor_id in reserved_ids
            ):
                raise ValueError(
                    "Distinct trusted confirmation agent principal required"
                )
        self._confirmation_agent = confirmation_agent
        self._active_confirmation_contexts: dict[
            tuple[UUID, UUID], ConfirmationExecutionContext
        ] = {}
        self._policy = policy.model_copy(deep=True)
        self._verify_snapshot = verify_snapshot
        if finding_source and (
            finding_source not in self._policy.trusted_sources
            or not require_capture
            or not verify_dependency
        ):
            raise ValueError(
                "Event findings require a trusted producer and consistent Capture"
            )
        self._finding_source = finding_source
        self._verify_dependency = verify_dependency
        config = self._policy.model_dump(mode="json")
        if finding_source:
            config["event_finding"] = [PROTOCOL, *finding_source]
        self._configuration_hash = _digest(config)
        self._review_timeout = review_timeout
        self._require_capture = require_capture
        self._event_verifier = event_verifier
        self._recapture = recapture

    async def _run(
        self,
        task_id,
        operation,
        *,
        actor=None,
        require_sample=False,
        run_transaction=None,
        before_clock: Callable[[Session, PermissionState], None] | None = None,
    ):
        def work(session):
            self._runtime._task(session, task_id, lock=True)
            row = session.get(PermissionStateRow, task_id)
            state = (
                PermissionState.model_validate_json(json.dumps(row.state))
                if row
                else PermissionState(
                    investigator=self._investigator,
                    repair=self._repair.principal,
                    confirmation_agent=self._confirmation_agent,
                    sequence=session.scalar(
                        select(func.max(PermissionEventRow.sequence)).where(
                            PermissionEventRow.task_id == task_id
                        )
                    )
                    or 0,
                )
            )
            if (
                state.investigator != self._investigator
                or state.repair != self._repair.principal
            ):
                raise PermissionError(
                    "Permission task is bound to different principals"
                )
            if self._confirmation_agent is not None:
                if state.confirmation_agent is None:
                    state.confirmation_agent = self._confirmation_agent
                elif state.confirmation_agent != self._confirmation_agent:
                    raise PermissionError(
                        "Permission task is bound to different confirmation principal"
                    )
            if before_clock is not None:
                before_clock(session, state)
            sample = self._runtime.clock.utc_sample()
            try:
                healthy = sample.health == "HEALTHY" and self._runtime.clock.guard(
                    session, sample
                )
            except ClockUnsafe as fault:
                sample, healthy = fault.sample, False
            if not healthy:
                if require_sample:
                    raise ClockUnsafe(sample)
                reason = (
                    "CLOCK_" + sample.health
                    if sample.health != "HEALTHY"
                    else "CLOCK_STATE_CHANGED"
                )
                result = Result(
                    outcome="REJECTED",
                    reason=reason,
                    boundary_version=state.boundary_version,
                    clock_sample_id=sample.id,
                )
                if sample.utc is not None:
                    tx = _Transaction(
                        session, task_id, state, sample, actor or self._system
                    )
                    tx.emit("PERMISSION_DENIED", **result.model_dump(mode="json"))
                    if row:
                        row.state = state.model_dump(mode="json")
                    else:
                        session.add(
                            PermissionStateRow(
                                task_id=task_id, state=state.model_dump(mode="json")
                            )
                        )
                return result, None
            tx = _Transaction(session, task_id, state, sample, actor or self._system)
            tx.expire()
            tx.sync_permits()
            result = operation(tx)
            tx.sync_permits()
            if tx.event_review_ref:
                if isinstance(result, Result):
                    outcome, reason, request_id = (
                        result.outcome,
                        result.reason,
                        result.request_id,
                    )
                elif isinstance(result, (dict, ReadReceiptResponse)):
                    outcome, reason, request_id = "EVIDENCE_READ", None, None
                elif isinstance(result, _InvestigationRoute):
                    outcome, reason, request_id = "INVESTIGATION_ROUTED", None, None
                else:
                    raise TypeError("Unsupported preflight event decision result")
                tx.emit(
                    "PREFLIGHT_EVENT_DECISION",
                    outcome=outcome,
                    reason=reason,
                    request_id=request_id,
                )
            payload = state.model_dump(mode="json")
            if row is None:
                session.add(PermissionStateRow(task_id=task_id, state=payload))
            else:
                row.state = payload
            # _run returns only after the database transaction commits.
            return result, tx.refresh

        result, refresh = await (run_transaction or self._runtime._run)(work)
        if (
            isinstance(result, Result)
            and result.reason == RECAPTURE
            and refresh
            and self._recapture
        ):
            return await self._refresh_capture(task_id, result, *refresh)
        return result

    async def _refresh_capture(self, task_id, result, previous, decision, review_ref):
        assert self._recapture and previous.capture
        try:
            async with asyncio.timeout(self._review_timeout):
                value = await self._recapture(decision, previous)
            fresh = await self.publish_snapshot(
                task_id, value, replaced=(previous.snapshot_id, review_ref)
            )
        except (ValueError, RuntimeError, TimeoutError, SQLAlchemyError):
            return await self._run(
                task_id,
                lambda tx: self._recapture_result(
                    tx, result, previous, review_ref, None
                ),
            )
        return await self._run(
            task_id,
            lambda tx: self._recapture_result(tx, result, previous, review_ref, fresh),
        )

    @staticmethod
    def _recapture_result(tx, result, previous, review_ref, fresh):
        assert previous.capture
        capture = fresh.capture if fresh else None
        if capture is None:
            reason = "PREFLIGHT_RECAPTURE_FAILED"
        elif (
            not tx.state.snapshot or tx.state.snapshot.snapshot_id != fresh.snapshot_id
        ):
            reason = "PREFLIGHT_RECAPTURE_SUPERSEDED"
        elif capture.operation_fingerprint == tx.state.reinvestigate_fingerprint:
            reason = "PREFLIGHT_PROPOSAL_REINVESTIGATION_REQUIRED"
        elif not capture.deployment_eligible:
            reason = "PREFLIGHT_PROPOSAL_STALE"
        elif capture.unresolved_operations:
            reason = "PREFLIGHT_OPERATION_UNRESOLVED"
        elif any(
            row.coverage_status != "COMPLETE_WITHIN_CONTRACT"
            for row in capture.observation_coverage
        ):
            reason = "PREFLIGHT_COVERAGE_INCOMPLETE"
        else:
            reason = "PREFLIGHT_RECAPTURED_REAUTHORIZE"
        tx.emit(
            "PREFLIGHT_RECAPTURE_RESULT",
            event_review_ref=review_ref,
            previous_capture_ref=previous.capture.capture_ref,
            request_id=result.request_id,
            challenge_id=result.challenge_id,
            capture_ref=capture.capture_ref if capture else None,
            snapshot_id=fresh.snapshot_id if fresh else None,
            reason=reason,
            outcome="NEED_MORE_EVIDENCE",
        )
        final = result.model_copy(update={"reason": reason})
        if result.request_id and result.request_id in tx.state.challenges:
            tx.state.challenges[result.request_id].result = final
        return final

    async def publish_snapshot(
        self,
        task_id: UUID,
        value: SnapshotInput,
        *,
        replaced: tuple[UUID, UUID] | None = None,
    ) -> Snapshot:
        """Trusted preflight publisher. Its assertion must reflect an independently read environment."""

        def work(tx):
            if value.environment_id not in self._system.environments:
                raise PermissionError("Snapshot outside trusted environment")
            initial = tx.state.initial
            if initial and initial.target_environment != value.environment_id:
                raise PermissionError("Snapshot outside task environment")
            previous = tx.state.snapshot
            if replaced and (
                previous is None
                or previous.snapshot_id != replaced[0]
                or not previous.capture
                or tx.state.invalidated_snapshot_id != previous.snapshot_id
                or not value.capture
                or value.capture.operation_fingerprint
                != previous.capture.operation_fingerprint
            ):
                raise ValueError("PREFLIGHT_CAPTURE_REPLACEMENT_MISMATCH")
            self._validate_capture(tx, value)
            snapshot = Snapshot(
                **value.model_dump(),
                snapshot_id=uuid4(),
                recorded_at=tx.now,
                clock_epoch=tx.clock_sample.epoch,
            )
            tx.state.snapshot = snapshot
            tx.state.invalidated_snapshot_id = None
            tx.state.finding_attestation = None
            tx.emit(
                "PREFLIGHT_RECORDED",
                snapshot_id=snapshot.snapshot_id,
                reference=snapshot.reference,
                **(
                    {
                        "previous_capture_ref": previous.capture.capture_ref,
                        "event_review_ref": replaced[1],
                    }
                    if replaced and previous and previous.capture
                    else {}
                ),
                **(
                    {
                        "capture_ref": snapshot.capture.capture_ref,
                        "capture_artifact_id": snapshot.capture_artifact_id,
                        "captured_at": snapshot.capture.capture_time.mvcc_read_at.isoformat(),
                        "capture_schema_version": snapshot.capture.capture_schema_version,
                    }
                    if snapshot.capture
                    else {}
                ),
            )
            return snapshot

        return await self._run(task_id, work, require_sample=True)

    async def ensure_capture_snapshot(
        self,
        task_id: UUID,
        value: SnapshotInput,
    ) -> Snapshot:
        """Idempotently ensure the active permission snapshot matches the verified Capture."""

        def work(tx: _Transaction) -> Snapshot:
            if value.environment_id not in self._system.environments:
                raise PermissionError("Snapshot outside trusted environment")
            initial = tx.state.initial
            if initial and initial.target_environment != value.environment_id:
                raise PermissionError("Snapshot outside task environment")
            current = tx.state.snapshot
            if (
                current is not None
                and value.capture is not None
                and current.capture is not None
                and tx.state.invalidated_snapshot_id != current.snapshot_id
                and current.capture == value.capture
                and current.capture_artifact_id == value.capture_artifact_id
                and current.environment_id == value.environment_id
                and current.preflight_fingerprints == value.preflight_fingerprints
                and current.recoverable == value.recoverable
                and current.pending_operations == value.pending_operations
                and current.clock_epoch == tx.clock_sample.epoch
                and current.capture.capture_time.finished_at <= tx.now
                and tx.now - current.capture.capture_time.mvcc_read_at
                <= timedelta(seconds=self._policy.snapshot_max_age)
            ):
                return current
            self._validate_capture(tx, value)
            snapshot = Snapshot(
                **value.model_dump(),
                snapshot_id=uuid4(),
                recorded_at=tx.now,
                clock_epoch=tx.clock_sample.epoch,
            )
            tx.state.snapshot = snapshot
            tx.state.invalidated_snapshot_id = None
            tx.state.finding_attestation = None
            tx.emit(
                "PREFLIGHT_RECORDED",
                snapshot_id=snapshot.snapshot_id,
                reference=snapshot.reference,
                **(
                    {
                        "capture_ref": snapshot.capture.capture_ref,
                        "capture_artifact_id": snapshot.capture_artifact_id,
                        "captured_at": snapshot.capture.capture_time.mvcc_read_at.isoformat(),
                        "capture_schema_version": snapshot.capture.capture_schema_version,
                    }
                    if snapshot.capture
                    else {}
                ),
            )
            return snapshot

        return await self._run(task_id, work, require_sample=True)

    async def open_confirmation_context(
        self,
        task_id: UUID,
        batch_id: UUID,
        *,
        principal: Principal,
    ) -> ConfirmationExecutionContext:
        """Mint a single-use Runtime capability for one trusted Confirmation Runner turn."""
        if self._confirmation_agent is None or principal != self._confirmation_agent:
            raise PermissionError("TRUSTED_CONFIRMATION_PRINCIPAL_REQUIRED")

        def work(tx: _Transaction) -> ConfirmationExecutionContext:
            if tx.state.confirmation_agent != principal:
                raise PermissionError(
                    "Confirmation principal does not match task state"
                )
            batch_row = tx.session.get(PermissionEventRow, batch_id)
            if (
                batch_row is None
                or batch_row.kind != BATCH_EVENT
                or batch_row.task_id != task_id
            ):
                raise ValueError("CONFIRMATION_BATCH_NOT_FOUND")
            try:
                batch = ConfirmationBatch.model_validate(batch_row.data.get("batch"))
            except ValidationError as exc:
                raise ValueError("CONFIRMATION_BATCH_INVALID") from exc
            if (
                batch.task_id != task_id
                or batch.batch_id != batch_id
                or not batch.digest_valid()
            ):
                raise ValueError("CONFIRMATION_BATCH_INVALID")
            if any(
                tx.session.get(PermissionEventRow, event_id) is not None
                for event_id in (
                    uuid5(batch_id, TURN_EVENT),
                    uuid5(batch_id, ATTESTED_EVENT),
                    uuid5(batch_id, CONFIRMATION_IDENTITY_EVENT),
                )
            ):
                raise ValueError("CONFIRMATION_TURN_ALREADY_STARTED")
            key = (task_id, batch_id)
            if key in self._active_confirmation_contexts:
                raise ValueError("CONFIRMATION_CONTEXT_ALREADY_OPEN")
            ctx = ConfirmationExecutionContext(
                task_id=task_id,
                action_node_id=batch.action_node_id,
                investigation_execution_id=batch.execution_id,
                batch_id=batch.batch_id,
                batch_digest=batch.batch_digest,
                operation_fingerprint=batch.operation_fingerprint,
                source_ledger_revision=batch.source_ledger_revision,
                principal=principal,
                _token=secrets.token_bytes(32),
            )
            self._active_confirmation_contexts[key] = ctx
            return ctx

        return await self._run(task_id, work, actor=self._system, require_sample=True)

    def close_confirmation_context(self, context: ConfirmationExecutionContext) -> None:
        """Release an unconsumed confirmation capability context on failure or completion."""
        key = (context.task_id, context.batch_id)
        active = self._active_confirmation_contexts.get(key)
        if active is not None and secrets.compare_digest(active._token, context._token):
            self._active_confirmation_contexts.pop(key, None)

    async def bind_confirmation_turn(
        self,
        task_id: UUID,
        batch_id: UUID,
        *,
        execution_context: ConfirmationExecutionContext,
    ) -> ConfirmationIdentityBinding:
        """Host-only transactional binding of a Plan B confirmation turn via Runtime context."""
        if not isinstance(execution_context, ConfirmationExecutionContext):
            raise PermissionError("CONFIRMATION_EXECUTION_CONTEXT_REQUIRED")
        key = (task_id, batch_id)
        active = self._active_confirmation_contexts.get(key)
        if (
            active is None
            or not secrets.compare_digest(active._token, execution_context._token)
            or execution_context.task_id != task_id
            or execution_context.batch_id != batch_id
            or self._confirmation_agent is None
            or execution_context.principal != self._confirmation_agent
        ):
            raise PermissionError("CONFIRMATION_EXECUTION_CONTEXT_INVALID")
        confirmation_agent = execution_context.principal

        def work(tx: _Transaction) -> ConfirmationIdentityBinding:
            if tx.state.confirmation_agent != confirmation_agent:
                raise PermissionError(
                    "Confirmation principal does not match task state"
                )
            batch_row = tx.session.get(PermissionEventRow, batch_id)
            turn_event_id = uuid5(batch_id, TURN_EVENT)
            attested_event_id = uuid5(batch_id, ATTESTED_EVENT)
            turn_row = tx.session.get(PermissionEventRow, turn_event_id)
            attested_row = tx.session.get(PermissionEventRow, attested_event_id)
            if (
                batch_row is None
                or batch_row.kind != BATCH_EVENT
                or batch_row.task_id != task_id
                or turn_row is None
                or turn_row.kind != TURN_EVENT
                or turn_row.task_id != task_id
                or attested_row is None
                or attested_row.kind != ATTESTED_EVENT
                or attested_row.task_id != task_id
            ):
                raise ValueError("CONFIRMATION_TURN_NOT_FOUND")
            try:
                batch = ConfirmationBatch.model_validate(batch_row.data.get("batch"))
                turn = ConfirmationTurn.model_validate(turn_row.data.get("turn"))
                raw_attestations = attested_row.data.get("attestations")
                if not isinstance(raw_attestations, list):
                    raise ValueError(  # noqa: TRY004
                        "CONFIRMATION_ATTESTATION_INVALID"
                    )
                attestations = tuple(
                    ConfirmationAttestation.model_validate(entry)
                    for entry in raw_attestations
                )
            except ValidationError as exc:
                raise ValueError("CONFIRMATION_AUDIT_INVALID") from exc
            current_rev = attested_row.data.get("current_ledger_revision")
            if (
                batch.task_id != task_id
                or batch.batch_id != batch_id
                or batch.action_node_id != execution_context.action_node_id
                or batch.execution_id != execution_context.investigation_execution_id
                or batch.batch_digest != execution_context.batch_digest
                or batch.operation_fingerprint
                != execution_context.operation_fingerprint
                or batch.source_ledger_revision
                != execution_context.source_ledger_revision
                or not batch.digest_valid()
                or attested_row.data.get("batch_digest") != batch.batch_digest
                or turn.batch_id != batch_id
                or turn.actor_id != self._runtime.actor_id
                or turn.agent_execution_id == batch.execution_id
                or type(current_rev) is not int
                or current_rev < batch.source_ledger_revision
                or len(attestations) != len(batch.items)
                or any(
                    not entry.digest_valid()
                    or entry.batch_id != batch_id
                    or entry.agent_execution_id != turn.agent_execution_id
                    or entry.operation_fingerprint != batch.operation_fingerprint
                    or entry.source_ledger_revision != batch.source_ledger_revision
                    or entry.current_ledger_revision != current_rev
                    for entry in attestations
                )
            ):
                raise ValueError("CONFIRMATION_IDENTITY_AUDIT_MISMATCH")
            # Reject if agent_execution_id collides with any real investigation execution.
            if tx.session.get(ResultRow, turn.agent_execution_id) is not None:
                raise ValueError("CONFIRMATION_EXECUTION_ID_FORGED")
            # Reject cross-task or cross-batch reuse of the same confirmation agent_execution_id.
            reused = tx.session.scalar(
                select(PermissionEventRow.event_id)
                .where(
                    PermissionEventRow.kind == CONFIRMATION_IDENTITY_EVENT,
                    PermissionEventRow.data["binding"]["agent_execution_id"].astext
                    == str(turn.agent_execution_id),
                    PermissionEventRow.data["binding"]["batch_id"].astext
                    != str(batch_id),
                )
                .limit(1)
            )
            if reused is not None:
                raise ValueError("CONFIRMATION_EXECUTION_ID_REUSED")
            binding_id = uuid5(batch_id, CONFIRMATION_IDENTITY_EVENT)
            existing_row = tx.session.get(PermissionEventRow, binding_id)
            if existing_row is not None:
                if existing_row.kind != CONFIRMATION_IDENTITY_EVENT:
                    raise ValueError("CONFIRMATION_IDENTITY_CONFLICT")
                existing = ConfirmationIdentityBinding.model_validate_json(
                    json.dumps(existing_row.data.get("binding"))
                )
                if (
                    not existing.digest_valid()
                    or existing.task_id != task_id
                    or existing.action_node_id != batch.action_node_id
                    or existing.investigation_execution_id != batch.execution_id
                    or existing.batch_id != batch_id
                    or existing.batch_digest != batch.batch_digest
                    or existing.turn_event_id != turn_event_id
                    or existing.attestation_event_id != attested_event_id
                    or existing.agent_execution_id != turn.agent_execution_id
                    or existing.runtime_actor_id != self._runtime.actor_id
                    or existing.investigator_actor_id != self._investigator.actor_id
                    or existing.confirmation_agent != confirmation_agent
                    or existing.operation_fingerprint != batch.operation_fingerprint
                    or existing.source_ledger_revision != batch.source_ledger_revision
                    or existing.current_ledger_revision != current_rev
                ):
                    raise ValueError("CONFIRMATION_IDENTITY_CONFLICT")
                tx.state.confirmation_bindings[batch_id] = existing
                return existing
            provisional = ConfirmationIdentityBinding(
                binding_id=binding_id,
                task_id=task_id,
                action_node_id=batch.action_node_id,
                investigation_execution_id=batch.execution_id,
                batch_id=batch_id,
                batch_digest=batch.batch_digest,
                turn_event_id=turn_event_id,
                attestation_event_id=attested_event_id,
                agent_execution_id=turn.agent_execution_id,
                runtime_actor_id=self._runtime.actor_id,
                investigator_actor_id=self._investigator.actor_id,
                confirmation_agent=confirmation_agent,
                operation_fingerprint=batch.operation_fingerprint,
                source_ledger_revision=batch.source_ledger_revision,
                current_ledger_revision=current_rev,
                bound_at=tx.now,
                binding_digest="0" * 64,
            )
            binding = provisional.model_copy(
                update={
                    "binding_digest": _digest(
                        provisional.model_dump(mode="json", exclude={"binding_digest"})
                    )
                }
            )
            tx.state.confirmation_bindings[batch_id] = binding
            tx.emit(
                CONFIRMATION_IDENTITY_EVENT,
                event_id=binding_id,
                binding=binding.model_dump(mode="json"),
            )
            return binding

        try:
            return await self._run(
                task_id, work, actor=self._system, require_sample=True
            )
        finally:
            self.close_confirmation_context(execution_context)

    def _validate_capture(self, tx: _Transaction, value: SnapshotInput) -> None:
        capture = value.capture
        if capture is None:
            current = tx.state.snapshot
            if (
                self._require_capture
                or value.capture_artifact_id
                or (current and current.capture is not None)
            ):
                raise ValueError("PREFLIGHT_CAPTURE_REQUIRED")
            return
        if (
            capture.task_id != tx.task
            or capture.environment_id != value.environment_id
            or capture.target.environment_id != value.environment_id
            or set(value.pending_operations) != set(capture.unresolved_operations)
            or set(value.preflight_fingerprints) - {capture.operation_fingerprint}
            or bool(value.preflight_fingerprints)
            and not capture.deployment_eligible
            or value.recoverable
            and not capture.deployment_eligible
        ):
            raise ValueError("PREFLIGHT_CAPTURE_BINDING_MISMATCH")
        if (
            capture.clock_epoch != tx.clock_sample.epoch
            or capture.capture_time.finished_at > tx.now
            or tx.now - capture.capture_time.mvcc_read_at
            > timedelta(seconds=self._policy.snapshot_max_age)
        ):
            raise ValueError("PREFLIGHT_CAPTURE_STALE")
        existing = tx.session.scalar(
            select(PermissionEventRow.event_id)
            .where(
                PermissionEventRow.task_id == tx.task,
                PermissionEventRow.kind == "PREFLIGHT_RECORDED",
                PermissionEventRow.data["capture_ref"].astext
                == str(capture.capture_ref),
            )
            .limit(1)
        )
        if existing is not None:
            raise ValueError("PREFLIGHT_CAPTURE_ALREADY_PUBLISHED")
        if value.capture_artifact_id is None:
            raise ValueError("PREFLIGHT_CAPTURE_ARTIFACT_REQUIRED")
        artifact = tx.session.scalar(
            self._artifact_query(tx.task).where(
                ArtifactRow.artifact_id == value.capture_artifact_id
            )
        )
        if (
            artifact is None
            or not self._is_trusted_artifact(artifact)
            or not isinstance(artifact.content, dict)
            or artifact.content.get("preflight_capture")
            != capture.model_dump(mode="json")
        ):
            raise ValueError("PREFLIGHT_CAPTURE_ARTIFACT_MISMATCH")

    def _ceiling(self, decision: AuthorityDecision) -> Ceiling | None:
        for scope in self._policy.ceilings:
            ceiling = self._repair.assess(scope.proposal)
            if decision.payload_hash and _binding(ceiling) == _binding(decision):
                return scope
        return None

    def _gate(
        self,
        tx: _Transaction,
        decision: AuthorityDecision,
        *,
        human_approved: bool = False,
    ) -> tuple[Outcome, str] | None:
        if (
            decision.disposition == "DENIED"
            or decision.access != "WRITE"
            or not decision.effect_contract
        ):
            return "REJECTED", "HARD_POLICY_DENIED"
        if (
            tx.state.initial
            and decision.target
            and decision.target.environment_id != tx.state.initial.target_environment
        ):
            return "REJECTED", "TASK_ENVIRONMENT_MISMATCH"
        if tx.state.initial:
            plan = tx.session.get(PlanRow, tx.state.initial.repair_plan_id)
            if plan is None or plan.task_id != tx.task or plan.status != "ACTIVE":
                return "REJECTED", "REPAIR_PLAN_NO_LONGER_ACTIVE"
        ceiling = self._ceiling(decision)
        if ceiling is None:
            return "REJECTED", "HARD_CEILING_EXCEEDED"
        if decision.required_authorization == "HUMAN_APPROVAL" and not human_approved:
            prepared = tx.session.scalar(
                select(PermissionEventRow.event_id)
                .where(
                    PermissionEventRow.task_id == tx.task,
                    PermissionEventRow.kind == PREPARED_PROPOSAL_EVENT,
                )
                .limit(1)
            )
            if prepared:
                return "HUMAN_ESCALATION", "PREPARED_PROPOSAL_REQUIRES_HUMAN_APPROVAL"
        requires_human = (
            decision.risk == "R3" and not self._policy.allow_r3 and not human_approved
        )
        if decision.risk > ceiling.max_risk or (
            requires_human and not self._finding_source
        ):
            return "HUMAN_ESCALATION", "AUTONOMY_RISK_CEILING"
        if not decision.effect_contract.reversible and not ceiling.allow_irreversible:
            return "HUMAN_ESCALATION", "IRREVERSIBLE_NOT_DELEGATED"
        if tx.state.reinvestigate_fingerprint and (
            decision.payload_hash == tx.state.reinvestigate_fingerprint
        ):
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_PROPOSAL_REINVESTIGATION_REQUIRED"
        snapshot = tx.state.snapshot
        capture = snapshot.capture if snapshot else None
        if (
            self._require_capture
            and capture is None
            or not snapshot
            or not decision.target
            or snapshot.environment_id != decision.target.environment_id
            or snapshot.clock_epoch != tx.clock_sample.epoch
            or snapshot.recorded_at > tx.now
            or (
                tx.now
                - (
                    capture.capture_time.mvcc_read_at
                    if capture
                    else snapshot.recorded_at
                )
                > timedelta(seconds=self._policy.snapshot_max_age)
            )
            or decision.payload_hash not in snapshot.preflight_fingerprints
            or capture is not None
            and (
                capture.operation_fingerprint != decision.payload_hash
                or capture.target != decision.target
                or capture.contract_id != decision.effect_contract.contract_id
                or capture.contract_version != decision.effect_contract.version
            )
        ):
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_REQUIRED"
        if tx.state.invalidated_snapshot_id == snapshot.snapshot_id:
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_CAPTURE_INVALIDATED"
        issue = None
        if capture:
            issue = self._recheck_events(tx, snapshot, capture, decision)
            if issue and not (self._finding_source and issue[1] == UNRESOLVED):
                return issue
        if (
            snapshot.conflicts
            or snapshot.pending_operations
            or not snapshot.recoverable
        ):
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_CONFLICT_OR_UNRECOVERABLE"
        if self._verify_snapshot is None:
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_VALIDATOR_UNAVAILABLE"
        if not self._verify_snapshot(tx.session, snapshot):
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_STATE_CHANGED"
        if issue:
            return issue
        if requires_human:
            return "HUMAN_ESCALATION", "AUTONOMY_RISK_CEILING"
        return None

    def _recheck_events(self, tx, snapshot, capture, decision):
        tx.event_review_ref = None
        read = None
        if self._event_verifier:
            try:
                with tx.session.begin_nested():
                    read = self._event_verifier(tx.session, capture, decision, tx.now)
            except (SQLAlchemyError, ValueError, RuntimeError):
                read = EventReview(
                    start_cursor=capture.event_cursor,
                    reason="PREFLIGHT_OBSERVATION_UNAVAILABLE",
                    read_failure="STATE_READ_FAILED",
                )
        if read is None:
            read = EventReview(
                start_cursor=capture.event_cursor,
                reason="PREFLIGHT_EVENT_VALIDATOR_UNAVAILABLE",
                read_failure="VALIDATOR_UNAVAILABLE",
            )
        tx.event_review = read
        tx.event_review_ref = tx.emit(
            "PREFLIGHT_EVENT_REVIEW",
            capture_ref=capture.capture_ref,
            snapshot_id=snapshot.snapshot_id,
            operation_fingerprint=decision.payload_hash,
            review=read.model_dump(mode="json"),
        )
        if not read.complete and read.reason == "PREFLIGHT_EVENT_REVIEW_PASSED":
            return "NEED_MORE_EVIDENCE", "PREFLIGHT_EVENT_WINDOW_INCOMPLETE"
        if read.reason == RECAPTURE:
            self._invalidate_capture(tx, snapshot, capture, decision)
        if (
            self._finding_source
            and read.reason == UNRESOLVED
            and self._accepted_window(tx, snapshot, read, decision)
        ):
            return None
        if read.reason != "PREFLIGHT_EVENT_REVIEW_PASSED":
            return "NEED_MORE_EVIDENCE", read.reason
        return None

    @staticmethod
    def _invalidate_capture(tx, snapshot, capture, decision):
        tx.state.invalidated_snapshot_id = snapshot.snapshot_id
        tx.state.finding_attestation = None
        for grant in tx.state.grants.values():
            if grant.status == "ACTIVE" and (
                grant.snapshot_id == snapshot.snapshot_id
                or grant.snapshot_id is None
                and grant.fingerprint == capture.operation_fingerprint
            ):
                grant.status = "REVOKED"
                tx.state.boundary_version += 1
                tx.emit(
                    "PERMISSION_REVOKED",
                    grant_id=grant.grant_id,
                    reason="PREFLIGHT_CAPTURE_INVALIDATED",
                )
        tx.refresh = snapshot, decision, tx.event_review_ref

    def _finding_material(self, tx, window):
        snapshot = tx.state.snapshot
        assert snapshot and snapshot.capture and self._finding_source
        capture = snapshot.capture
        labels = [c for c in window.classifications if c.classification == "UNKNOWN"]
        unknown = {c.event_id for c in labels}
        events = {
            event.event_id: event
            for event in window.events
            if event.event_id in unknown
        }
        if (
            not window.complete
            or window.read_failure
            or window.reason != UNRESOLVED
            or window.upper_cursor is None
            or window.start_cursor != capture.event_cursor
            or window.coverage_digest != capture.coverage_digest
            or window.coverage is None
            or any(
                row.coverage_status != "COMPLETE_WITHIN_CONTRACT"
                for row in window.coverage
            )
            or window.operations is None
            or any(row.status in {"RESERVED", "UNKNOWN"} for row in window.operations)
            or window.live_generation != capture.target_generation
            or len(events) != len(unknown)
            or not 1 <= len(unknown) <= 2
            or any(c.reason != "UNREGISTERED_RESOURCE_TYPE_OR_PRODUCER" for c in labels)
        ):
            raise ValueError("ADJUDICATION_WINDOW_INELIGIBLE")
        registered = {
            (rule.resource.resource_type, rule.resource.resource_id)
            for rule in window.rules
            if rule.watched_fields
        }
        for event in events.values():
            fields = {
                name
                for name in event.before_state.keys() & event.after_state.keys()
                if _digest(event.before_state[name]) != _digest(event.after_state[name])
            }
            if (
                (event.resource_type, event.resource_id) in registered
                or event.before_state.keys() != event.after_state.keys()
                or not fields
                or sorted(fields) != sorted(event.changed_fields)
            ):
                raise ValueError("ADJUDICATION_EVENT_OUTSIDE_PROOF_POLICY")
        payload = ArtifactRow.content["event_finding"]
        rows = tx.session.scalars(
            self._artifact_query(tx.task)
            .where(
                ArtifactRow.producer_id == self._finding_source[0],
                ArtifactRow.source == self._finding_source[1],
                payload["capture_ref"].astext == str(capture.capture_ref),
                payload["event_id"].astext.in_([str(ref) for ref in events]),
                payload["upper_cursor"].astext == str(window.upper_cursor),
            )
            .order_by(ArtifactRow.artifact_id)
            .limit(7)
        ).all()
        if len(rows) > 6:
            raise ValueError("ADJUDICATION_MAX_ARTIFACTS_EXCEEDED")
        refs = {row.artifact_id for row in rows}
        if refs.intersection(snapshot.revoked_evidence) or any(
            self._is_trusted_artifact(row)
            for row in tx.session.scalars(
                self._artifact_query(tx.task).where(
                    ArtifactRow.supersedes_artifact_id.in_(refs)
                )
            )
        ):
            raise ValueError("ADJUDICATION_ARTIFACT_REVOKED")
        artifacts, digests = {}, {}
        for row in rows:
            evidence = EvidenceBinding.model_validate(row.content["event_finding"])
            raw = events[evidence.event_id].model_dump(mode="json")
            if (
                not self._is_trusted_artifact(row)
                or evidence.task_id != tx.task
                or evidence.environment_id != snapshot.environment_id
                or evidence.operation_fingerprint != capture.operation_fingerprint
                or evidence.start_cursor != window.start_cursor
                or evidence.event_digest != _digest(raw)
                or not events[evidence.event_id].occurred_at
                <= evidence.observed_at
                <= row.created_at
                <= tx.now
                or tx.now - evidence.observed_at
                > timedelta(seconds=self._policy.evidence_max_age)
                or evidence.source_type == "EVENT"
                and evidence.fact != raw
                or evidence.source_type == "DEPENDENCY"
                and (
                    not self._verify_dependency
                    or not self._verify_dependency(tx.session, evidence)
                )
            ):
                raise ValueError("ADJUDICATION_ARTIFACT_BINDING_INVALID")
            artifacts[row.artifact_id] = evidence
            digests[row.artifact_id] = _digest(row.content)
        return artifacts, digests

    def _accepted_window(self, tx, snapshot, read, authority):
        accepted = tx.state.finding_attestation
        if (
            not accepted
            or accepted.snapshot_id != snapshot.snapshot_id
            or accepted.window_hash != _digest(read.model_dump(mode="json"))
        ):
            return False
        decision = tx.session.get(PermissionEventRow, accepted.decision_ref)
        if not decision or (
            decision.task_id != tx.task
            or decision.kind != "EVENT_FINDING_ADJUDICATED"
            or decision.data.get("snapshot_id") != str(accepted.snapshot_id)
            or decision.data.get("window_hash") != accepted.window_hash
            or decision.data.get("configuration_hash") != self._configuration_hash
            or decision.data.get("authority_hash") != _binding(authority)
            or decision.data.get("assessment", {}).get("adopted") != "IRRELEVANT"
            or decision.data.get("assessment", {}).get("verified_artifacts")
            != {str(ref): digest for ref, digest in accepted.verified_artifacts.items()}
        ):
            return False
        try:
            with tx.session.begin_nested():
                _, digests = self._finding_material(tx, read)
        except (SQLAlchemyError, ValueError, RuntimeError):
            return False
        if digests != accepted.verified_artifacts:
            return False
        tx.emit(
            "EVENT_FINDING_REUSED",
            decision_ref=accepted.decision_ref,
            snapshot_id=snapshot.snapshot_id,
        )
        return True

    def _artifact_query(self, task_id: UUID):
        return (
            select(ArtifactRow)
            .join(ResultRow, ArtifactRow.execution_id == ResultRow.execution_id)
            .join(ActionRow, ResultRow.action_node_id == ActionRow.action_node_id)
            .join(PlanRow, ActionRow.plan_version_id == PlanRow.plan_version_id)
            .where(PlanRow.task_id == task_id)
        )

    def _is_trusted_artifact(self, row) -> bool:
        return (
            row.artifact_type in {"OBSERVATION", "EVIDENCE"}
            and row.producer_kind in {"TOOL", "RUNTIME", "EXTERNAL_SYSTEM"}
            and (row.producer_id, row.source) in self._policy.trusted_sources
        )

    def _evidence(
        self,
        tx: _Transaction,
        refs,
        decision: AuthorityDecision,
        *,
        for_grant: bool = False,
    ) -> tuple[list, str | None]:
        unique = set(refs)
        if not unique or len(unique) > 72 or not decision.target:
            return [], "EVIDENCE_REQUIRED"
        rows = tx.session.scalars(
            self._artifact_query(tx.task).where(ArtifactRow.artifact_id.in_(unique))
        ).all()
        if len(rows) != len(unique):
            return [], "EVIDENCE_NOT_FOUND_IN_TASK"
        snapshot = tx.state.snapshot
        successors = tx.session.scalars(
            self._artifact_query(tx.task).where(
                ArtifactRow.supersedes_artifact_id.in_(unique)
            )
        ).all()
        if any(self._is_trusted_artifact(row) for row in successors) or (
            snapshot and unique.intersection(snapshot.revoked_evidence)
        ):
            return [], "EVIDENCE_REVOKED_OR_SUPERSEDED"
        bound = False
        for row in rows:
            content = row.content
            if not self._is_trusted_artifact(row) or not isinstance(content, dict):
                return [], "EVIDENCE_SOURCE_UNTRUSTED"
            if (
                content.get("environment_id") != decision.target.environment_id
                or content.get("complete") is not True
            ):
                return [], "EVIDENCE_SCOPE_OR_COMPLETENESS"
            try:
                observed = _CLOCK.validate_python(content.get("observed_at"))
            except ValidationError:
                return [], "EVIDENCE_TIME_UNKNOWN"
            if (
                not observed <= row.created_at <= tx.now
                or tx.now - observed > timedelta(seconds=self._policy.evidence_max_age)
            ):
                return [], "EVIDENCE_STALE"
            if content.get("contradiction") is True:
                return [], "EVIDENCE_CONTRADICTS_REQUEST"
            if for_grant and content.get("supports_operation") is False:
                return [], "EVIDENCE_CONTRADICTS_REQUEST"
            bound |= content.get("operation_fingerprint") == decision.payload_hash and (
                content.get("resource_id"),
                content.get("resource_type"),
            ) == (decision.target.resource_id, decision.target.resource_type)
        return list(rows), None if bound else "EVIDENCE_NOT_BOUND_TO_OPERATION"

    def _grant(
        self,
        tx: _Transaction,
        scope: Scope,
        decision: AuthorityDecision,
        refs,
        challenge: Challenge | None = None,
        review_ref: UUID | None = None,
        *,
        human: ProposalAuthorization | None = None,
        autonomous: ProposalBinding | None = None,
        authorization_deadline: datetime | None = None,
        action_id: str | None = None,
        capture_artifact_id: UUID | None = None,
        capture_digest: str | None = None,
    ) -> Grant:
        ceiling = self._ceiling(decision)
        assert (
            ceiling
            and decision.effect_contract
            and decision.target
            and decision.operation
            and decision.payload_hash
        )
        assert (tx.state.initial or human or autonomous) and tx.state.snapshot
        if autonomous is not None and (
            human is not None
            or challenge is not None
            or decision.risk != "R1"
            or decision.required_authorization != "POLICY"
            or decision.effect_contract.reversible is not True
            or not action_id
            or capture_artifact_id is None
            or capture_digest is None
            or authorization_deadline is None
            or authorization_deadline <= tx.now
        ):
            raise PermissionError("AUTONOMOUS_POLICY_BINDING_INVALID")
        tx.state.boundary_version += 1
        ids = {
            "request_id": challenge.request_id if challenge else None,
            "challenge_id": challenge.challenge_id if challenge else None,
        }
        grant_id = uuid4()
        policy_binding = (
            {
                "authorization_basis": "AUTONOMOUS_POLICY",
                "proposal": autonomous.model_dump(mode="json"),
                "action_id": action_id,
                "capture_artifact_id": capture_artifact_id,
                "capture_digest": capture_digest,
                "fingerprint": decision.payload_hash,
            }
            if autonomous is not None
            else {}
        )
        decision_ref = tx.emit(
            "RUNTIME_AUTHORITY_DECIDED",
            event_id=uuid5(autonomous.proposal_id, "autonomous-policy-v1")
            if autonomous
            else None,
            **ids,
            **policy_binding,
            outcome="APPROVED",
            grant_id=grant_id,
            reason="VALIDATED_HUMAN_APPROVAL_AND_EVIDENCE"
            if human
            else "VALIDATED_AUTONOMY_AND_EVIDENCE",
            risk=decision.risk,
            authority=decision.model_dump(mode="json"),
            evidence_refs=list(refs),
        )
        ttl = min(scope.ttl_seconds, ceiling.ttl_seconds)
        if challenge:
            deadline = min(challenge.expires_at, tx.now + timedelta(seconds=ttl))
        else:
            deadline = tx.now + timedelta(seconds=ttl)
        if authorization_deadline is not None:
            deadline = min(deadline, authorization_deadline)
        grant = Grant(
            snapshot_id=tx.state.snapshot.snapshot_id
            if tx.state.snapshot.capture
            else None,
            clock_epoch=tx.clock_sample.epoch,
            grant_id=grant_id,
            task_id=tx.task,
            repair_principal=tx.state.repair,
            request_id=challenge.request_id if challenge else None,
            challenge_id=challenge.challenge_id if challenge else None,
            scope=Scope(
                proposal=OperationProposal(
                    target=decision.target,
                    operation=decision.operation,
                    parameters=decision.normalized_parameters or {},
                ),
                max_uses=min(scope.max_uses, ceiling.max_uses),
                ttl_seconds=ttl,
            ),
            fingerprint=decision.payload_hash,
            policy_version=self._policy.version,
            configuration_hash=self._configuration_hash,
            effect_contract_version=decision.effect_contract.version,
            authority_hash=_binding(decision),
            evidence_refs=sorted(set(refs)),
            review_ref=review_ref,
            decision_ref=decision_ref,
            boundary_version=tx.state.boundary_version,
            valid_from=tx.now,
            expires_at=deadline,
            authorization_basis="AUTONOMOUS_POLICY" if autonomous else None,
            human_approval_id=human.approval_id if human else None,
            repair_proposal=human.binding if human else autonomous,
            action_id=action_id,
            effect_contract=decision.effect_contract if human or autonomous else None,
            capture_artifact_id=capture_artifact_id,
            capture_digest=capture_digest,
        )
        tx.state.grants[grant_id] = grant
        tx.emit(
            "PERMISSION_GRANTED",
            **ids,
            grant=grant.model_dump(mode="json"),
            grant_id=grant_id,
        )
        if challenge:
            tx.emit("BOUNDARY_EXPANDED", **ids, grant_id=grant_id)
        return grant

    async def initialize(self, task_id: UUID, demand: InitialDemand) -> Result:
        def work(tx):
            if tx.state.initial is not None:
                if tx.state.initial != demand or not tx.state.initial_result:
                    return tx.deny("REJECTED", "INITIAL_BOUNDARY_ALREADY_DECIDED")
                if not (
                    tx.state.initial_result.reason == RECAPTURE
                    and tx.state.snapshot
                    and tx.state.initial_snapshot_id != tx.state.snapshot.snapshot_id
                    and not tx.state.grants
                ):
                    return tx.state.initial_result.model_copy(update={"replayed": True})
            tx.state.initial = demand
            tx.state.initial_snapshot_id = (
                tx.state.snapshot.snapshot_id if tx.state.snapshot else None
            )
            tx.emit("INITIAL_BOUNDARY_PROPOSED", demand=demand.model_dump(mode="json"))
            plan = tx.session.get(PlanRow, demand.repair_plan_id)
            invalid_plan = (
                plan is None or plan.task_id != task_id or plan.status != "ACTIVE"
            )
            invalid_environment = (
                demand.target_environment not in self._investigator.environments
                or demand.target_environment not in self._repair.principal.environments
                or tx.state.snapshot is not None
                and tx.state.snapshot.environment_id != demand.target_environment
            )
            if invalid_plan or invalid_environment:
                result = tx.deny(
                    "REJECTED",
                    "REPAIR_PLAN_OUTSIDE_TASK_OR_INACTIVE"
                    if invalid_plan
                    else "TASK_ENVIRONMENT_MISMATCH",
                )
                tx.state.initial_result = result
                tx.emit(
                    "INITIAL_BOUNDARY_DECIDED",
                    outcome=result.outcome,
                    reason=result.reason,
                )
                return result
            results = []
            seen = set()
            decisions = [
                (scope, self._repair.assess(scope.proposal))
                for scope in demand.requested_operations
            ]
            claims = {
                "DIRECT_CHANGE": demand.direct_changes,
                "EXPECTED_DOWNSTREAM_EFFECT": demand.expected_downstream_effects,
                "ALLOWED_SIDE_EFFECT": demand.allowed_side_effects,
            }
            known = {
                effect
                for _, d in decisions
                if d.effect_contract
                for effect in d.effect_contract.effects
            }
            effect_conflict = any(
                e.kind != kind or e not in known
                for kind, effects in claims.items()
                for e in effects
            )
            if effect_conflict or (not decisions and any(claims.values())):
                result = tx.deny("REJECTED", "INITIAL_EFFECT_CONTRACT_MISMATCH")
                tx.state.initial_result = result
                tx.emit(
                    "INITIAL_BOUNDARY_DECIDED",
                    outcome=result.outcome,
                    reason=result.reason,
                )
                return result
            for scope, decision in decisions:
                issue = self._gate(tx, decision)
                if (
                    scope.proposal.target.environment_id
                    not in self._investigator.environments
                ):
                    issue = "REJECTED", "INVESTIGATOR_ENVIRONMENT_OUT_OF_SCOPE"
                if not issue and (
                    not decision.effect_contract
                    or not all(
                        e in claims[e.kind]
                        for e in decision.effect_contract.effects
                        if e.kind == "DIRECT_CHANGE"
                    )
                ):
                    issue = "REJECTED", "INITIAL_EFFECT_CONTRACT_MISMATCH"
                if not issue:
                    _, reason = self._evidence(
                        tx, demand.evidence_refs, decision, for_grant=True
                    )
                    if reason:
                        issue = "NEED_MORE_EVIDENCE", reason
                if issue:
                    outcome, reason = issue
                    tx.emit(
                        "RUNTIME_AUTHORITY_DECIDED",
                        outcome=outcome,
                        reason=reason,
                        authority=decision.model_dump(mode="json"),
                        evidence_refs=demand.evidence_refs,
                    )
                    results.append(tx.deny(outcome, reason))
                elif decision.payload_hash not in seen:
                    grant = self._grant(tx, scope, decision, demand.evidence_refs)
                    seen.add(decision.payload_hash)
                    results.append(
                        tx.result(
                            "APPROVED", "INITIAL_SCOPE_GRANTED", grant_id=grant.grant_id
                        )
                    )
            approved = any(r.outcome == "APPROVED" for r in results)
            if approved or not results:
                result = tx.result(
                    "APPROVED",
                    "INITIAL_BOUNDARY_PARTIAL"
                    if any(r.outcome != "APPROVED" for r in results)
                    else "INITIAL_BOUNDARY_CREATED",
                )
            else:
                result = tx.result(results[0].outcome, results[0].reason)
            tx.state.initial_result = result
            tx.emit(
                "INITIAL_BOUNDARY_DECIDED",
                outcome=result.outcome,
                reason=result.reason,
                grant_ids=list(tx.state.grants),
                decisions=[r.model_dump(mode="json") for r in results],
            )
            return result

        return await self._run(task_id, work, actor=self._investigator)

    async def authorize_attempt(self, task_id: UUID, attempt: Attempt | dict) -> Result:
        try:
            attempt = Attempt.model_validate(attempt)
        except ValidationError:
            return await self._run(
                task_id,
                lambda tx: tx.deny(
                    "NEED_MORE_EVIDENCE", "INVALID_OR_INCOMPLETE_ATTEMPT"
                ),
                actor=self._repair.principal,
            )
        key = _digest(attempt.model_dump(mode="json"))

        def work(tx):
            previous = tx.state.attempts.get(attempt.attempt_id)
            if previous:
                if previous.fingerprint != key:
                    return tx.deny("REJECTED", "ATTEMPT_ID_CONFLICT")
                current = previous.result
                if current.outcome == "APPROVED":
                    return tx.deny(
                        "REJECTED",
                        "ATTEMPT_ALREADY_CONSUMED",
                        replayed=True,
                        grant_id=current.grant_id,
                    )
                return current.model_copy(update={"replayed": True})
            result = self._attempt(tx, attempt)
            tx.state.attempts[attempt.attempt_id] = AttemptRecord(
                fingerprint=key, result=result
            )
            return result

        return await self._run(task_id, work, actor=self._repair.principal)

    def _attempt(self, tx, attempt):
        if (
            tx.state.initial_result is None
            or tx.state.initial_result.outcome != "APPROVED"
        ):
            return tx.deny("REJECTED", "INITIAL_BOUNDARY_REQUIRED")
        decision = self._repair.assess(attempt.proposal)
        issue = self._gate(tx, decision)
        diagnostic = (
            issue is not None
            and issue[1] == UNRESOLVED
            and tx.event_review is not None
            and tx.event_review.complete
        )
        if issue and not diagnostic:
            tx.emit(
                "BOUNDARY_VIOLATION", attempt_id=attempt.attempt_id, reason=issue[1]
            )
            tx.emit(
                "RUNTIME_AUTHORITY_DECIDED",
                outcome=issue[0],
                reason=issue[1],
                authority=decision.model_dump(mode="json"),
                attempt_id=attempt.attempt_id,
            )
            return tx.deny(*issue)
        related = [
            g
            for g in tx.state.grants.values()
            if g.human_approval_id is None
            and g.fingerprint == decision.payload_hash
            and (
                not tx.state.snapshot
                or not tx.state.snapshot.capture
                or g.snapshot_id == tx.state.snapshot.snapshot_id
            )
            and not diagnostic
        ]
        for grant in related:
            if (
                grant.status == "ACTIVE"
                and grant.clock_epoch == tx.clock_sample.epoch
                and grant.used < grant.scope.max_uses
                and (
                    grant.configuration_hash == self._configuration_hash
                    and grant.authority_hash == _binding(decision)
                )
            ):
                _, invalid = self._evidence(
                    tx, grant.evidence_refs, decision, for_grant=True
                )
                if invalid:
                    return tx.deny("NEED_MORE_EVIDENCE", invalid)
                grant.used += 1
                tx.emit(
                    "PERMISSION_CONSUMED",
                    grant_id=grant.grant_id,
                    request_id=grant.request_id,
                    challenge_id=grant.challenge_id,
                    attempt_id=attempt.attempt_id,
                    used=grant.used,
                )
                return tx.result(
                    "APPROVED", "BOUNDARY_USE_RECORDED", grant_id=grant.grant_id
                )
        violation = (
            UNRESOLVED
            if diagnostic
            else ("NO_MATCHING_GRANT" if not related else "MATCHING_GRANT_UNAVAILABLE")
        )
        tx.emit(
            "BOUNDARY_VIOLATION",
            attempt_id=attempt.attempt_id,
            reason=violation,
            authority=decision.model_dump(mode="json"),
        )
        if related:
            last = related[-1]
            if last.status != "ACTIVE" or last.used >= last.scope.max_uses:
                return tx.deny(
                    "REJECTED",
                    "GRANT_"
                    + (last.status if last.status != "ACTIVE" else "EXHAUSTED"),
                )
        if not attempt.rationale or not attempt.evidence_refs:
            return tx.deny("NEED_MORE_EVIDENCE", "RATIONALE_AND_EVIDENCE_REQUIRED")
        _, reason = self._evidence(tx, attempt.evidence_refs, decision)
        if reason:
            return tx.deny("NEED_MORE_EVIDENCE", reason)
        snapshot = tx.state.snapshot
        assert snapshot
        challenge = Challenge(
            request_id=uuid4(),
            challenge_id=uuid4(),
            task_id=tx.task,
            repair_principal=tx.state.repair,
            boundary_version=tx.state.boundary_version,
            snapshot_id=snapshot.snapshot_id,
            snapshot_reference=snapshot.reference,
            policy_version=self._policy.version,
            configuration_hash=self._configuration_hash,
            authority=decision,
            fingerprint=decision.payload_hash or "",
            expires_at=tx.now + timedelta(seconds=self._policy.challenge_ttl),
            attempt=attempt,
            violation=violation,
        )
        tx.state.challenges[challenge.request_id] = challenge
        fields = {
            "request_id": challenge.request_id,
            "challenge_id": challenge.challenge_id,
        }
        tx.emit(
            "PERMISSION_REQUESTED",
            **fields,
            request=attempt.model_dump(mode="json"),
            reason=violation,
        )
        tx.emit(
            "PERMISSION_CHALLENGE_CREATED",
            **fields,
            challenge=challenge.model_dump(mode="json"),
        )
        return tx.result("INVESTIGATION_REQUIRED", violation, challenge)

    def _challenge_issue(self, tx, challenge):
        if (
            challenge.task_id != tx.task
            or challenge.repair_principal != tx.state.repair
        ):
            return "REJECTED", "CHALLENGE_IDENTITY_MISMATCH"
        if self._finding_source:
            original = tx.session.scalars(
                select(PermissionEventRow).where(
                    PermissionEventRow.task_id == tx.task,
                    PermissionEventRow.kind == "PERMISSION_CHALLENGE_CREATED",
                    PermissionEventRow.data["request_id"].astext
                    == str(challenge.request_id),
                )
            ).one_or_none()
            if not original or original.data.get("challenge") != challenge.model_dump(
                mode="json",
                exclude={
                    "status",
                    "result",
                    "routed_event_review_ref",
                    "finding_artifacts",
                },
            ) | {
                "status": "PENDING",
                "result": None,
                "routed_event_review_ref": None,
                "finding_artifacts": {},
            }:
                return "REJECTED", "CHALLENGE_RECORD_MISMATCH"
        if challenge.configuration_hash != self._configuration_hash:
            return "REJECTED", "POLICY_CHANGED"
        if tx.state.boundary_version != challenge.boundary_version:
            return "REJECTED", "BOUNDARY_CHANGED"
        if (
            not tx.state.snapshot
            or tx.state.snapshot.snapshot_id != challenge.snapshot_id
        ):
            return "NEED_MORE_EVIDENCE", "ENVIRONMENT_SNAPSHOT_CHANGED"
        decision = self._repair.assess(challenge.attempt.proposal)
        if decision.payload_hash != challenge.fingerprint or _binding(
            decision
        ) != _binding(challenge.authority):
            return "REJECTED", "AUTHORITY_BINDING_CHANGED"
        return self._gate(tx, decision)

    def _finish(
        self,
        tx,
        challenge,
        outcome: Outcome,
        reason: str,
        *,
        review_ref: UUID | None = None,
        routed_event_review_ref: UUID | None = None,
        **data,
    ):
        challenge.status = "FINAL"
        tx.emit(
            "RUNTIME_AUTHORITY_DECIDED",
            request_id=challenge.request_id,
            challenge_id=challenge.challenge_id,
            outcome=outcome,
            reason=reason,
            **({"review_ref": review_ref} if review_ref else {}),
            **(
                {"routed_event_review_ref": routed_event_review_ref}
                if routed_event_review_ref
                else {}
            ),
            **data,
        )
        result = tx.deny(outcome, reason, challenge, **data)
        challenge.result = result
        return result

    @staticmethod
    def _record_read_receipt(tx, challenge, row, tool_call_id, kind):
        receipt_id = uuid4()
        receipt, response = create_receipt(
            receipt_id=receipt_id,
            task_id=tx.task,
            request_id=challenge.request_id,
            challenge_id=challenge.challenge_id,
            principal=tx.actor,
            artifact_id=row.artifact_id,
            tool_call_id=tool_call_id,
            created_at=tx.now,
            source=row.source,
            content=row.content,
            kind=kind,
            secrets=configured_secrets(),
        )
        tx.emit(
            RECEIPT_EVENT, event_id=receipt_id, receipt=receipt.model_dump(mode="json")
        )
        return response

    async def verify_read_receipt(
        self,
        receipt_id: UUID,
        *,
        task_id: UUID,
        request_id: UUID,
        challenge_id: UUID,
        principal: Principal,
    ) -> ReceiptStatus:
        """Check an historical read as the trusted Investigation principal."""
        if principal != self._investigator:
            return "INVALID"

        def work(session) -> ReceiptStatus:
            self._runtime._task(session, task_id)
            event = session.get(PermissionEventRow, receipt_id)
            if event is None or event.task_id != task_id:
                return "INVALID"
            if event.data.get("actor") != principal.model_dump(mode="json"):
                return "INVALID"
            if event.kind == "INVESTIGATION_ARTIFACT_READ":
                return (
                    "UNVERIFIABLE"
                    if (
                        event.data.get("request_id") == str(request_id)
                        and event.data.get("challenge_id") == str(challenge_id)
                    )
                    else "INVALID"
                )
            data = event.data.get("receipt")
            if event.kind != RECEIPT_EVENT or not isinstance(data, dict):
                return "INVALID"
            if (
                data.get("receipt_id") != str(receipt_id)
                or data.get("task_id") != str(task_id)
                or data.get("request_id") != str(request_id)
                or data.get("challenge_id") != str(challenge_id)
                or data.get("principal") != principal.model_dump(mode="json")
            ):
                return "INVALID"
            if (
                data.get("schema_version") != SCHEMA_V1
                or data.get("projection_version") not in PROJECTION_VERSIONS
                or data.get("serialization_version") != SERIALIZATION_V1
            ):
                return "UNVERIFIABLE"
            receipt = ReadReceipt.model_validate_json(json.dumps(data))
            if receipt.created_at != event.occurred_at:
                return "INVALID"
            row = session.scalar(
                self._artifact_query(task_id).where(
                    ArtifactRow.artifact_id == receipt.artifact_id
                )
            )
            if row is None:
                return "UNVERIFIABLE"
            return verify_projection(receipt, row.source, row.content)

        try:
            return await self._runtime._run(work)
        except (
            PermissionError,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            NoResultFound,
        ):
            return "INVALID"
        except SQLAlchemyError:
            return "UNVERIFIABLE"

    async def review_request(
        self, task_id: UUID, request_id: UUID, reviewer: Reviewer
    ) -> Result:
        route_id = uuid4()
        in_flight: set[asyncio.Task] = set()
        closing = False

        def run_step(work):
            worker = asyncio.create_task(self._runtime._run(work))
            in_flight.add(worker)
            worker.add_done_callback(in_flight.discard)
            return asyncio.shield(worker)

        def start(tx):
            challenge = tx.state.challenges.get(request_id)
            if not challenge:
                return tx.deny("REJECTED", "CHALLENGE_NOT_FOUND")
            if challenge.violation == "HUMAN_APPROVAL_REQUIRED":
                return tx.deny("HUMAN_ESCALATION", "HUMAN_OPERATOR_REQUIRED", challenge)
            if challenge.result:
                return self._replay_review(tx, challenge)
            if challenge.status != "PENDING":
                return tx.result(
                    "INVESTIGATION_REQUIRED", "REVIEW_IN_PROGRESS", challenge
                )
            issue = self._challenge_issue(tx, challenge)
            diagnostic = challenge.violation == UNRESOLVED
            if issue and not (diagnostic and issue[1] == UNRESOLVED):
                return self._finish(tx, challenge, *issue)
            if diagnostic and not issue:
                return self._finish(
                    tx, challenge, "NEED_MORE_EVIDENCE", "PREFLIGHT_EVENT_REAUTHORIZE"
                )
            assert tx.state.initial and tx.state.snapshot
            if (
                tx.state.initial.target_environment
                not in self._investigator.environments
            ):
                return self._finish(
                    tx, challenge, "REJECTED", "INVESTIGATOR_ENVIRONMENT_OUT_OF_SCOPE"
                )
            refs = list(
                set(tx.state.initial.evidence_refs + challenge.attempt.evidence_refs)
            )
            rows, issue = self._evidence(tx, refs, challenge.authority)
            if issue:
                return self._finish(tx, challenge, "NEED_MORE_EVIDENCE", issue)
            challenge.status = "REVIEWING"
            context = self._review_context(tx, challenge, rows)
            event_ids = set()
            if diagnostic:
                assert tx.event_review and tx.event_review_ref
                challenge.routed_event_review_ref = tx.event_review_ref
                context["event_review"] = self._event_context(tx)
                if self._finding_source:
                    try:
                        with tx.session.begin_nested():
                            artifacts, digests = self._finding_material(
                                tx, tx.event_review
                            )
                    except (SQLAlchemyError, ValueError, RuntimeError):
                        return self._finish(
                            tx,
                            challenge,
                            "NEED_MORE_EVIDENCE",
                            "ADJUDICATION_ARTIFACTS_UNAVAILABLE",
                        )
                    challenge.finding_artifacts = digests
                    context["event_review"]["finding_protocol"] = PROTOCOL
                    context["event_review"]["finding_artifacts"] = [
                        {
                            "artifact_id": str(ref),
                            "source_type": item.source_type,
                            "event_id": str(item.event_id),
                        }
                        for ref, item in artifacts.items()
                    ]
                    context["event_review"]["operation_fingerprint"] = (
                        challenge.fingerprint
                    )
                    refs += list(artifacts)
                event_ids = {row.event_id for row in tx.event_review.events}
            tx.emit(
                "INVESTIGATION_ROUTED",
                event_id=route_id,
                request_id=request_id,
                challenge_id=challenge.challenge_id,
                investigator=self._investigator.model_dump(mode="json"),
                evidence_refs=refs,
                finding_artifacts={
                    str(ref): digest
                    for ref, digest in challenge.finding_artifacts.items()
                },
            )
            return _InvestigationRoute(context, set(refs), event_ids)

        @overload
        async def read(artifact_id: UUID) -> dict: ...

        @overload
        async def read(
            artifact_id: UUID, *, tool_call_id: str
        ) -> ReadReceiptResponse: ...

        async def read(
            artifact_id: UUID, *, tool_call_id: str | None = None
        ) -> dict | ReadReceiptResponse:
            if closing:
                raise PermissionError("REVIEW_CONTEXT_NO_LONGER_CURRENT")
            if tool_call_id is not None and (
                artifact_id not in refs or not finding_mode
            ):
                raise PermissionError("Receipt read outside Finding context")
            if artifact_id not in refs and artifact_id not in event_ids:
                raise PermissionError("Artifact outside review context")

            def work(tx):
                challenge = tx.state.challenges[request_id]
                if challenge.status != "REVIEWING" or not self._owns_review(
                    tx.session, task_id, request_id, route_id
                ):
                    return tx.result("REJECTED", "REVIEW_CONTEXT_NO_LONGER_CURRENT")
                issue = self._challenge_issue(tx, challenge)
                if issue and not (
                    challenge.violation == UNRESOLVED and issue[1] == UNRESOLVED
                ):
                    return self._finish(tx, challenge, *issue)
                if artifact_id in challenge.finding_artifacts:
                    original = self._routed_events(tx, challenge)
                    if original != tx.event_review or original is None:
                        return tx.result(
                            "NEED_MORE_EVIDENCE", "ADJUDICATION_WINDOW_CHANGED"
                        )
                    try:
                        with tx.session.begin_nested():
                            artifacts, digests = self._finding_material(tx, original)
                    except (SQLAlchemyError, ValueError, RuntimeError):
                        return tx.result(
                            "NEED_MORE_EVIDENCE", "ADJUDICATION_ARTIFACTS_UNAVAILABLE"
                        )
                    if digests != challenge.finding_artifacts:
                        return tx.result(
                            "NEED_MORE_EVIDENCE", "ADJUDICATION_ARTIFACTS_CHANGED"
                        )
                    tx.emit(
                        "INVESTIGATION_ARTIFACT_READ",
                        request_id=request_id,
                        challenge_id=challenge.challenge_id,
                        artifact_id=artifact_id,
                        sha256=digests[artifact_id],
                        routed_event_review_ref=challenge.routed_event_review_ref,
                    )
                    if tool_call_id is not None:
                        return self._record_read_receipt(
                            tx,
                            challenge,
                            tx.session.get_one(ArtifactRow, artifact_id),
                            tool_call_id,
                            "FULL_DOCUMENT",
                        )
                    return {
                        "artifact_id": str(artifact_id),
                        **artifacts[artifact_id].model_dump(mode="json"),
                    }
                if artifact_id in event_ids and tool_call_id is None:
                    original = self._routed_events(tx, challenge)
                    row = (
                        next(
                            (
                                item
                                for item in original.events
                                if item.event_id == artifact_id
                            ),
                            None,
                        )
                        if original
                        else None
                    )
                    if row is None:
                        return tx.result("REJECTED", "EVENT_EVIDENCE_NOT_FOUND")
                    tx.emit(
                        "INVESTIGATION_EVENT_READ",
                        request_id=request_id,
                        event_id_ref=artifact_id,
                        routed_event_review_ref=challenge.routed_event_review_ref,
                    )
                    return {
                        "event_ref": str(artifact_id),
                        "event": row.model_dump(mode="json"),
                    }
                rows, issue = self._evidence(
                    tx, refs - challenge.finding_artifacts.keys(), challenge.authority
                )
                if issue:
                    return tx.result("REJECTED", issue)
                row = next(row for row in rows if row.artifact_id == artifact_id)
                tx.emit(
                    "INVESTIGATION_ARTIFACT_READ",
                    request_id=request_id,
                    challenge_id=challenge.challenge_id,
                    artifact_id=artifact_id,
                    source=row.source,
                )
                if tool_call_id is not None:
                    return self._record_read_receipt(
                        tx, challenge, row, tool_call_id, "TEXT_EXCERPT"
                    )
                value = json.dumps(row.content, ensure_ascii=False)
                return {
                    "artifact_id": str(artifact_id),
                    "source": row.source,
                    "excerpt": value[:6000],
                    "truncated": len(value) > 6000,
                }

            value = await self._run(
                task_id,
                work,
                actor=self._investigator,
                require_sample=True,
                run_transaction=run_step,
            )
            if isinstance(value, Result):
                raise PermissionError(value.reason)
            return value

        try:
            started = await self._run(task_id, start, run_transaction=run_step)
            if isinstance(started, Result):
                return started
            context, refs, event_ids = started
            finding_mode = (context.get("event_review") or {}).get(
                "finding_protocol"
            ) == PROTOCOL
            try:
                async with asyncio.timeout(self._review_timeout):
                    output = await reviewer(context, read)
                review = Review.model_validate(output)
            except Exception:  # noqa: BLE001 - the model/reviewer transport is untrusted
                # Model failures and invalid output fail closed. Database errors never grant.
                review = None
            return await self._run(
                task_id,
                lambda tx: self._apply_review(tx, request_id, review),
                run_transaction=run_step,
            )
        except asyncio.CancelledError as cancelled:
            closing = True
            cleanup = asyncio.create_task(
                self._recover_cancelled_review(
                    task_id, request_id, route_id, tuple(in_flight)
                )
            )
            while True:
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    if cleanup.cancelled():
                        break
                except Exception as error:
                    raise cancelled from error
                else:
                    break
            raise

    @staticmethod
    def _latest_review_route(session, task_id, request_id):
        return session.scalar(
            select(PermissionEventRow)
            .where(
                PermissionEventRow.task_id == task_id,
                PermissionEventRow.kind == "INVESTIGATION_ROUTED",
                PermissionEventRow.data["request_id"].astext == str(request_id),
            )
            .order_by(PermissionEventRow.sequence.desc())
            .limit(1)
        )

    def _owns_review(self, session, task_id, request_id, route_id):
        route = self._latest_review_route(session, task_id, request_id)
        return route is not None and route.event_id == route_id

    async def _recover_cancelled_review(self, task_id, request_id, route_id, in_flight):
        if in_flight:
            # The commit can still succeed even if the caller was cancelled.
            completed, _ = await asyncio.wait(in_flight)
            for worker in completed:
                if not worker.cancelled():
                    worker.exception()

        def reset(session):
            self._runtime._task(session, task_id, lock=True)
            row = session.get(PermissionStateRow, task_id)
            if row is None:
                return
            state = PermissionState.model_validate_json(json.dumps(row.state))
            challenge = state.challenges.get(request_id)
            if (
                challenge is None
                or challenge.status != "REVIEWING"
                or challenge.result is not None
                or not self._owns_review(session, task_id, request_id, route_id)
            ):
                return
            # Routing is attempt-local. Keep the append-only evidence and audit.
            challenge.status = "PENDING"
            challenge.routed_event_review_ref = None
            challenge.finding_artifacts = {}
            row.state = state.model_dump(mode="json")

        # Lifecycle cleanup never evaluates authorization or expires a grant.
        try:
            await self._runtime._run(reset)
        except SQLAlchemyError:
            # A failed acknowledgement may hide a committed reset. Re-read under
            # the Task lock and leave a newer route or a final decision alone.
            await self._runtime._run(reset)

    def _event_context(self, tx):
        read, snapshot = tx.event_review, tx.state.snapshot
        assert read and snapshot and snapshot.capture
        return {
            "question": "Can the new events affect the proposed operation or its expected effects? "
            "Use technical_assessment for whether the repair remains supported. "
            "Read referenced raw events and distinguish verified facts from uncertainty.",
            "capture": {
                "capture_ref": str(snapshot.capture.capture_ref),
                "event_cursor": snapshot.capture.event_cursor,
                "generation": snapshot.capture.target_generation,
                "resources": [
                    row.resource.model_dump(mode="json")
                    for row in snapshot.capture.resource_states
                ],
            },
            "upper_cursor": read.upper_cursor,
            "rules": [row.model_dump(mode="json") for row in read.rules],
            "event_refs": [str(row.event_id) for row in read.events],
            "events": [
                {
                    "id": str(row.event_id),
                    "resource": [row.resource_type, row.resource_id],
                    "type": row.event_type,
                    "changed_fields": row.changed_fields,
                    "source": row.source,
                    **label.model_dump(mode="json", exclude={"event_id"}),
                }
                for row, label in zip(
                    read.events[:16], read.classifications[:16], strict=True
                )
            ],
        }

    @staticmethod
    def _routed_events(tx, challenge):
        ref = challenge.routed_event_review_ref
        row = tx.session.get(PermissionEventRow, ref) if ref else None
        if (
            row
            and row.task_id == tx.task
            and row.kind == "PREFLIGHT_EVENT_REVIEW"
            and row.data["snapshot_id"] == str(challenge.snapshot_id)
        ):
            return EventReview.model_validate(row.data["review"])
        return None

    def _diagnostic_result(self, tx, challenge, review, review_ref):
        if self._finding_source and review.event_finding:
            return self._adjudicate_finding(
                tx, challenge, review.event_finding, review_ref
            )
        previous = self._routed_events(tx, challenge)
        now = tx.event_review
        if not previous or not now or not previous.complete or not now.complete:
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "EVENT_EVIDENCE_UNAVAILABLE",
                review_ref=review_ref,
            )
        available = {row.event_id: row for row in previous.events}
        current = {row.event_id: row for row in now.events}
        assert tx.state.initial
        artifacts = set(
            tx.state.initial.evidence_refs + challenge.attempt.evidence_refs
        )
        cited = set(review.evidence_refs + review.counter_evidence_refs)
        event_refs = cited & available.keys()
        if (
            cited - artifacts - available.keys()
            or any(current.get(ref) != available[ref] for ref in event_refs)
            or (not event_refs and review.technical_assessment != "INSUFFICIENT")
        ):
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "EVENT_REVIEW_EVIDENCE_INVALID",
                review_ref=review_ref,
            )
        if artifact_refs := cited & artifacts:
            _, reason = self._evidence(tx, artifact_refs, challenge.authority)
            if reason:
                return self._finish(
                    tx, challenge, "NEED_MORE_EVIDENCE", reason, review_ref=review_ref
                )
        if review.minimum_scope:
            scope = review.minimum_scope
            opinion = self._repair.assess(scope.proposal)
            ceiling = self._ceiling(opinion)
            if (
                not ceiling
                or _binding(opinion) != _binding(challenge.authority)
                or scope.max_uses != 1
                or scope.ttl_seconds > ceiling.ttl_seconds
            ):
                return self._finish(
                    tx,
                    challenge,
                    "NEED_MORE_EVIDENCE",
                    "EVENT_REVIEW_SCOPE_MISMATCH",
                    review_ref=review_ref,
                )
        reason = {
            "SUPPORTED": "EVENT_RELEVANCE_UNVERIFIED",
            "NOT_SUPPORTED": "EVENT_INVESTIGATION_NOT_SUPPORTED",
            "INSUFFICIENT": "EVENT_INVESTIGATION_INSUFFICIENT",
        }[review.technical_assessment]
        if review.technical_assessment == "SUPPORTED" and (
            review.contradictions
            or review.counter_evidence_refs
            or review.original_diagnosis_still_valid is not True
        ):
            reason = "EVENT_INVESTIGATION_CONTRADICTORY"
        return self._finish(
            tx,
            challenge,
            "NEED_MORE_EVIDENCE",
            reason,
            review_ref=review_ref,
            routed_event_review_ref=challenge.routed_event_review_ref,
        )

    def _adjudicate_finding(self, tx, challenge, finding, review_ref):
        window = self._routed_events(tx, challenge)
        routing = self._latest_review_route(tx.session, tx.task, challenge.request_id)
        expected = {
            str(ref): digest for ref, digest in challenge.finding_artifacts.items()
        }
        if (
            not window
            or window != tx.event_review
            or not routing
            or (
                routing.data.get("finding_artifacts") != expected
                or routing.data.get("event_review_ref")
                != str(challenge.routed_event_review_ref)
            )
        ):
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "ADJUDICATION_WINDOW_OR_ROUTING_CHANGED",
                review_ref=review_ref,
            )
        try:
            with tx.session.begin_nested():
                artifacts, digests = self._finding_material(tx, window)
        except (SQLAlchemyError, ValueError, RuntimeError):
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "ADJUDICATION_FINAL_EVIDENCE_UNAVAILABLE",
                review_ref=review_ref,
            )
        if digests != challenge.finding_artifacts:
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "ADJUDICATION_FINAL_EVIDENCE_CHANGED",
                review_ref=review_ref,
            )
        reads = tx.session.scalars(
            select(PermissionEventRow).where(
                PermissionEventRow.task_id == tx.task,
                PermissionEventRow.kind == "INVESTIGATION_ARTIFACT_READ",
                PermissionEventRow.data["request_id"].astext
                == str(challenge.request_id),
                PermissionEventRow.data["challenge_id"].astext
                == str(challenge.challenge_id),
                PermissionEventRow.data["routed_event_review_ref"].astext
                == str(challenge.routed_event_review_ref),
            )
        )
        verified_reads = {
            UUID(row.data["artifact_id"]): row.data["sha256"]
            for row in reads
            if "sha256" in row.data
        }
        assessment = adjudicate(finding, window, artifacts, verified_reads, digests)
        window_hash = _digest(window.model_dump(mode="json"))
        snapshot = tx.state.snapshot
        assert snapshot and snapshot.capture
        decision_ref = tx.emit(
            "EVENT_FINDING_ADJUDICATED",
            assessment=assessment.model_dump(mode="json"),
            request_id=challenge.request_id,
            challenge_id=challenge.challenge_id,
            review_ref=review_ref,
            snapshot_id=snapshot.snapshot_id,
            capture_ref=snapshot.capture.capture_ref,
            window_hash=window_hash,
            routed_event_review_ref=challenge.routed_event_review_ref,
            authority_policy_version=self._policy.version,
            configuration_hash=self._configuration_hash,
            authority_hash=_binding(challenge.authority),
        )
        if assessment.adopted == "IRRELEVANT":
            tx.state.finding_attestation = Attestation(
                snapshot_id=snapshot.snapshot_id,
                window_hash=window_hash,
                decision_ref=decision_ref,
                verified_artifacts=assessment.verified_artifacts,
            )
            reason = "EVENT_IRRELEVANCE_ACCEPTED_REAUTHORIZE"
        elif assessment.adopted == "RELEVANT":
            if assessment.plan_conflict:
                tx.state.reinvestigate_fingerprint = challenge.fingerprint
            self._invalidate_capture(
                tx, snapshot, snapshot.capture, challenge.authority
            )
            reason = RECAPTURE
        else:
            reason = (
                assessment.reasons[0]
                if assessment.reasons
                else "EVENT_FINDING_NOT_ADOPTED"
            )
        return self._finish(
            tx,
            challenge,
            "NEED_MORE_EVIDENCE",
            reason,
            review_ref=review_ref,
            event_investigation_request=(
                finding.investigation_request
                if assessment.reasons == ["INVESTIGATION_FOLLOWUP_REQUIRED"]
                else None
            ),
        )

    def _review_context(self, tx, challenge, rows):
        initial = tx.state.initial
        snapshot = tx.state.snapshot
        assert initial and snapshot
        execution = {}
        for key in (
            "operations",
            "attempts",
            "receipts",
            "change_events",
            "deployment",
            "progress",
        ):
            if key in snapshot.execution:
                value = snapshot.execution[key]
                if isinstance(value, list):
                    value = value[-8:]
                encoded = json.dumps(value, ensure_ascii=False)
                execution[key] = (
                    value
                    if len(encoded) <= 2000
                    else {
                        "excerpt": encoded[:2000],
                        "truncated": True,
                    }
                )
        return {
            "original_investigation": initial.model_dump(mode="json"),
            "boundary": {
                "version": tx.state.boundary_version,
                "grants": [
                    g.model_dump(
                        mode="json",
                        include={
                            "grant_id",
                            "scope",
                            "valid_from",
                            "expires_at",
                            "used",
                        },
                    )
                    for g in tx.state.grants.values()
                    if g.status == "ACTIVE"
                ],
            },
            "execution": execution,
            "environment": {
                "reference": snapshot.reference,
                "snapshot_id": str(snapshot.snapshot_id),
                "recorded_at": snapshot.recorded_at.isoformat(),
                "recoverable": snapshot.recoverable,
                "pending_operations": [
                    str(operation) for operation in snapshot.pending_operations
                ],
                "conflicts": snapshot.conflicts,
            },
            "challenge": {
                "request_id": str(challenge.request_id),
                "challenge_id": str(challenge.challenge_id),
                "expires_at": challenge.expires_at.isoformat(),
                "reason": challenge.violation,
                "attempt": challenge.attempt.model_dump(mode="json"),
                "trusted_contract": challenge.authority.effect_contract.model_dump(
                    mode="json"
                )
                if challenge.authority.effect_contract
                else None,
            },
            "evidence": [
                {
                    "artifact_id": str(row.artifact_id),
                    "source": row.source,
                    "created_at": row.created_at.isoformat(),
                    "summary": str(row.content)[:500],
                }
                for row in sorted(rows, key=lambda item: str(item.artifact_id))
            ],
        }

    @staticmethod
    def _replay_review(tx, challenge):
        result = challenge.result
        assert result
        if result.grant_id:
            grant = tx.state.grants.get(result.grant_id)
            if not grant or grant.clock_epoch != tx.clock_sample.epoch:
                return tx.deny("REJECTED", "GRANT_CLOCK_EPOCH_CHANGED", challenge)
            current = tx.state.snapshot
            if (
                current
                and current.capture
                and (
                    current.snapshot_id != grant.snapshot_id
                    or tx.state.invalidated_snapshot_id == current.snapshot_id
                )
            ):
                return tx.deny("REJECTED", "GRANT_PREFLIGHT_CHANGED", challenge)
        return result.model_copy(update={"replayed": True})

    def _apply_review(self, tx, request_id, review):
        challenge = tx.state.challenges[request_id]
        if challenge.result:
            return self._replay_review(tx, challenge)
        if challenge.status != "REVIEWING":
            return self._finish(tx, challenge, "REJECTED", "REVIEW_NOT_ROUTED")
        review_ref = tx.emit(
            "INVESTIGATION_REVIEWED",
            request_id=request_id,
            challenge_id=challenge.challenge_id,
            investigator=self._investigator.model_dump(mode="json"),
            review=review.model_dump(mode="json") if review else None,
        )
        issue = self._challenge_issue(tx, challenge)
        diagnostic = challenge.violation == UNRESOLVED
        if issue and not (diagnostic and issue[1] == UNRESOLVED):
            return self._finish(tx, challenge, *issue, review_ref=review_ref)
        if diagnostic and not issue:
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "PREFLIGHT_EVENT_REAUTHORIZE",
                review_ref=review_ref,
            )
        if not review:
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "REVIEW_FAILED_OR_INVALID",
                review_ref=review_ref,
            )
        if (review.request_id, review.challenge_id) != (
            request_id,
            challenge.challenge_id,
        ):
            return self._finish(tx, challenge, "REJECTED", "REVIEW_CHALLENGE_MISMATCH")
        if diagnostic:
            return self._diagnostic_result(tx, challenge, review, review_ref)
        if review.event_finding:
            return self._finish(
                tx, challenge, "REJECTED", "EVENT_FINDING_OUTSIDE_DIAGNOSTIC_REVIEW"
            )
        if review.technical_assessment == "NOT_SUPPORTED":
            return self._finish(
                tx, challenge, "REJECTED", "INVESTIGATION_NOT_SUPPORTED"
            )
        if (
            review.technical_assessment == "INSUFFICIENT"
            or review.missing_evidence
            or review.investigation_request
        ):
            request = review.investigation_request or InvestigationRequest(
                checks=review.missing_evidence
                or ["Gather missing evidence for the challenged operation"]
            )
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "INVESTIGATION_EVIDENCE_INSUFFICIENT",
                investigation_request=request.model_dump(mode="json"),
            )
        if (
            review.original_diagnosis_still_valid is not True
            or review.contradictions
            or review.safer_alternatives
        ):
            return self._finish(
                tx,
                challenge,
                "NEED_MORE_EVIDENCE",
                "CONTRADICTION_OR_SAFER_ALTERNATIVE",
            )
        if review.counter_evidence_refs:
            return self._finish(
                tx, challenge, "NEED_MORE_EVIDENCE", "COUNTEREVIDENCE_UNRESOLVED"
            )
        scope = review.minimum_scope
        if not scope:
            return self._finish(
                tx, challenge, "NEED_MORE_EVIDENCE", "MINIMUM_SCOPE_REQUIRED"
            )
        candidate = self._repair.assess(scope.proposal)
        ceiling = self._ceiling(candidate)
        if (
            not ceiling
            or _binding(candidate) != _binding(challenge.authority)
            or scope.max_uses != 1
            or scope.max_uses > ceiling.max_uses
            or scope.ttl_seconds > ceiling.ttl_seconds
        ):
            return self._finish(
                tx,
                challenge,
                "REJECTED",
                "RECOMMENDED_SCOPE_EXCEEDS_REQUEST_OR_CEILING",
            )
        if review.recommended_preconditions:
            return self._finish(
                tx, challenge, "NEED_MORE_EVIDENCE", "ADDITIONAL_PREFLIGHT_REQUIRED"
            )
        assert tx.state.initial
        available = set(
            challenge.attempt.evidence_refs + tx.state.initial.evidence_refs
        )
        if not review.evidence_refs or not set(review.evidence_refs) <= available:
            return self._finish(
                tx, challenge, "NEED_MORE_EVIDENCE", "REVIEW_EVIDENCE_NOT_AVAILABLE"
            )
        _, reason = self._evidence(tx, review.evidence_refs, candidate, for_grant=True)
        if reason:
            return self._finish(tx, challenge, "NEED_MORE_EVIDENCE", reason)
        refs = list(
            set(
                challenge.attempt.evidence_refs
                + tx.state.initial.evidence_refs
                + review.evidence_refs
            )
        )
        _, reason = self._evidence(tx, refs, candidate, for_grant=True)
        if reason:
            return self._finish(tx, challenge, "NEED_MORE_EVIDENCE", reason)
        grant = self._grant(tx, scope, candidate, refs, challenge, review_ref)
        challenge.status = "FINAL"
        challenge.result = tx.result(
            "APPROVED", "MINIMUM_SCOPE_GRANTED", challenge, grant_id=grant.grant_id
        )
        return challenge.result

    async def revoke(self, task_id: UUID, grant_id: UUID, reason: str) -> Result:
        def work(tx):
            grant = tx.state.grants.get(grant_id)
            if not grant or grant.status != "ACTIVE":
                return tx.deny("REJECTED", "GRANT_NOT_ACTIVE")
            grant.status = "REVOKED"
            tx.state.boundary_version += 1
            tx.emit(
                "PERMISSION_REVOKED",
                grant_id=grant_id,
                request_id=grant.request_id,
                challenge_id=grant.challenge_id,
                reason=reason,
            )
            return tx.result("APPROVED", "GRANT_REVOKED", grant_id=grant_id)

        return await self._run(task_id, work)

    async def audit(self, task_id: UUID) -> dict:
        def work(session):
            self._runtime._task(session, task_id, lock=True)
            row = session.get(PermissionStateRow, task_id)
            state = (
                PermissionState.model_validate_json(json.dumps(row.state))
                if row
                else None
            )
            events = session.scalars(
                select(PermissionEventRow)
                .where(PermissionEventRow.task_id == task_id)
                .order_by(PermissionEventRow.sequence)
            ).all()
            return {
                "boundary_version": state.boundary_version if state else 0,
                "grants": [
                    g.model_dump(mode="json")
                    for g in (state.grants.values() if state else ())
                ],
                "events": [
                    {
                        "event_id": str(e.event_id),
                        "task_id": str(e.task_id),
                        "sequence": e.sequence,
                        "type": e.kind,
                        "occurred_at": e.occurred_at.isoformat(),
                        **e.data,
                    }
                    for e in events
                ],
            }

        return await self._runtime._run(work)
