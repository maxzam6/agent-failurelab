"""Host-only approval and execution authorization for persisted Repair proposals."""

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid5

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Session

from agent.repair import ROLLBACK_PREPARE_CONTRACT
from agent.repair_host_bridge import (
    BridgeRejection,
    CaptureBinding,
    build_authoritative_approval_summary,
    revalidate_prepared_in_session,
)
from agent.repair_planner import RepairProposal, registered_action_id
from runtime.authority import AuthorityDecision, OperationProposal, Principal
from runtime.models import ActionRow, PermissionEventRow, PlanRow
from runtime.permission_models import (
    Attempt,
    AuthorizationResult,
    Challenge,
    ExecutionPermit,
    Grant,
    HumanDecision,
    PermissionState,
    ProposalAuthorization,
    ProposalBinding,
    Result,
    Scope,
)
from runtime.permissions import (
    PREPARED_PROPOSAL_EVENT,
    PermissionRuntime,
    _binding,
    _Transaction,
)
from runtime.read_receipt import source_digest
from runtime.redaction import configured_secrets, redact_v2
from runtime.result_store import ReferenceError as RuntimeReferenceError
from sandbox.authority import is_canary_autonomous_decision

APPROVAL_EVENT = "HUMAN_REPAIR_APPROVAL_DECIDED"
ISSUED_EVENT = "EXECUTION_PERMIT_ISSUED"
OperatorAuthentication = Callable[[str], Awaitable[Principal | None]]


@dataclass(frozen=True)
class AuthorizationLimits:
    proposal_seconds: int = 120
    grant_seconds: int = 45
    permit_seconds: int = 30

    def __post_init__(self) -> None:
        for value in (self.proposal_seconds, self.grant_seconds, self.permit_seconds):
            if type(value) is not int or not 1 <= value <= 3600:
                raise ValueError(
                    "Authorization lifetimes must be whole seconds from 1 to 3600"
                )


DEFAULT_LIMITS = AuthorizationLimits()


def _approval_event_id(proposal_id: UUID) -> UUID:
    return uuid5(proposal_id, "human-approval-decision-v1")


@dataclass(frozen=True)
class PublishedProposal:
    binding: ProposalBinding
    proposal: RepairProposal
    expires_at: datetime


class AuthorizationBlocked(Exception):
    def __init__(self, reason: str, *, invalidated: bool = False) -> None:
        super().__init__(reason)
        self.reason = reason
        self.invalidated = invalidated


class RepairAuthorization:
    """The application owns authentication and the executor principal. No LLM tools."""

    def __init__(
        self,
        permission: PermissionRuntime,
        *,
        authenticate_operator: OperatorAuthentication,
        operators: frozenset[Principal],
        executor: Principal,
        confirmation_agent: Principal | None = None,
        require_confirmation_agent: bool = False,
        limits: AuthorizationLimits = DEFAULT_LIMITS,
    ) -> None:
        service_ids = {
            permission._repair.principal.actor_id,
            permission._investigator.actor_id,
            permission._system.actor_id,
        }
        resolved_confirmation = confirmation_agent or permission._confirmation_agent
        if (
            confirmation_agent is not None
            and permission._confirmation_agent is not None
            and confirmation_agent != permission._confirmation_agent
        ):
            raise ValueError(
                "Confirmation agent principal must match PermissionRuntime"
            )
        if require_confirmation_agent and resolved_confirmation is None:
            raise ValueError(
                "A distinct trusted confirmation agent principal is required"
            )
        if resolved_confirmation is not None:
            if (
                resolved_confirmation.role != "INVESTIGATION_AGENT"
                or resolved_confirmation.actor_id in service_ids
            ):
                raise ValueError(
                    "A distinct trusted confirmation agent principal is required"
                )
            service_ids.add(resolved_confirmation.actor_id)
        if executor.role != "SYSTEM_SERVICE" or executor.actor_id in service_ids:
            raise ValueError(
                "A distinct trusted execution service principal is required"
            )
        if not operators or any(
            not principal.can_approve
            or principal.actor_id in service_ids | {executor.actor_id}
            for principal in operators
        ):
            raise ValueError("Only distinct trusted human operators may approve")
        self._permission = permission
        self._authenticate_operator = authenticate_operator
        self._operators = operators
        self._executor = executor
        self._confirmation_agent = resolved_confirmation
        self._limits = limits

    async def _operator(self, credential: str) -> Principal:
        principal = (
            await self._authenticate_operator(credential) if credential else None
        )
        if principal is None or principal not in self._operators:
            raise PermissionError("Authenticated human operator required")
        return principal

    def _execution_actor(self, principal: Principal) -> None:
        if principal != self._executor:
            raise PermissionError("Trusted execution service required")

    @staticmethod
    def _lock_source(session: Session, task_id: UUID, proposal_id: UUID | None) -> None:
        # Action writers hold Action before sampling the Clock. Use the same order.
        if proposal_id is None:
            return
        row = session.get(PermissionEventRow, proposal_id)
        if row is None or row.task_id != task_id or row.kind != PREPARED_PROPOSAL_EVENT:
            return
        raw = row.data.get("action_node_id")
        if not isinstance(raw, str):
            return
        try:
            action_id = UUID(raw)
        except ValueError:
            return
        session.scalar(
            select(ActionRow.action_node_id)
            .join(PlanRow)
            .where(PlanRow.task_id == task_id, ActionRow.action_node_id == action_id)
            .with_for_update(of=ActionRow)
        )

    def _lock_grant_source(
        self,
        session: Session,
        state: PermissionState,
        task_id: UUID,
        grant_id: UUID,
    ) -> None:
        grant = state.grants.get(grant_id)
        if grant is not None and grant.repair_proposal is not None:
            self._lock_source(session, task_id, grant.repair_proposal.proposal_id)

    def _published(
        self,
        tx: _Transaction,
        proposal_id: UUID,
        *,
        version: str | None = None,
    ) -> tuple[PublishedProposal, PermissionEventRow]:
        row = tx.session.get(PermissionEventRow, proposal_id)
        if row is None or row.task_id != tx.task or row.kind != PREPARED_PROPOSAL_EVENT:
            raise AuthorizationBlocked("PREPARED_PROPOSAL_NOT_FOUND")
        payload = row.data.get("proposal")
        try:
            proposal = RepairProposal.model_validate_json(json.dumps(payload))
        except ValidationError:
            raise AuthorizationBlocked("PREPARED_PROPOSAL_INVALID") from None
        request = proposal.preparation.request
        digest = source_digest(payload)
        if (
            row.event_id
            != uuid5(
                request.investigation_execution_id,
                f"{PREPARED_PROPOSAL_EVENT}:{digest}",
            )
            or request.task_id != tx.task
            or row.data.get("action_node_id") != str(request.action_node_id)
            or row.data.get("repair_execution_id")
            != str(request.investigation_execution_id)
            or proposal.preparation.preparation_result != "PREPARED"
            or proposal.preparation.blockers
        ):
            raise AuthorizationBlocked("PREPARED_PROPOSAL_INVALID")
        if version is not None and version != digest:
            raise AuthorizationBlocked("PROPOSAL_VERSION_MISMATCH")
        return PublishedProposal(
            ProposalBinding(proposal_id=proposal_id, version=digest),
            proposal,
            row.occurred_at + timedelta(seconds=self._limits.proposal_seconds),
        ), row

    def _current_version(
        self,
        tx: _Transaction,
        published: PublishedProposal,
        row: PermissionEventRow,
    ) -> None:
        if row.occurred_at > tx.now or published.expires_at <= tx.now:
            raise AuthorizationBlocked("PREPARED_PROPOSAL_EXPIRED", invalidated=True)
        newer = tx.session.scalar(
            select(PermissionEventRow.event_id)
            .where(
                PermissionEventRow.task_id == tx.task,
                PermissionEventRow.kind == PREPARED_PROPOSAL_EVENT,
                PermissionEventRow.sequence > row.sequence,
                PermissionEventRow.data["action_node_id"].astext
                == row.data["action_node_id"],
                PermissionEventRow.data["proposal"]["draft"]["candidate"][
                    "action_id"
                ].astext
                == published.proposal.draft.candidate.action_id,
            )
            .limit(1)
        )
        if newer:
            raise AuthorizationBlocked("PREPARED_PROPOSAL_SUPERSEDED", invalidated=True)

    def _revalidate(
        self,
        tx: _Transaction,
        published: PublishedProposal,
        row: PermissionEventRow,
        *,
        autonomous: bool = False,
    ) -> tuple[AuthorityDecision, list[UUID], CaptureBinding]:
        self._current_version(tx, published, row)
        proposal = published.proposal
        saved = proposal.preparation
        request = saved.request
        decision = self._permission._repair.assess(request.candidate)
        contract = decision.effect_contract
        permitted = (
            is_canary_autonomous_decision(decision)
            if autonomous
            else (
                contract is not None
                and (contract.contract_id, contract.version, contract.operation)
                == ROLLBACK_PREPARE_CONTRACT
                and decision.required_authorization == "HUMAN_APPROVAL"
                and decision.risk == "R3"
            )
        )
        if (
            not permitted
            or contract is None
            or registered_action_id(contract) != proposal.draft.candidate.action_id
            or decision != saved.authority
            or decision.access != "WRITE"
            or decision.contract_status != "MATCHED"
        ):
            raise AuthorizationBlocked(
                "PREPARED_ACTION_AUTHORITY_CHANGED", invalidated=True
            )
        runtime = self._permission._runtime
        try:
            source = runtime._repair_source(
                tx.session,
                tx.task,
                request.action_node_id,
                request.investigation_execution_id,
            )
        except (NoResultFound, PermissionError, RuntimeReferenceError):
            raise AuthorizationBlocked(
                "PREPARED_INVESTIGATION_UNAVAILABLE", invalidated=True
            ) from None
        plan = tx.session.get(PlanRow, source.action.plan_version_id)
        if plan is None or plan.status != "ACTIVE":
            raise AuthorizationBlocked(
                "PREPARED_PLAN_NO_LONGER_ACTIVE", invalidated=True
            )
        if (
            proposal.confirmation_batch_id is not None
            and self._confirmation_agent is None
        ):
            raise AuthorizationBlocked(
                "CONFIRMATION_AGENT_IDENTITY_REQUIRED", invalidated=True
            )
        try:
            current, capture_binding, _, _ = revalidate_prepared_in_session(
                tx.session,
                runtime,
                request,
                decision,
                source,
                trusted_sources=frozenset(self._permission._policy.trusted_sources),
                confirmation_batch_id=proposal.confirmation_batch_id,
                confirmation_agent=self._confirmation_agent,
                system_principal=self._permission._system,
                investigator_actor_id=self._permission._investigator.actor_id,
                repair_actor_id=self._permission._repair.principal.actor_id,
            )
        except BridgeRejection as exc:
            reason = (
                exc.code
                if exc.code.startswith(
                    (
                        "CONFIRMATION_IDENTITY_",
                        "CONFIRMATION_EXECUTION_ID_",
                        "CONFIRMATION_AGENT_",
                    )
                )
                else "PREPARED_EVIDENCE_CHANGED"
            )
            raise AuthorizationBlocked(reason, invalidated=True) from None
        if (
            current.blockers
            or current.preparation_result != "PREPARED"
            or capture_binding is None
            or (not autonomous and not current.claim_adjudication_id)
            or current.claim_adjudication_id != saved.claim_adjudication_id
            or current.claim_verdicts != saved.claim_verdicts
            or current.preconditions != saved.preconditions
            or current.verified_evidence_refs != saved.verified_evidence_refs
            or not current.verified_evidence_refs
        ):
            raise AuthorizationBlocked("PREPARED_EVIDENCE_CHANGED", invalidated=True)
        if (
            proposal.capture_binding is not None
            and proposal.capture_binding != capture_binding
        ):
            raise AuthorizationBlocked("CAPTURE_BINDING_MISMATCH", invalidated=True)
        expected_summary = build_authoritative_approval_summary(
            current, decision, capture_binding
        )
        if proposal.authoritative_approval is None:
            raise AuthorizationBlocked(
                "PROPOSAL_AUTHORITATIVE_APPROVAL_REQUIRED", invalidated=True
            )
        if proposal.authoritative_approval != expected_summary:
            raise AuthorizationBlocked(
                "PROPOSAL_AUTHORITATIVE_APPROVAL_MISMATCH", invalidated=True
            )
        evidence = set(current.verified_evidence_refs)
        evidence.update(
            citation.provenance_artifact_id
            for claim in current.claim_verdicts
            for citation in claim.used
        )
        oldest = tx.now - timedelta(seconds=self._permission._policy.evidence_max_age)
        if any(
            not oldest <= artifact.created_at <= tx.now
            for artifact in source.artifacts
            if artifact.artifact_id in evidence
        ):
            raise AuthorizationBlocked("PREPARED_EVIDENCE_EXPIRED", invalidated=True)
        snapshot = tx.state.snapshot
        if (
            not snapshot
            or snapshot.capture is None
            or snapshot.capture_artifact_id != capture_binding.capture_artifact_id
            or snapshot.capture.capture_ref != capture_binding.capture_ref
            or source_digest(snapshot.capture.model_dump(mode="json"))
            != capture_binding.capture_digest
            or snapshot.environment_id != capture_binding.environment_id
            or snapshot.capture.operation_fingerprint
            != capture_binding.operation_fingerprint
        ):
            raise AuthorizationBlocked("MATCHING_PERMISSION_SNAPSHOT_REQUIRED")
        if issue := self._permission._gate(tx, decision, human_approved=not autonomous):
            tx.refresh = None
            raise AuthorizationBlocked(issue[1], invalidated=True)
        return decision, sorted(evidence), capture_binding

    def _invalidate(
        self,
        tx: _Transaction,
        binding: ProposalBinding,
        reason: str,
    ) -> ProposalAuthorization:
        state = tx.state.proposal_authorizations.get(binding.proposal_id)
        if state is None:
            state = ProposalAuthorization(binding=binding)
            tx.state.proposal_authorizations[binding.proposal_id] = state
        if state.status in {"REJECTED", "INVALIDATED"}:
            return state
        state.status = "INVALIDATED"
        grant = (
            tx.state.grants.get(state.grant_id) if state.grant_id is not None else None
        )
        if grant and grant.status == "ACTIVE":
            grant.status = "REVOKED"
            tx.state.boundary_version += 1
            tx.emit("PERMISSION_REVOKED", grant_id=grant.grant_id, reason=reason)
        tx.emit(
            "REPAIR_PROPOSAL_INVALIDATED",
            proposal=binding.model_dump(mode="json"),
            reason=reason,
        )
        return state

    @staticmethod
    def _result(
        tx: _Transaction,
        reason: str,
        *,
        approved: bool = False,
        state: ProposalAuthorization | None = None,
        permit: ExecutionPermit | None = None,
        replayed: bool = False,
    ) -> AuthorizationResult:
        outcome = "APPROVED" if approved else "REJECTED"
        if not approved and not replayed:
            tx.deny("REJECTED", reason, grant_id=state.grant_id if state else None)
        return AuthorizationResult(
            outcome=outcome,
            reason=reason,
            boundary_version=tx.state.boundary_version,
            approval=state,
            permit=permit,
            grant_id=state.grant_id if state else None,
            replayed=replayed,
            clock_sample_id=tx.clock_sample.id,
        )

    async def inspect_proposal(
        self,
        task_id: UUID,
        proposal_id: UUID,
        *,
        credential: str,
    ) -> dict:
        actor = await self._operator(credential)

        def work(tx: _Transaction):
            published, row = self._published(tx, proposal_id)
            if (
                published.proposal.preparation.request.candidate.target.environment_id
                not in actor.environments
            ):
                raise PermissionError("Operator environment is outside scope")
            state = tx.state.proposal_authorizations.get(proposal_id)
            proposal = published.proposal
            decision = self._permission._repair.assess(
                proposal.preparation.request.candidate
            )
            try:
                authoritative = build_authoritative_approval_summary(
                    proposal.preparation, decision, proposal.capture_binding
                )
            except BridgeRejection as exc:
                state = self._invalidate(tx, published.binding, exc.code)
                raise AuthorizationBlocked(exc.code, invalidated=True) from None
            if proposal.authoritative_approval is None:
                raise AuthorizationBlocked(
                    "PROPOSAL_AUTHORITATIVE_APPROVAL_REQUIRED", invalidated=True
                )
            if proposal.authoritative_approval != authoritative:
                raise AuthorizationBlocked(
                    "PROPOSAL_AUTHORITATIVE_APPROVAL_MISMATCH", invalidated=True
                )
            try:
                self._current_version(tx, published, row)
            except AuthorizationBlocked as exc:
                state = self._invalidate(tx, published.binding, exc.reason)
            advisory = (
                proposal.advisory_explanation.model_dump(mode="json")
                if proposal.advisory_explanation is not None
                else {
                    "authoritative": False,
                    "goal": proposal.draft.candidate.goal,
                    "selection_reason": proposal.draft.selection_reason,
                    "advisory_risk": proposal.draft.candidate.advisory_risk,
                    "failure_modes": list(proposal.draft.candidate.failure_modes),
                    "uncertainties": list(proposal.draft.candidate.uncertainties),
                    "hold_conditions": list(proposal.draft.hold_conditions),
                }
            )
            return {
                "binding": published.binding.model_dump(mode="json"),
                "authoritative_operation": authoritative.model_dump(mode="json"),
                "advisory_explanation": advisory,
                "proposal": proposal.model_dump(mode="json"),
                "expires_at": published.expires_at.isoformat(),
                "status": state.status if state else "PREPARED",
            }

        return await self._permission._run(
            task_id, work, actor=actor, require_sample=True
        )

    async def decide(
        self,
        task_id: UUID,
        proposal_id: UUID,
        command: HumanDecision,
        *,
        credential: str,
    ) -> Result:
        actor = await self._operator(credential)
        command = command.model_copy(
            update={"reason": redact_v2(command.reason, configured_secrets())}
        )

        def work(tx: _Transaction) -> AuthorizationResult:
            try:
                published, row = self._published(
                    tx, proposal_id, version=command.version
                )
            except AuthorizationBlocked as exc:
                return self._result(tx, exc.reason)
            proposal = published.proposal
            request = proposal.preparation.request
            if is_canary_autonomous_decision(proposal.preparation.authority):
                return self._result(tx, "AUTONOMOUS_POLICY_REQUIRED")
            if request.candidate.target.environment_id not in actor.environments:
                raise PermissionError("Operator environment is outside scope")
            state = tx.state.proposal_authorizations.get(proposal_id)
            if state is None and tx.session.get(
                PermissionEventRow, _approval_event_id(proposal_id)
            ):
                return self._result(tx, "PROPOSAL_APPROVAL_STATE_UNCONFIRMED")
            if state and state.status in {"REJECTED", "INVALIDATED"}:
                replay = (
                    state.decision == command
                    and state.approver == actor
                    and state.status == "REJECTED"
                )
                return self._result(
                    tx,
                    "HUMAN_REJECTED" if replay else "PROPOSAL_ALREADY_DECIDED",
                    state=state,
                    replayed=replay,
                )
            try:
                self._current_version(tx, published, row)
                if state and (state.decision != command or state.approver != actor):
                    return self._result(tx, "APPROVAL_DECISION_CONFLICT", state=state)
                if command.decision == "REJECTED":
                    return self._reject(tx, published.binding, command, actor)
                decision, refs, capture_binding = self._revalidate(tx, published, row)
            except AuthorizationBlocked as exc:
                if exc.invalidated or state is not None:
                    state = self._invalidate(tx, published.binding, exc.reason)
                return self._result(tx, exc.reason, state=state)
            if state is not None:
                grant = tx.state.grants.get(state.grant_id) if state.grant_id else None
                if (
                    not grant
                    or grant.status != "ACTIVE"
                    or not self._approval_matches(tx, grant, state)
                ):
                    return self._result(
                        tx, "APPROVAL_GRANT_UNAVAILABLE", state=state, replayed=True
                    )
                return self._result(
                    tx, "HUMAN_APPROVED", approved=True, state=state, replayed=True
                )
            return self._approve(
                tx, published, command, actor, decision, refs, capture_binding
            )

        return await self._permission._run(
            task_id,
            work,
            actor=actor,
            before_clock=lambda session, _: self._lock_source(
                session, task_id, proposal_id
            ),
        )

    def _record_decision(
        self,
        tx: _Transaction,
        binding: ProposalBinding,
        command: HumanDecision,
        actor: Principal,
        *,
        challenge: Challenge | None = None,
    ) -> ProposalAuthorization:
        approval_id = tx.emit(
            APPROVAL_EVENT,
            event_id=_approval_event_id(binding.proposal_id),
            proposal=binding.model_dump(mode="json"),
            decision=command.decision,
            reason=command.reason,
            request_id=challenge.request_id if challenge else None,
            challenge_id=challenge.challenge_id if challenge else None,
        )
        state = ProposalAuthorization(
            binding=binding,
            status=command.decision,
            approval_id=approval_id,
            decision=command,
            approver=actor,
            decided_at=tx.now,
        )
        tx.state.proposal_authorizations[binding.proposal_id] = state
        return state

    def _reject(
        self,
        tx: _Transaction,
        binding: ProposalBinding,
        command: HumanDecision,
        actor: Principal,
    ) -> AuthorizationResult:
        state = self._record_decision(tx, binding, command, actor)
        return self._result(tx, "HUMAN_REJECTED", state=state)

    async def revoke_approval(
        self,
        task_id: UUID,
        proposal_id: UUID,
        *,
        reason: str,
        credential: str,
    ) -> Result:
        """Authenticated human operator revokes an approved Proposal, its Grant, and Permits."""
        actor = await self._operator(credential)
        safe_reason = redact_v2(reason, configured_secrets()).strip() or "HUMAN_REVOKED"

        def work(tx: _Transaction) -> AuthorizationResult:
            try:
                published, _ = self._published(tx, proposal_id)
            except AuthorizationBlocked as exc:
                return self._result(tx, exc.reason)
            if (
                published.proposal.preparation.request.candidate.target.environment_id
                not in actor.environments
            ):
                raise PermissionError("Operator environment is outside scope")
            state = tx.state.proposal_authorizations.get(proposal_id)
            if state is None or state.status != "APPROVED":
                return self._result(tx, "PROPOSAL_APPROVAL_NOT_ACTIVE", state=state)
            invalidated = self._invalidate(tx, published.binding, safe_reason)
            tx.sync_permits()
            return self._result(
                tx, "HUMAN_APPROVAL_REVOKED", approved=True, state=invalidated
            )

        return await self._permission._run(
            task_id,
            work,
            actor=actor,
            before_clock=lambda session, _: self._lock_source(
                session, task_id, proposal_id
            ),
        )

    def _approve(
        self,
        tx: _Transaction,
        published: PublishedProposal,
        command: HumanDecision,
        actor: Principal,
        decision: AuthorityDecision,
        refs: list[UUID],
        capture_binding: CaptureBinding,
    ) -> AuthorizationResult:
        permission = self._permission
        proposal = published.proposal
        candidate = proposal.preparation.request.candidate
        snapshot = tx.state.snapshot
        ceiling = permission._ceiling(decision)
        assert snapshot and snapshot.capture and ceiling and decision.payload_hash
        action_id = proposal.draft.candidate.action_id
        for grant in tx.state.grants.values():
            if (
                grant.status == "ACTIVE"
                and grant.action_id == action_id
                and grant.repair_proposal
            ):
                self._invalidate(
                    tx, grant.repair_proposal, "PREPARED_PROPOSAL_SUPERSEDED"
                )
        # The Grant cannot outlive the immutable proposal, its Capture, or the host ceiling.
        deadline = min(
            published.expires_at,
            snapshot.capture.capture_time.mvcc_read_at
            + timedelta(seconds=permission._policy.snapshot_max_age),
            tx.now
            + timedelta(
                seconds=min(
                    permission._policy.challenge_ttl, self._limits.grant_seconds
                )
            ),
        )
        if deadline <= tx.now:
            return self._result(tx, "APPROVAL_WINDOW_EXPIRED")
        challenge = Challenge(
            request_id=uuid5(published.binding.proposal_id, "human-request"),
            challenge_id=uuid5(published.binding.proposal_id, "human-challenge"),
            task_id=tx.task,
            repair_principal=tx.state.repair,
            boundary_version=tx.state.boundary_version,
            snapshot_id=snapshot.snapshot_id,
            snapshot_reference=snapshot.reference,
            policy_version=permission._policy.version,
            configuration_hash=permission._configuration_hash,
            authority=decision,
            fingerprint=decision.payload_hash,
            expires_at=deadline,
            attempt=Attempt(
                attempt_id=published.binding.proposal_id,
                proposal=candidate,
                rationale="Human authorization of the prepared operation.",
                evidence_refs=refs[:24],
            ),
            violation="HUMAN_APPROVAL_REQUIRED",
        )
        tx.state.challenges[challenge.request_id] = challenge
        tx.emit(
            "PERMISSION_CHALLENGE_CREATED",
            request_id=challenge.request_id,
            challenge_id=challenge.challenge_id,
            challenge=challenge.model_dump(mode="json"),
        )
        state = self._record_decision(
            tx, published.binding, command, actor, challenge=challenge
        )
        grant = permission._grant(
            tx,
            Scope(
                proposal=candidate, max_uses=1, ttl_seconds=self._limits.grant_seconds
            ),
            decision,
            refs,
            challenge,
            human=state,
            action_id=action_id,
            capture_artifact_id=capture_binding.capture_artifact_id,
            capture_digest=capture_binding.capture_digest,
        )
        state.grant_id = grant.grant_id
        challenge.status = "FINAL"
        challenge.result = tx.result(
            "APPROVED", "HUMAN_APPROVED", challenge, grant_id=grant.grant_id
        )
        return self._result(tx, "HUMAN_APPROVED", approved=True, state=state)

    async def authorize_autonomous(
        self, task_id: UUID, binding: ProposalBinding, *, principal: Principal
    ) -> Result:
        if principal != self._permission._system or not principal.can_execute:
            raise PermissionError("TRUSTED_POLICY_SERVICE_REQUIRED")

        def work(tx: _Transaction) -> Result:
            try:
                published, row = self._published(
                    tx, binding.proposal_id, version=binding.version
                )
                decision, refs, capture = self._revalidate(
                    tx, published, row, autonomous=True
                )
            except AuthorizationBlocked as exc:
                return self._result(tx, exc.reason)
            if (
                not decision.target
                or decision.target.environment_id not in principal.environments
            ):
                raise PermissionError("Policy service environment is outside scope")
            if binding.proposal_id in tx.state.proposal_authorizations:
                return self._result(tx, "PROPOSAL_ALREADY_DECIDED")
            event_id = uuid5(binding.proposal_id, "autonomous-policy-v1")
            if tx.session.get(PermissionEventRow, event_id) is not None:
                existing = next(
                    (
                        grant
                        for grant in tx.state.grants.values()
                        if grant.decision_ref == event_id
                    ),
                    None,
                )
                if (
                    existing
                    and self._policy_matches(tx, existing, binding)
                    and existing.status == "ACTIVE"
                    and tx.now < existing.expires_at
                ):
                    return tx.result(
                        "APPROVED",
                        "AUTONOMOUS_POLICY_GRANTED",
                        grant_id=existing.grant_id,
                    )
                return self._result(tx, "AUTONOMOUS_POLICY_ALREADY_DECIDED")
            snapshot = tx.state.snapshot
            assert snapshot is not None and snapshot.capture is not None
            deadline = min(
                published.expires_at,
                snapshot.capture.capture_time.mvcc_read_at
                + timedelta(seconds=self._permission._policy.snapshot_max_age),
            )
            if deadline <= tx.now:
                return self._result(tx, "AUTONOMOUS_POLICY_EXPIRED")
            grant = self._permission._grant(
                tx,
                Scope(
                    proposal=published.proposal.preparation.request.candidate,
                    max_uses=1,
                    ttl_seconds=self._limits.grant_seconds,
                ),
                decision,
                refs,
                autonomous=binding,
                authorization_deadline=deadline,
                action_id=published.proposal.draft.candidate.action_id,
                capture_artifact_id=capture.capture_artifact_id,
                capture_digest=capture.capture_digest,
            )
            return tx.result(
                "APPROVED", "AUTONOMOUS_POLICY_GRANTED", grant_id=grant.grant_id
            )

        return await self._permission._run(
            task_id,
            work,
            actor=principal,
            before_clock=lambda session, state: self._lock_source(
                session, task_id, binding.proposal_id
            ),
            require_sample=True,
        )

    def _policy_matches(
        self, tx: _Transaction, grant: Grant, binding: ProposalBinding
    ) -> bool:
        event = tx.session.get(PermissionEventRow, grant.decision_ref)
        return bool(
            grant.authorization_basis == "AUTONOMOUS_POLICY"
            and grant.repair_proposal == binding
            and grant.human_approval_id is None
            and grant.capture_artifact_id is not None
            and grant.capture_digest is not None
            and grant.decision_ref == uuid5(binding.proposal_id, "autonomous-policy-v1")
            and event is not None
            and event.task_id == tx.task
            and event.kind == "RUNTIME_AUTHORITY_DECIDED"
            and event.occurred_at == grant.valid_from
            and event.data.get("actor")
            == self._permission._system.model_dump(mode="json")
            and event.data.get("authorization_basis") == "AUTONOMOUS_POLICY"
            and event.data.get("outcome") == "APPROVED"
            and event.data.get("grant_id") == str(grant.grant_id)
            and event.data.get("proposal") == binding.model_dump(mode="json")
            and event.data.get("action_id") == grant.action_id
            and event.data.get("capture_artifact_id") == str(grant.capture_artifact_id)
            and event.data.get("capture_digest") == grant.capture_digest
            and event.data.get("fingerprint") == grant.fingerprint
        )

    @staticmethod
    def _approval_matches(
        tx: _Transaction, grant: Grant, state: ProposalAuthorization
    ) -> bool:
        if (
            state.status != "APPROVED"
            or state.grant_id != grant.grant_id
            or state.approval_id is None
            or state.approval_id != grant.human_approval_id
            or state.binding != grant.repair_proposal
            or state.approver is None
            or not state.approver.can_approve
            or state.decision is None
            or state.decision.decision != "APPROVED"
        ):
            return False
        event = tx.session.get(PermissionEventRow, state.approval_id)
        return bool(
            event
            and event.task_id == tx.task
            and event.kind == APPROVAL_EVENT
            and event.occurred_at == state.decided_at
            and event.data.get("actor") == state.approver.model_dump(mode="json")
            and event.data.get("proposal") == state.binding.model_dump(mode="json")
            and event.data.get("decision") == "APPROVED"
            and event.data.get("reason") == state.decision.reason
        )

    def _authorized(
        self,
        tx: _Transaction,
        grant_id: UUID,
    ) -> tuple[Grant, ProposalAuthorization | None, AuthorityDecision, CaptureBinding]:
        grant = tx.state.grants.get(grant_id)
        if not grant or grant.task_id != tx.task or not grant.repair_proposal:
            raise AuthorizationBlocked("HUMAN_GRANT_REQUIRED")
        binding = grant.repair_proposal
        state = tx.state.proposal_authorizations.get(binding.proposal_id)
        if grant.authorization_basis == "AUTONOMOUS_POLICY":
            if state is not None or not self._policy_matches(tx, grant, binding):
                raise AuthorizationBlocked("AUTONOMOUS_POLICY_UNVERIFIED")
        elif (
            not state
            or state.approver not in self._operators
            or not self._approval_matches(tx, grant, state)
        ):
            self._invalidate(tx, binding, "HUMAN_APPROVAL_UNVERIFIED")
            raise AuthorizationBlocked("HUMAN_APPROVAL_UNVERIFIED")
        if (
            grant.status != "ACTIVE"
            or grant.used >= grant.scope.max_uses
            or tx.now >= grant.expires_at
        ):
            raise AuthorizationBlocked(
                f"GRANT_{grant.status if grant.status != 'ACTIVE' else 'EXHAUSTED'}"
            )
        decision, capture_binding = self._revalidate_grant(tx, grant, binding)
        return grant, state, decision, capture_binding

    def _revalidate_grant(
        self, tx: _Transaction, grant: Grant, binding: ProposalBinding
    ) -> tuple[AuthorityDecision, CaptureBinding]:
        try:
            published, row = self._published(
                tx, binding.proposal_id, version=binding.version
            )
            decision, refs, capture_binding = self._revalidate(
                tx,
                published,
                row,
                autonomous=grant.authorization_basis == "AUTONOMOUS_POLICY",
            )
            snapshot = tx.state.snapshot
            if (
                not snapshot
                or grant.snapshot_id != snapshot.snapshot_id
                or grant.clock_epoch != tx.clock_sample.epoch
                or grant.authority_hash != _binding(decision)
                or grant.configuration_hash != self._permission._configuration_hash
                or grant.fingerprint != decision.payload_hash
                or grant.scope.max_uses != 1
                or grant.effect_contract != decision.effect_contract
                or set(grant.evidence_refs) != set(refs)
                or grant.action_id != published.proposal.draft.candidate.action_id
                or (
                    grant.capture_artifact_id is not None
                    and grant.capture_artifact_id != capture_binding.capture_artifact_id
                )
                or (
                    grant.capture_digest is not None
                    and grant.capture_digest != capture_binding.capture_digest
                )
                or self._permission._repair.assess(grant.scope.proposal) != decision
            ):
                raise AuthorizationBlocked("GRANT_BINDING_CHANGED", invalidated=True)
        except AuthorizationBlocked as exc:
            self._invalidate(tx, binding, exc.reason)
            raise
        return decision, capture_binding

    @staticmethod
    def _permit_matches(
        tx: _Transaction,
        permit: ExecutionPermit,
        grant: Grant,
        state: ProposalAuthorization | None,
        decision: AuthorityDecision,
        principal: Principal,
        capture_binding: CaptureBinding,
    ) -> bool:
        event = tx.session.get(PermissionEventRow, permit.permit_id)
        return bool(
            event
            and event.task_id == tx.task
            and event.kind == ISSUED_EVENT
            and event.data.get("actor") == principal.model_dump(mode="json")
            and event.data.get("permit") == permit.model_dump(mode="json")
            and (permit.executor is None or permit.executor == principal)
            and (
                permit.capture_artifact_id is None
                or permit.capture_artifact_id == capture_binding.capture_artifact_id
            )
            and (
                permit.capture_digest is None
                or permit.capture_digest == capture_binding.capture_digest
            )
            and permit.operation == grant.scope.proposal
            and (
                (
                    permit.approval_id is None
                    and permit.policy_decision_id == grant.decision_ref
                    and permit.binding == grant.repair_proposal
                )
                if state is None and grant.authorization_basis == "AUTONOMOUS_POLICY"
                else (
                    state is not None
                    and permit.approval_id == state.approval_id
                    and permit.policy_decision_id is None
                    and permit.binding == state.binding
                )
            )
            and permit.effect_contract == decision.effect_contract
            and permit.action_id == grant.action_id
            and permit.expires_at <= grant.expires_at
        )

    async def issue_permit(
        self, task_id: UUID, grant_id: UUID, *, principal: Principal
    ) -> Result:
        self._execution_actor(principal)

        def work(tx: _Transaction) -> AuthorizationResult:
            try:
                grant, state, decision, capture_binding = self._authorized(tx, grant_id)
            except AuthorizationBlocked as exc:
                return self._result(tx, exc.reason)
            if grant.scope.proposal.target.environment_id not in principal.environments:
                raise PermissionError("Execution service environment is outside scope")
            permit_id = uuid5(grant_id, "execution-permit-v1")
            previous = tx.state.execution_permits.get(permit_id)
            if previous is not None:
                if previous.status == "ISSUED" and not self._permit_matches(
                    tx, previous, grant, state, decision, principal, capture_binding
                ):
                    self._invalidate(tx, previous.binding, "PERMIT_BINDING_CHANGED")
                    tx.sync_permits()
                    return self._result(
                        tx, "PERMIT_BINDING_CHANGED", state=state, permit=previous
                    )
                return self._result(
                    tx,
                    f"PERMIT_{previous.status}",
                    approved=previous.status == "ISSUED",
                    state=state,
                    permit=previous,
                    replayed=True,
                )
            assert (
                grant.repair_proposal and decision.effect_contract and grant.action_id
            )
            permit = ExecutionPermit(
                permit_id=permit_id,
                execution_id=uuid5(permit_id, "execution"),
                grant_id=grant_id,
                task_id=tx.task,
                approval_id=state.approval_id if state else None,
                policy_decision_id=grant.decision_ref
                if grant.authorization_basis == "AUTONOMOUS_POLICY"
                else None,
                binding=grant.repair_proposal,
                action_id=grant.action_id,
                operation=grant.scope.proposal,
                effect_contract=decision.effect_contract,
                issued_at=tx.now,
                expires_at=min(
                    grant.expires_at,
                    tx.now + timedelta(seconds=self._limits.permit_seconds),
                ),
                executor=principal,
                capture_artifact_id=capture_binding.capture_artifact_id,
                capture_digest=capture_binding.capture_digest,
            )
            tx.state.execution_permits[permit_id] = permit
            tx.emit(
                ISSUED_EVENT, event_id=permit_id, permit=permit.model_dump(mode="json")
            )
            return self._result(
                tx, "PERMIT_ISSUED", approved=True, state=state, permit=permit
            )

        return await self._permission._run(
            task_id,
            work,
            actor=principal,
            before_clock=lambda session, state: self._lock_grant_source(
                session, state, task_id, grant_id
            ),
        )

    async def check_permit(
        self,
        task_id: UUID,
        permit_id: UUID,
        execution_id: UUID,
        operation: OperationProposal,
        *,
        principal: Principal,
        consume: bool = False,
    ) -> Result:
        """Validate a Permit, or record one consumption without executing the operation."""
        self._execution_actor(principal)
        if type(consume) is not bool:
            raise ValueError("Permit consumption must be explicit")
        operation = operation.model_copy(deep=True)

        return await self._permit_transaction(
            task_id,
            permit_id,
            principal=principal,
            work=lambda tx: self._check_permit_in_transaction(
                tx,
                permit_id,
                execution_id,
                operation,
                principal=principal,
                consume=consume,
            ),
        )

    def _check_permit_in_transaction(
        self,
        tx: _Transaction,
        permit_id: UUID,
        execution_id: UUID,
        operation: OperationProposal,
        *,
        principal: Principal,
        consume: bool,
    ) -> AuthorizationResult:
        task_id = tx.task
        permit = tx.state.execution_permits.get(permit_id)
        if (
            not permit
            or permit.task_id != task_id
            or permit.execution_id != execution_id
            or permit.operation != operation
            or operation.target.environment_id not in principal.environments
        ):
            return self._result(tx, "PERMIT_SCOPE_MISMATCH")
        if permit.status != "ISSUED":
            return self._result(
                tx,
                f"PERMIT_{permit.status}",
                permit=permit,
                replayed=consume and permit.status == "CONSUMED",
            )
        consumption_id = uuid5(permit_id, "consumption-v1")
        if tx.session.get(PermissionEventRow, consumption_id) is not None:
            return self._result(tx, "PERMIT_CONSUMED", replayed=consume)
        try:
            grant, state, decision, capture_binding = self._authorized(
                tx, permit.grant_id
            )
        except AuthorizationBlocked as exc:
            tx.sync_permits()
            return self._result(tx, exc.reason, permit=permit)
        if not self._permit_matches(
            tx, permit, grant, state, decision, principal, capture_binding
        ):
            self._invalidate(tx, permit.binding, "PERMIT_BINDING_CHANGED")
            tx.sync_permits()
            return self._result(
                tx, "PERMIT_BINDING_CHANGED", state=state, permit=permit
            )
        if consume:
            permit.status = "CONSUMED"
            grant.used += 1
            grant.status = "EXHAUSTED"
            tx.emit(
                "PERMISSION_CONSUMED",
                grant_id=grant.grant_id,
                permit_id=permit_id,
                execution_id=execution_id,
                used=grant.used,
            )
            tx.emit(
                "EXECUTION_PERMIT_CONSUMED",
                event_id=consumption_id,
                permit_id=permit_id,
                execution_id=execution_id,
                grant_id=grant.grant_id,
            )
        else:
            tx.emit(
                "EXECUTION_PERMIT_VALIDATED",
                permit_id=permit_id,
                execution_id=execution_id,
                grant_id=grant.grant_id,
            )
        return self._result(
            tx,
            "PERMIT_CONSUMED" if consume else "PERMIT_VALID",
            approved=True,
            state=state,
            permit=permit,
        )

    async def _permit_transaction(
        self,
        task_id: UUID,
        permit_id: UUID | None,
        *,
        principal: Principal,
        work: Callable[[_Transaction], Result],
    ) -> Result:
        self._execution_actor(principal)

        def lock_source(session: Session, state: PermissionState) -> None:
            permit = (
                state.execution_permits.get(permit_id)
                if permit_id is not None
                else None
            )
            if permit is not None:
                self._lock_grant_source(session, state, task_id, permit.grant_id)

        return await self._permission._run(
            task_id, work, actor=principal, before_clock=lock_source
        )
